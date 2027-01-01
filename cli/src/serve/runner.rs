//! The run lifecycle: validate + queue a submission (`submit`), then run it under
//! a permit. A cancel / timeout / shutdown trigger cooperatively cancels the
//! pipeline (so a buffered sink flushes at its next page boundary, #146 H16) and
//! grants a bounded flush grace before hard-dropping it; the task then finalizes
//! an authoritative terminal status. See spec §7 + §20.

use crate::executor::RunSummary;
use crate::registry::build_source;
use crate::serve::error::ServeError;
use crate::serve::history::{Claim, InvocationRecord, RunRecord, RunStatus};
use crate::serve::history::{
    ClaimToken, ClaimedShard, DatasetWrite, Fence, ShardInsert, ShardOutcome, ShardResult,
};
use crate::serve::load::{BodyOrigin, ConfigFormat, LoadedSubmission};
use crate::serve::rbac::AuthContext;
use crate::serve::state::ServerState;
use crate::serve::{idempotency, metrics};
use chrono::{DateTime, FixedOffset, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

/// `Retry-After` advertised when the queue is full.
const QUEUE_FULL_RETRY_AFTER_SECS: u64 = 5;

/// Grace granted to a cancelled / timed-out / shutting-down run to flush
/// buffered sink output cooperatively before its future is hard-dropped (which
/// aborts the pipeline's task set, the backstop for a run stuck mid-write so a
/// hung run can't wedge shutdown). Generous enough for an S3 multipart
/// completion (#146 H16).
pub(crate) const RUN_FLUSH_GRACE: Duration = Duration::from_secs(30);

/// `POST /v1/runs` request body.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubmitRequest {
    pub config: String,
    #[serde(default)]
    pub config_format: ConfigFormatWire,
    pub name: Option<String>,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub doctor_first: bool,
    pub idempotency_key: Option<String>,
    /// Override this run's **connector** concurrency (#610): how many
    /// concurrent connections/fetches the source and sink may use, whatever
    /// the config says.
    ///
    /// The multi-tenant knob — the same template driving a customer with beefy
    /// read replicas and one with a small instance, without per-customer
    /// copies of the config or the template author having to pre-declare a
    /// `${param.*}` for it. Mapped onto whichever knob the connector declares
    /// (`max_connections` / `partition_concurrency` / `shard_concurrency` /
    /// `concurrency`); a connector with none ignores it. Does **not** change
    /// matrix parallelism or the server's own `--max-concurrent` slots, and it
    /// caps only the *client* side — it cannot exceed what the upstream will
    /// actually accept. Must be > 0. Per-shard for a sharded run.
    #[serde(default)]
    pub concurrency: Option<usize>,
    pub clock: Option<String>,
    /// Optional completion callback fired when this run reaches a terminal
    /// state (#481). Validated at submit time so a bad destination is a 422 on
    /// the submission rather than a silent no-op when the run finishes.
    #[serde(default)]
    pub callback: Option<crate::serve::callback::CallbackSpec>,
    /// Ask for an approved change request (#703) instead of a run: the
    /// response is the pending request, and the run starts once the
    /// approvers the server's policy names approve it. Implied by
    /// `--require-approval run`.
    #[serde(default)]
    pub require_approval: bool,
    /// Why, for the approvers (with `require_approval`).
    #[serde(default)]
    pub reason: Option<String>,
    /// Run budget (#703): ceilings merged into the config's own `budget:`
    /// block (the stricter of each wins), so an approved change never exceeds
    /// what was agreed.
    #[serde(default)]
    pub budget: Option<faucet_core::BudgetSpec>,
    /// Set in-process by an executing change request, never accepted from a
    /// client (`skip`): lets the run through the approval gate.
    #[serde(skip)]
    pub approved_change: Option<String>,
    /// Run only some of the config's matrix rows (#741) — the CLI's
    /// `--select` / `--only` / `--skip` / `--tag` / `--status` /
    /// `--include-parents`. Stored with the run so a clustered, claimed or
    /// sharded run applies the same subset. Omitted: every row runs.
    #[serde(default)]
    pub selection: Option<crate::select::SelectionRequest>,
    /// Completion dependencies between the run's rows / streams (#960):
    /// `{"orders": ["customers"]}` starts `orders` only after `customers`
    /// completes. Added to the config's own `depends_on:` edges (never
    /// removing one), validated like them, and stored with the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub depends_on: Option<crate::run_deps::RunDependencies>,
    /// The execution pool to run in (#957). Wins over the config's `pool:`;
    /// omitted with no `pool:` = `default`. A pool no live replica serves is
    /// refused (422).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<String>,
    /// Set in-process when the server's operator wrote the config (a
    /// registered template, the triggers file), never accepted from a client.
    #[serde(skip)]
    pub trusted_config: bool,
    /// Set in-process when the config text came from a file on the server
    /// (the triggers file), never accepted from a client: its SQL connectors
    /// keep host access (#862 H-04). Implies `trusted_config`.
    #[serde(skip)]
    pub server_file: bool,
    /// Set in-process by a clustered template trigger, never accepted from a
    /// client (#956): the persisted form of `config` (its `secret: true`
    /// values replaced by tokens) and the values, sealed under the vault key
    /// when the run is stored.
    #[serde(skip)]
    pub sealed_params: Option<crate::serve::sealed::SealedParams>,
    /// Set in-process by a template trigger, never accepted from a client
    /// (#989): where the trusted `config` holds values the caller supplied
    /// for the template's params, held to the caller reference policy.
    #[serde(skip)]
    pub caller_fields: crate::params::CallerFields,
    /// Set in-process by [`crate::runtime::server::submit`], never accepted
    /// from a client: the digest of this request (`request_digest`), stored
    /// with its idempotency claim once the run is recorded so a replay is
    /// answered before its config is loaded (#1190, SERVE-CORE-L13).
    #[serde(skip)]
    pub request_digest: Option<String>,
    /// Set in-process where the server writes the whole idempotency key (a
    /// trigger fire, a schedule tick, a backfill unit, an approved change),
    /// never accepted from a client: only such a key may use a reserved
    /// prefix.
    #[serde(skip)]
    pub server_key: bool,
    /// Set in-process by the feed scheduler, never accepted from a client
    /// (#1034): the claimed range the run's `feed` source reads.
    #[serde(skip)]
    pub feed: Option<crate::serve::history::feeds::RunFeedBinding>,
    /// Set in-process by the feed scheduler, never accepted from a client:
    /// appended to the config's pipeline name when it is loaded, so every
    /// key derived from the name is the delivery's own.
    #[serde(skip)]
    pub pipeline_name_suffix: Option<String>,
    /// Set in-process by a `dataset_updated` trigger, never accepted from a
    /// client (#1184): the upstream runs the fire consumed, newest first,
    /// stored on the run record.
    #[serde(skip)]
    pub upstream_runs: Vec<String>,
}

impl SubmitRequest {
    /// How the server loads this request's config.
    fn origin(&self, state: &ServerState) -> BodyOrigin {
        if self.server_file {
            BodyOrigin::ServerFile
        } else {
            state.origin(self.trusted_config)
        }
    }
}

/// How a stored run's config is re-loaded on claim / resume / rollback: as
/// the origin it was submitted with.
pub fn stored_origin(state: &ServerState, rec: &RunRecord) -> BodyOrigin {
    if rec.host_access {
        BodyOrigin::ServerFile
    } else if rec.caller_config {
        state.caller_origin()
    } else {
        BodyOrigin::Trusted
    }
}

/// What a gated submission produced (#703).
#[derive(Debug)]
pub enum SubmitOutcome {
    /// The run was accepted (queued / pending in a cluster).
    Accepted(SubmitResponse),
    /// The server (or the request) wants approval first: this is the pending
    /// change request; nothing ran.
    PendingApproval(Box<crate::serve::changes::ChangeRequest>),
}

/// The JSON body `POST /v1/runs` / a template trigger answer with when the
/// submission became a change request instead of a run.
pub fn pending_approval_body(change: &crate::serve::changes::ChangeRequest) -> serde_json::Value {
    let requester = AuthContext {
        principal: change.requester.clone(),
        role: change.requester_role,
        source_ip: None,
        tenant: change.tenant.clone(),
    };
    serde_json::json!({
        "status": "pending_approval",
        "change_id": change.id,
        "change": change.clone().redacted_for(&requester),
    })
}

/// [`submit`] behind the approval gate (#703): the runtime's `submit`
/// (`crate::runtime::server::submit`) for `actor` with a config the request
/// carried (or the operator's, when `trusted_config`).
pub async fn submit_gated(
    state: ServerState,
    req: SubmitRequest,
    actor: AuthContext,
) -> Result<SubmitOutcome, ServeError> {
    let principal = submit_principal(&state, &req, actor);
    crate::runtime::server::submit(
        &state,
        &principal,
        req,
        crate::runtime::server::Approval::Required,
    )
    .await
}

/// The principal a submission runs as: its config's origin decides how it is
/// screened.
fn submit_principal(
    state: &ServerState,
    req: &SubmitRequest,
    actor: AuthContext,
) -> crate::runtime::Principal {
    crate::runtime::Principal::new(actor, crate::runtime::Origin::from(req.origin(state)))
}

/// The 409 message of an idempotency key reused with a different payload.
pub(crate) const IDEMPOTENCY_CONFLICT: &str = "idempotency key reused with a different payload";

/// Refuse a write that would bypass `--require-approval run` (#789
/// SERVE-18): verify repair, DLQ replay and run rollback write to a sink
/// outside the run queue, and no change-request kind expresses them, so under
/// approval they are disabled (a dry run still works).
pub(crate) fn refuse_unapproved_write(state: &ServerState, what: &str) -> Result<(), ServeError> {
    // Nothing that writes starts while the history is unreachable (#1050).
    crate::runtime::server::refuse_while_unavailable(state)?;
    if state.requires_approval(crate::serve::changes::ChangeKind::Run) {
        return Err(ServeError::Forbidden(format!(
            "this server requires an approved change request for runs (--require-approval run); \
             {what} writes to the destination outside the run queue and cannot be proposed as a \
             change request, so it is disabled on this server — use dry_run to see what it \
             would do, or run it from the CLI or a server without --require-approval run"
        )));
    }
    Ok(())
}

/// A run slot for work that executes inline in the request (verify, DLQ
/// replay), so it counts against `--max-concurrent-runs` like a queued run.
pub(crate) fn inline_permit(state: &ServerState) -> Result<InlinePermit, ServeError> {
    let permit = state.semaphore().try_acquire_owned().map_err(|_| {
        ServeError::TooManyRequests(
            "every run slot is busy (--max-concurrent-runs); retry when a run finishes".into(),
        )
    })?;
    // Count the operation before looking at the drain flag: either the drain
    // sees this operation, or this request sees the drain and refuses (#1168,
    // R407). The reverse order lets an operation start after the drain has
    // already decided nothing is running.
    let guard = state.registry().begin_inline();
    if state.is_draining() {
        return Err(ServeError::Draining);
    }
    Ok(InlinePermit {
        _permit: permit,
        _guard: guard,
    })
}

/// A run slot plus the drain count of an inline operation; both release when
/// the detached task that owns it ends.
pub(crate) struct InlinePermit {
    _permit: tokio::sync::OwnedSemaphorePermit,
    _guard: crate::serve::registry::InlineGuard,
}

/// Fold a request-level budget (#703) into the config document, so the
/// stored body (what a cluster peer re-runs) carries it too. The config's own
/// `budget:` and the request's merge, the stricter of each ceiling winning.
pub(crate) fn apply_request_budget(mut req: SubmitRequest) -> Result<SubmitRequest, ServeError> {
    let Some(extra) = req.budget.take() else {
        return Ok(req);
    };
    extra.validate().map_err(ServeError::BadConfig)?;
    let mut doc: serde_json::Value = match req.config_format {
        ConfigFormatWire::Yaml => crate::yaml::from_str(&req.config)
            .map_err(|e| ServeError::BadConfig(format!("invalid YAML: {e}")))?,
        ConfigFormatWire::Json => serde_json::from_str(&req.config)
            .map_err(|e| ServeError::BadConfig(format!("invalid JSON: {e}")))?,
    };
    let kinds = crate::budget::sink_template_kinds_in_doc(&doc);
    let Some(obj) = doc.as_object_mut() else {
        return Err(ServeError::BadConfig("config must be a mapping".into()));
    };
    let merged = match obj.get("budget") {
        Some(existing) => {
            let own: faucet_core::BudgetSpec = serde_json::from_value(existing.clone())
                .map_err(|e| ServeError::BadConfig(format!("budget: {e}")))?;
            own.merge_with(&extra, &|name: &str| kinds.get(name).cloned())
        }
        None => extra,
    };
    obj.insert(
        "budget".to_string(),
        serde_json::to_value(&merged).map_err(|e| ServeError::Internal(e.to_string()))?,
    );
    req.config = serde_json::to_string(&doc).map_err(|e| ServeError::Internal(e.to_string()))?;
    req.config_format = ConfigFormatWire::Json;
    // The persisted sealed body is what a peer runs, so it carries the ceilings too.
    if let Some(sp) = req.sealed_params.take() {
        req.sealed_params = crate::serve::sealed::tokenize(&req.config, sp.values())
            .map_err(ServeError::Internal)?;
    }
    Ok(req)
}

/// Resolve a submitted config's `usage:` pricing (#704). A submitted config
/// has no filesystem: `pricing_file` is refused (it would read a file on the
/// server), inline `pricing` overrides apply.
pub fn usage_options(
    cfg: &crate::config::PipelineConfig,
) -> Result<crate::usage::UsageOptions, String> {
    if cfg.usage.as_ref().is_some_and(|u| u.pricing_file.is_some()) {
        return Err(
            "usage.pricing_file is not allowed in a submitted config (it would read a file \
             on the server); set the rates inline under usage.pricing"
                .to_string(),
        );
    }
    crate::usage::UsageOptions::from_spec(cfg.usage.as_ref(), None)
}

/// Run label naming the pipeline (`cfg.name`, else `serve`) a run belongs to.
pub const LABEL_PIPELINE: &str = "pipeline";

/// Where a submission's dead-letter queue can be inspected (#998): the first
/// row's (else the pipeline's) `dlq:` sink, when it writes local JSON Lines the
/// DLQ tooling reads back (`dlq_replay::plan::writes_json_lines` — the test
/// `faucet status` uses), as the location `POST /v1/dlq/inspect` expands (a
/// dated `${…}` path becomes a glob; a `{part}` template is read as numbered
/// parts). Credentials in a URL-shaped path are masked.
pub fn dlq_location(loaded: &crate::serve::load::LoadedSubmission) -> Option<String> {
    let spec = loaded.nodes.iter().find_map(|n| n.dlq.as_ref()).or(loaded
        .cfg
        .pipeline
        .dlq
        .as_ref())?;
    dlq_location_of(spec)
}

/// [`dlq_location`] for one `dlq:` block.
pub fn dlq_location_of(spec: &crate::config::DlqSpec) -> Option<String> {
    if !crate::dlq_replay::plan::writes_json_lines(&spec.sink) {
        return None;
    }
    let path = spec.sink.config.get("path")?.as_str()?;
    (!path.is_empty()).then(|| {
        let glob = crate::status::dlq::location_glob(path);
        crate::secrets::registry::redact_message(&faucet_core::util::redact_uri_credentials(&glob))
    })
}

/// Wire enum mirroring `load::ConfigFormat` with serde rename.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConfigFormatWire {
    #[default]
    Yaml,
    Json,
}

impl From<ConfigFormatWire> for ConfigFormat {
    fn from(w: ConfigFormatWire) -> Self {
        match w {
            ConfigFormatWire::Yaml => ConfigFormat::Yaml,
            ConfigFormatWire::Json => ConfigFormat::Json,
        }
    }
}

/// `POST /v1/runs` success body (202).
#[derive(Debug, Serialize)]
pub struct SubmitResponse {
    pub run_id: String,
    pub status: RunStatus,
    pub submitted_at: DateTime<Utc>,
}

/// Re-run a claimed Pending run on this instance (cluster mode). Reconstructs the
/// execution inputs from the persisted record (re-resolving config with this
/// instance's own env/credentials), acquires a permit, and runs the shared tail.
pub fn resume_claimed_run(state: ServerState, rec: RunRecord) {
    resume_claimed(state, rec, None);
}

/// [`resume_claimed_run`] with the run slot the claim loop already took, so a
/// claimed run never waits on (or is over-claimed past) the semaphore
/// (#789 SERVE-46).
pub fn resume_claimed_run_with_permit(
    state: ServerState,
    rec: RunRecord,
    permit: tokio::sync::OwnedSemaphorePermit,
) {
    resume_claimed(state, rec, Some(permit));
}

fn resume_claimed(
    state: ServerState,
    rec: RunRecord,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) {
    // A claimed row always carries the token of its claim (#1168).
    let Some(claim) = rec.claim.clone() else {
        tracing::error!(run_id = %rec.run_id, "claimed run has no claim token; not running it");
        return;
    };
    // In flight from the moment it is claimed, so a shutdown drain waits for
    // it while it is still loading its config (#789 SERVE-48).
    state.registry().mark_running_unqueued();
    // Registered here, in the claim loop's own frame and before anything is
    // spawned (#1168, R24/R25/R28): there is no window in which a claimed row
    // is owned but unknown to the cancel path, the lease fence, the held-claim
    // reconciler or the drain. A registration under an earlier claim of this
    // row cancels that stale attempt.
    let run_token = CancellationToken::new();
    state.registry().register_run_claimed(
        rec.run_id.clone(),
        run_token.clone(),
        rec.tenant.clone(),
        &claim,
    );
    metrics::set_run_gauges(&state);
    let guard = InFlightGuard {
        state: state.clone(),
        run_id: rec.run_id.clone(),
        claim: Some(claim),
    };
    // The claim -> reload phase is bounded (#1168, R28): a secrets or history
    // outage pins this slot for at most this long, then the claim is handed back.
    let bound = tokio::time::Instant::now() + CLAIM_RELOAD_BOUND;
    tokio::spawn(async move {
        let guard = guard;
        let run_id = rec.run_id.clone();
        let Some(body) = rec.config_body.as_deref() else {
            tracing::error!(run_id, "claimed run has no stored config; failing it");
            finalize(
                &state,
                Some(rec.clone()),
                &run_id,
                rec.submitted_at,
                Terminal::Failed {
                    reason: "claimed run record missing config_body".into(),
                    records: 0,
                    invs: Vec::new(),
                },
            )
            .await;
            return;
        };
        let deadline = retry_deadline(&rec);
        let loaded = match reload_with_retry(&state, &rec, body, &run_token, deadline, bound).await
        {
            Ok(l) => l,
            Err(term) => {
                stop_claimed(&state, &rec, term).await;
                return;
            }
        };
        // A reload does not watch the token: a cancel, or the lease fence,
        // that fired while it ran stops the run before anything else.
        if run_token.is_cancelled() {
            stop_claimed(&state, &rec, Terminal::cancelled()).await;
            return;
        }

        // Mode B (#230): a sharded run is split into shard rows here — the
        // claiming instance acts as the (ephemeral) coordinator — and is NOT
        // executed as a whole. The split is one owner-fenced transaction, so
        // only the instance that holds the run writes a shard set.
        let principal = crate::runtime::Principal::stored(&state, AuthContext::runtime(), &rec);
        if let Some(sh) = loaded.cfg.shard.clone()
            && sh.count >= 2
        {
            let coordinated = crate::runtime::under(
                &principal,
                shard_with_retry(&state, &rec, &loaded, sh.count, &run_token, deadline, bound),
            )
            .await;
            match coordinated {
                Ok(true) => return, // expanded into shards — shard loop runs them
                Ok(false) => {}     // not shardable → fall through, run the whole run
                Err(term) => {
                    stop_claimed(&state, &rec, term).await;
                    return;
                }
            }
        }

        let _permit = match permit {
            Some(p) => p,
            None => state
                .semaphore()
                .acquire_owned()
                .await
                .expect("semaphore not closed"),
        };
        crate::runtime::under(
            &principal.clone(),
            execute_run(
                state.clone(),
                principal,
                loaded,
                run_id,
                run_token,
                rec.submitted_at,
                rec.timeout_secs,
                rec.clock.clone(),
                rec.concurrency,
                Some(guard),
                rec.clone(),
            ),
        )
        .await;
    });
}

/// How long a claimed run or shard may spend between its claim and its
/// start (config reload, coordination) before it is handed back (#1168, R28).
pub(crate) const CLAIM_RELOAD_BOUND: Duration = Duration::from_secs(300);

/// The first wait between reload attempts of a claimed run; it doubles up to
/// [`RELOAD_RETRY_MAX`] (#1051).
pub(crate) const RELOAD_RETRY_BASE: Duration = Duration::from_secs(5);
/// The longest wait between reload attempts.
pub(crate) const RELOAD_RETRY_MAX: Duration = Duration::from_secs(60);

/// The longest `timeout_secs` a run may ask for: 30 days. A run that needs
/// more is not bounded by a timeout at all; the knob is a runaway guard
/// (#1190, SERVE-CORE-M4).
pub const MAX_RUN_TIMEOUT_SECS: u64 = 2_592_000;

/// Refuse a `timeout_secs` outside `1..=`[`MAX_RUN_TIMEOUT_SECS`]. `None` (no
/// timeout) is valid. Every entry that accepts a run's timeout calls this, so
/// the bound is the same over HTTP, schedules, triggers, feeds and backfill.
pub fn check_run_timeout(timeout_secs: Option<u64>) -> Result<(), String> {
    match timeout_secs {
        Some(s) if !(1..=MAX_RUN_TIMEOUT_SECS).contains(&s) => Err(format!(
            "timeout_secs must be between 1 and {MAX_RUN_TIMEOUT_SECS} (omit it for no timeout)"
        )),
        _ => Ok(()),
    }
}

/// `now + secs`, or `None` when it does not fit: a stored record written by
/// an older release may hold any value, and the run then has no practical
/// deadline instead of panicking the claim task.
fn deadline_after(secs: u64) -> Option<tokio::time::Instant> {
    tokio::time::Instant::now().checked_add(Duration::from_secs(secs))
}

/// How long a shard may still run under the run's `timeout_secs` (#1190,
/// SERVE-CORE-M3). When the coordinator stamped the parent's `started_at`
/// (`run_started`), the timeout is one wall-clock for every wave of shards
/// (what is left of it, zero when it has passed, so the shard ends at once);
/// a run split by a release that does not stamp it keeps the per-shard timer.
/// `None` is no timeout. Saturating: a stored value of any size never panics.
/// The time a shard spent queued for a slot counts, because the run's clock
/// started at the split.
fn shard_timeout(
    timeout_secs: Option<u64>,
    run_started: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> Option<Duration> {
    let secs = timeout_secs?;
    let elapsed = run_started
        .map(|s| u64::try_from(now.signed_duration_since(s).num_seconds()).unwrap_or(0))
        .unwrap_or(0);
    Some(Duration::from_secs(secs.saturating_sub(elapsed)))
}

/// The instant a claimed run's own timeout ends its retries, if it has one.
fn retry_deadline(rec: &RunRecord) -> Option<tokio::time::Instant> {
    rec.timeout_secs.and_then(deadline_after)
}

/// End a claimed run that stopped before it executed: a hand-back (the
/// reload bound, or a clustered shutdown) queues its release for a peer;
/// anything else is finalized.
async fn stop_claimed(state: &ServerState, rec: &RunRecord, term: Terminal) {
    if !matches!(term, Terminal::HandBack { .. }) {
        crate::runtime::server::forget_default_base_mismatch(&rec.run_id);
    }
    let hand_back_term = matches!(term, Terminal::HandBack { .. })
        || (matches!(term, Terminal::ShutdownFailed { .. }) && state.cluster().enabled());
    if hand_back_term {
        if matches!(term, Terminal::HandBack { .. }) {
            metrics::record_claim_reload_timeout("run");
        }
        if release_for_peer(state, rec).await {
            return;
        }
    }
    finalize(
        state,
        Some(rec.clone()),
        &rec.run_id,
        rec.submitted_at,
        term,
    )
    .await;
}

/// Wait `wait` before the next attempt of a claimed run's step: a cancel,
/// a shutdown or the run's own timeout ends it with that terminal state, and
/// so does the claim's reload `bound` (a hand-back).
#[allow(clippy::disallowed_methods)] // a runtime backoff timer, not a connector call
async fn retry_pause(
    state: &ServerState,
    rec: &RunRecord,
    cancel: &CancellationToken,
    deadline: Option<tokio::time::Instant>,
    bound: tokio::time::Instant,
    wait: Duration,
) -> Result<(), Terminal> {
    let mut until = (tokio::time::Instant::now() + wait).min(bound);
    if let Some(d) = deadline {
        until = until.min(d);
    }
    let shutdown = state.shutdown_token();
    tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(Terminal::cancelled()),
        _ = shutdown.cancelled() => return Err(Terminal::shutdown_failed()),
        _ = tokio::time::sleep_until(until) => {}
    }
    if deadline.is_some_and(|d| tokio::time::Instant::now() >= d) {
        return Err(Terminal::timeout(rec.timeout_secs.unwrap_or(0)));
    }
    if tokio::time::Instant::now() >= bound {
        return Err(Terminal::hand_back(format!(
            "its config could not be re-loaded within {}s of the claim; handed back",
            CLAIM_RELOAD_BOUND.as_secs()
        )));
    }
    Ok(())
}

/// Re-load a claimed run's config. An error that may pass (the history or a
/// secrets manager unavailable) is retried in place, with backoff, while this
/// instance keeps the run's lease, until the run's own timeout, a cancel or
/// the claim's reload `bound`; any other error fails the run (#1051). `Err`
/// is the run's terminal state.
async fn reload_with_retry(
    state: &ServerState,
    rec: &RunRecord,
    body: &str,
    cancel: &CancellationToken,
    deadline: Option<tokio::time::Instant>,
    bound: tokio::time::Instant,
) -> Result<LoadedSubmission, Terminal> {
    let mut wait = RELOAD_RETRY_BASE;
    let mut attempt = 0u32;
    loop {
        let err = match crate::runtime::server::reload(state, rec, body).await {
            Ok(l) => return Ok(l),
            Err(e) => e,
        };
        let message = err.api_error().error.message;
        if !matches!(err, ServeError::Unavailable(_)) {
            return Err(Terminal::Failed {
                reason: format!("re-loading claimed config: {message}"),
                records: 0,
                invs: Vec::new(),
            });
        }
        // A default-config mismatch is not waited out holding a concurrency
        // slot: in a cluster the run goes back to pending so a replica whose
        // default config matches (or this one, once reloaded) claims it.
        if state.cluster().enabled()
            && message.contains(crate::runtime::server::DEFAULT_CONFIG_CHANGED)
        {
            return Err(Terminal::hand_back(format!(
                "this server's default config does not match the run's; handed back ({message})"
            )));
        }
        attempt += 1;
        metrics::record_run_reload_retry();
        tracing::warn!(
            run_id = %rec.run_id,
            attempt,
            retry_in_secs = wait.as_secs(),
            error = %message,
            "re-loading a claimed run's config failed for now; retrying"
        );
        retry_pause(state, rec, cancel, deadline, bound, wait).await?;
        wait = (wait * 2).min(RELOAD_RETRY_MAX);
    }
}

/// Expand a claimed run into shards ([`coordinate_sharded_run`]), waiting
/// out an unavailable history exactly as [`reload_with_retry`] does. `Ok` is
/// whether it was sharded; `Err` is the run's terminal state.
async fn shard_with_retry(
    state: &ServerState,
    rec: &RunRecord,
    loaded: &LoadedSubmission,
    count: usize,
    cancel: &CancellationToken,
    deadline: Option<tokio::time::Instant>,
    bound: tokio::time::Instant,
) -> Result<bool, Terminal> {
    let mut wait = RELOAD_RETRY_BASE;
    loop {
        if cancel.is_cancelled() {
            return Err(Terminal::cancelled());
        }
        match coordinate_sharded_run_until(state, rec, loaded, count, cancel, deadline).await {
            Ok(Coordinated::Whole) => return Ok(false),
            Ok(Coordinated::Sharded | Coordinated::Lost) => return Ok(true),
            Ok(Coordinated::Cancelled) => return Err(Terminal::cancelled()),
            Ok(Coordinated::Shutdown) => return Err(Terminal::shutdown_failed()),
            Ok(Coordinated::TimedOut) => {
                return Err(Terminal::timeout(rec.timeout_secs.unwrap_or(0)));
            }
            Err(crate::error::CliError::HistoryUnavailable(m)) => {
                metrics::record_run_reload_retry();
                tracing::warn!(run_id = %rec.run_id, error = %m, "sharding a claimed run waits for the run history");
                retry_pause(state, rec, cancel, deadline, bound, wait).await?;
                wait = (wait * 2).min(RELOAD_RETRY_MAX);
            }
            Err(e) => {
                return Err(Terminal::Failed {
                    reason: format!("sharding: {e}"),
                    records: 0,
                    invs: Vec::new(),
                });
            }
        }
    }
}

/// What [`coordinate_sharded_run`] did with a claimed run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Coordinated {
    /// Not shardable: the caller runs it whole.
    Whole,
    /// Split into shards; the shard loop runs them.
    Sharded,
    /// Another instance holds the run now: nothing to do here.
    Lost,
    /// A cancel was requested before the split.
    Cancelled,
    /// The server began shutting down while the plan was computed.
    Shutdown,
    /// The run's own timeout ended while the plan was computed.
    TimedOut,
}

/// Coordinator step (Mode B): split a sharded run into `faucet_serve_shards`
/// rows.
///
/// The shard plan is computed first (a bounds query may scan), with no
/// history write; then [`RunHistory::coordinate_shards`] flips the run to
/// `sharded` and inserts every shard row in one transaction, only while this
/// instance owns the run, it is `running`, no cancel is requested and it has
/// no shard rows. So two coordinators (a stalled first claimer and the peer
/// that reclaimed the run) never mix two plans, a cancel requested before the
/// split stops it, and a crash before the commit leaves a `running` run that
/// reclaim hands to another instance rather than a `sharded` run with no
/// shards. (A release before this one still splits without the fence; a run
/// whose second coordinator is such a release can still mix plans during a
/// rolling upgrade.)
///
/// [`RunHistory::coordinate_shards`]: crate::serve::history::RunHistory::coordinate_shards
#[cfg(test)]
async fn coordinate_sharded_run(
    state: &ServerState,
    rec: &RunRecord,
    loaded: &LoadedSubmission,
    count: usize,
    cancel: &CancellationToken,
) -> crate::error::CliResult<Coordinated> {
    coordinate_sharded_run_until(state, rec, loaded, count, cancel, None).await
}

/// [`coordinate_sharded_run`] with the run's own `deadline`. Building the
/// source and asking it for its shard bounds may scan a large table or hang
/// on a backend, so that step is raced against a cancel, a shutdown and the
/// deadline; dropping it closes the source's connection. The history write
/// that follows is one fenced transaction and is **not** raced: dropping it
/// mid-commit could leave a `sharded` run this instance believes cancelled
/// (#1190, SERVE-CORE-L27).
#[allow(clippy::disallowed_methods)] // races a deadline timer, not a connector call
async fn coordinate_sharded_run_until(
    state: &ServerState,
    rec: &RunRecord,
    loaded: &LoadedSubmission,
    count: usize,
    cancel: &CancellationToken,
    deadline: Option<tokio::time::Instant>,
) -> crate::error::CliResult<Coordinated> {
    use crate::error::CliError;
    use crate::serve::history::CoordinateOutcome;
    let run_id = rec.run_id.as_str();

    // Sharding applies to a single-source pipeline; a matrix fan-out is not
    // shardable (each row is already an independent unit — use Mode A).
    if loaded.nodes.len() != 1 {
        tracing::warn!(
            run_id,
            nodes = loaded.nodes.len(),
            "shard requested but the run is not a single-node pipeline; running it whole"
        );
        return Ok(Coordinated::Whole);
    }
    let node = &loaded.nodes[0];
    let auth = loaded
        .auth_catalog()
        .map_err(|e| CliError::Internal(format!("auth catalog: {e}")))?;
    let plan = async {
        let source =
            build_source(&node.source.kind, node.source.config.clone(), &auth, None).await?;
        if !source.is_shardable() {
            tracing::warn!(
                run_id,
                kind = %node.source.kind,
                "source is not shardable; running the run whole"
            );
            return Ok(None);
        }
        source
            .enumerate_shards(count.min(faucet_core::shard::MAX_SHARDS))
            .await
            .map(Some)
            .map_err(|e| CliError::Internal(format!("enumerate_shards: {e}")))
    };
    let shutdown = state.shutdown_token();
    let timed_out = async {
        match deadline {
            Some(d) => tokio::time::sleep_until(d).await,
            None => std::future::pending::<()>().await,
        }
    };
    let planned = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Ok(Coordinated::Cancelled),
        _ = shutdown.cancelled() => return Ok(Coordinated::Shutdown),
        _ = timed_out => return Ok(Coordinated::TimedOut),
        planned = plan => planned?,
    };
    let Some(shards) = planned else {
        return Ok(Coordinated::Whole);
    };
    if cancel.is_cancelled() {
        return Ok(Coordinated::Cancelled);
    }
    let inserts: Vec<ShardInsert> = shards
        .iter()
        .map(|s| ShardInsert {
            shard_id: s.id.clone(),
            descriptor: s.descriptor.clone(),
            size_estimate: s.size_estimate,
        })
        .collect();
    // The claimed record itself, not a re-read (#1168, R27): a degraded
    // history answers a read with its empty memory store, and the split is
    // owner- and claim-fenced, so nothing a peer could have changed is lost.
    let mut sharded = rec.clone();
    sharded.status = RunStatus::Sharded;
    // The split is the run's start: its timeout and duration budget count
    // from here, across every wave of shards (#1190, SERVE-CORE-M3). Stamped
    // only once every live member reads it as the anchor, so a replica from
    // before this change never takes the parent's `started_at` as a budget
    // anchor while it still runs a per-shard timer.
    if sharded.started_at.is_none()
        && crate::runtime::server::members_have(state, crate::serve::history::CAP_SHARD_START)
            .await
            .unwrap_or(false)
    {
        sharded.started_at = Some(Utc::now());
    }
    let outcome = state
        .history()
        .coordinate_shards(&sharded, &inserts)
        .await
        .map_err(history_cli_error)?;
    metrics::record_shard_coordination(match outcome {
        CoordinateOutcome::Sharded { .. } => "sharded",
        CoordinateOutcome::NotOwner => "not_owner",
        CoordinateOutcome::CancelRequested => "cancelled",
    });
    match outcome {
        CoordinateOutcome::Sharded { inserted } => {
            tracing::info!(
                run_id,
                shards = inserts.len(),
                inserted,
                "split the run into shards (Mode B)"
            );
            // Wake the local claim loop so it picks up the new shards.
            state.cluster().kick();
            Ok(Coordinated::Sharded)
        }
        CoordinateOutcome::NotOwner => {
            tracing::warn!(
                run_id,
                "another replica holds this run now; not splitting it here"
            );
            Ok(Coordinated::Lost)
        }
        CoordinateOutcome::CancelRequested => {
            tracing::info!(run_id, "cancelled while it was being split into shards");
            Ok(Coordinated::Cancelled)
        }
    }
}

/// A history failure while coordinating: one that may pass is
/// [`CliError::HistoryUnavailable`](crate::error::CliError::HistoryUnavailable),
/// so the coordinator waits it out rather than failing the run (#1051).
fn history_cli_error(e: crate::serve::history::HistoryError) -> crate::error::CliError {
    if e.is_transient() {
        crate::error::CliError::HistoryUnavailable(e.to_string())
    } else {
        crate::error::CliError::Internal(e.to_string())
    }
}

/// Execute one claimed shard (Mode B): rebuild + narrow the source to the shard,
/// run it under a permit, owner-fenced-finalize the shard, then finalize the
/// parent run once every shard is terminal.
///
/// Everything that makes the claim visible happens here, synchronously in the
/// claim loop's frame (#1168, R24/R28): one cancel token for the whole life of
/// the shard (reload, permit wait, execution) registered under the claim, the
/// in-flight slot, and the execution permit the loop took before it claimed.
pub fn resume_claimed_shard(
    state: ServerState,
    claimed: ClaimedShard,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
) {
    let ClaimedShard {
        run_id,
        shard_id,
        descriptor,
        run,
        claim,
    } = claimed;
    let coop = CancellationToken::new();
    state
        .registry()
        .register_shard_claimed(&run_id, &shard_id, coop.clone(), &claim);
    // Count the shard in `in_flight` so the shutdown drain waits for it and
    // fires the cooperative-flush cancel (audit #321 H5). The guard releases
    // the slot + token on EVERY return path (including panic), so a shard can
    // never leak the counter and wedge graceful shutdown.
    state.registry().mark_shard_running();
    let shard_guard = ShardInFlightGuard {
        state: state.clone(),
        run_id: run_id.clone(),
        shard_id: shard_id.clone(),
        claim: claim.clone(),
    };
    metrics::set_run_gauges(&state);
    let bound = tokio::time::Instant::now() + CLAIM_RELOAD_BOUND;
    tokio::spawn(async move {
        let _shard_guard = shard_guard;
        let Some(body) = run.config_body.clone() else {
            tracing::error!(run_id, shard_id, "claimed shard's run has no stored config");
            finalize_shard(&state, &run_id, &shard_id, ShardOutcome::Failed, &claim).await;
            return;
        };
        // A retriable reload error is waited out in place (#1051), bounded
        // by the claim's reload window (#1168, R28).
        let loaded =
            reload_with_retry(&state, &run, &body, &coop, retry_deadline(&run), bound).await;
        let loaded = match loaded {
            Ok(l) => l,
            Err(term) => {
                let (outcome, reason) = match term {
                    Terminal::Cancelled { .. } => (ShardOutcome::Cancelled, None),
                    Terminal::HandBack { .. } | Terminal::ShutdownFailed { .. } => {
                        if matches!(term, Terminal::HandBack { .. }) {
                            metrics::record_claim_reload_timeout("shard");
                        }
                        hand_back(
                            &state,
                            PendingFinalize::ReleaseShard {
                                run_id: run_id.clone(),
                                shard_id: shard_id.clone(),
                                claim: claim.clone(),
                            },
                        )
                        .await;
                        return;
                    }
                    other => (ShardOutcome::Failed, other.into_parts().4),
                };
                tracing::error!(
                    run_id,
                    shard_id,
                    error = reason.as_deref().unwrap_or("cancelled"),
                    "re-loading shard config failed"
                );
                finalize_shard(&state, &run_id, &shard_id, outcome, &claim).await;
                return;
            }
        };
        // A cancel (or the lease fence) that fired while the reload ran.
        if coop.is_cancelled() {
            finalize_shard(&state, &run_id, &shard_id, ShardOutcome::Cancelled, &claim).await;
            return;
        }

        let _permit = match permit {
            Some(p) => p,
            None => state
                .semaphore()
                .acquire_owned()
                .await
                .expect("semaphore not closed"),
        };
        if coop.is_cancelled() {
            finalize_shard(&state, &run_id, &shard_id, ShardOutcome::Cancelled, &claim).await;
            return;
        }
        // The shard starts only while this instance still holds this claim
        // (#1168, R26): a peer (or a later claim of this instance) that took
        // the row over runs it, and this attempt never reaches a sink.
        let history = state.history();
        match start_claimed(&state, &coop, "shard", || {
            history.start_shard(&run_id, &shard_id, Fence::Claimed(&claim))
        })
        .await
        {
            StartOutcome::Started => {}
            StartOutcome::Lost => return,
            StartOutcome::Refused => {
                hand_back(
                    &state,
                    PendingFinalize::ReleaseShard {
                        run_id: run_id.clone(),
                        shard_id: shard_id.clone(),
                        claim: claim.clone(),
                    },
                )
                .await;
                return;
            }
        }

        // A shard claimed after an earlier shard of this run finished here
        // (which closed the run's log buffer) logs normally again, and its
        // writer watermark is registered before it can log.
        state.log_hub().open_run(&run_id).await;
        let shard = faucet_core::ShardSpec {
            id: shard_id.clone(),
            descriptor,
            size_estimate: None,
        };
        let principal = crate::runtime::Principal::stored(&state, AuthContext::runtime(), &run);
        let (result, exit) = crate::runtime::under(
            &principal,
            crate::executor::with_untrusted_targets(
                run.caller_config || !run.caller_params.is_empty(),
                execute_shard(
                    &state,
                    &principal,
                    loaded,
                    &run_id,
                    &shard_id,
                    shard,
                    coop,
                    run.timeout_secs,
                    run.clock.clone(),
                    run.concurrency,
                    run.submitted_at,
                    run.started_at,
                ),
            ),
        )
        .await;

        // A clustered shutdown hands the shard back to the cluster instead of
        // failing it, as it does a whole run (#789 SERVE-25): a peer resumes it
        // from its per-shard bookmark.
        if exit == ShardExit::Fenced || (exit == ShardExit::Shutdown && state.cluster().enabled()) {
            hand_back(
                &state,
                PendingFinalize::ReleaseShard {
                    run_id: run_id.clone(),
                    shard_id: shard_id.clone(),
                    claim: claim.clone(),
                },
            )
            .await;
            drop(_shard_guard);
            if !state.registry().has_run_shards(&run_id) {
                state.log_hub().finish(&run_id);
                schedule_log_drop(state.clone(), run_id.clone());
            }
            return;
        }

        finalize_shard_result(&state, &run_id, &shard_id, result, &claim).await;
        // The last of this run's shards on this instance closes its log
        // buffer: SSE readers get `End`, the tail is persisted and the
        // buffer is dropped after the drain window (#789 SERVE-35).
        drop(_shard_guard);
        if !state.registry().has_run_shards(&run_id) {
            state.log_hub().finish(&run_id);
            schedule_log_drop(state.clone(), run_id.clone());
        }
    });
}

/// What [`start_claimed`] decided.
enum StartOutcome {
    Started,
    /// A peer, or a later claim of this instance, holds the row: nothing runs.
    Lost,
    /// The start could not be recorded: nothing runs, the claim is released.
    Refused,
}

/// Record that a claimed run or shard is starting, fenced by its claim
/// (#1168, R26). A write the history refuses for a reason that may pass is
/// retried for at most [`start_retry`]; one still failing means this instance
/// cannot prove it owns the row, so it does not run it.
#[allow(clippy::disallowed_methods)] // a runtime backoff timer, not a connector call
async fn start_claimed<F, Fut>(
    state: &ServerState,
    cancel: &CancellationToken,
    kind: &'static str,
    mut start: F,
) -> StartOutcome
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool, crate::serve::history::HistoryError>>,
{
    let deadline = tokio::time::Instant::now() + start_retry(state.lease_ttl());
    let mut wait = Duration::from_millis(250);
    loop {
        match start().await {
            Ok(true) => return StartOutcome::Started,
            Ok(false) => {
                metrics::record_run_lost_ownership();
                metrics::record_stale_attempt("start");
                metrics::record_run_start_refused(kind, "lost");
                tracing::warn!(
                    kind,
                    "claim is no longer this instance's; not executing it here"
                );
                return StartOutcome::Lost;
            }
            Err(e) => {
                let now = tokio::time::Instant::now();
                if !e.is_transient() || now >= deadline || cancel.is_cancelled() {
                    metrics::record_run_start_refused(kind, "history");
                    tracing::error!(
                        kind,
                        error = %e,
                        fenced = state.cluster().is_fenced(),
                        "could not record the start of a claimed run; not executing it, handing \
                         the claim back"
                    );
                    return StartOutcome::Refused;
                }
                tokio::time::sleep(wait.min(deadline - now)).await;
                wait = (wait * 2).min(Duration::from_secs(2));
            }
        }
    }
}

/// How long a claimed run's start is retried: a third of the lease TTL, at
/// most ten seconds (#1168, R26).
pub(crate) fn start_retry(lease_ttl: Duration) -> Duration {
    (lease_ttl / 3).min(Duration::from_secs(10))
}

/// Run one shard's pipeline (single node, source narrowed via `opts.shard`).
/// Does not touch the parent run record — the caller finalizes the shard and
/// the parent. The flag is `true` when a server shutdown interrupted it.
#[allow(clippy::too_many_arguments)]
#[allow(clippy::disallowed_methods)] // a runtime timer, not a connector backend call
async fn execute_shard(
    state: &ServerState,
    principal: &crate::runtime::Principal,
    loaded: LoadedSubmission,
    run_id: &str,
    shard_id: &str,
    shard: faucet_core::ShardSpec,
    coop: CancellationToken,
    timeout_secs: Option<u64>,
    clock_flag: Option<String>,
    concurrency: Option<usize>,
    submitted_at: DateTime<Utc>,
    run_started_at: Option<DateTime<Utc>>,
) -> (ShardResult, ShardExit) {
    let auth = match loaded.auth_catalog() {
        Ok(a) => a,
        Err(e) => {
            tracing::error!(run_id, shard_id, "shard auth catalog: {e}");
            return (ShardOutcome::Failed.into(), ShardExit::Finished);
        }
    };
    let LoadedSubmission {
        cfg, nodes, tenant, ..
    } = loaded;
    let clock = match resolve_clock(clock_flag.as_deref(), submitted_at) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(
                run_id,
                shard_id,
                "shard clock: {}",
                e.api_error().error.message
            );
            return (ShardOutcome::Failed.into(), ShardExit::Finished);
        }
    };
    // A shard's budget is the run's: granted from the run's ledger, measured
    // from when the run started.
    // From the claimed record, not a history read (#1168, R27): a degraded
    // history would answer with its empty memory store and mis-anchor the
    // run's duration budget.
    let run_started = run_started_at.unwrap_or(submitted_at);
    // `coop` is the per-shard cancel token registered by `resume_claimed_shard`;
    // a cross-instance cancel (F10), a server shutdown, or a timeout all fire it
    // so the shard's pipeline flushes at its next page boundary. A shard is not
    // recorded in the catalog: its records and URIs are a slice of the row's.
    let opts = match crate::runtime::server::governed_options(
        state,
        &cfg,
        tenant.as_deref(),
        crate::runtime::server::GovernedRun {
            run_id: run_id.to_string(),
            auth,
            clock,
            cancel: coop.clone(),
            concurrency,
            shard: Some(shard),
            run_started: Some(run_started),
            #[cfg(feature = "notify")]
            notifier: None,
            catalog: false,
            feed: crate::executor::FeedRun::Refused,
        },
    ) {
        Ok(o) => o,
        Err(e) => {
            tracing::error!(run_id, shard_id, "shard {e}");
            return (ShardOutcome::Failed.into(), ShardExit::Finished);
        }
    };

    let budget_state = opts.budget_state.clone();
    let server_shutdown = state.shutdown_token();
    let span = tracing::info_span!(parent: None, "faucet.serve.shard", serve_run_id = %run_id, shard = %shard_id);
    let audit_state = state.clone();
    let audit_run_id = run_id.to_string();
    let principal = principal.clone();
    let work = async move {
        let result = crate::runtime::run(&principal, nodes, opts).await;
        audit_runtime_policy_denials(&audit_state, &audit_run_id, principal.tenant(), &result)
            .await;
        classify_run(result)
    }
    .instrument(span);
    tokio::pin!(work);
    let timeout_fut = async {
        match shard_timeout(timeout_secs, run_started_at, Utc::now()) {
            Some(d) => tokio::time::sleep(d).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(timeout_fut);

    // Cancel triggers (shutdown / timeout) cooperatively cancel + flush, like
    // execute_run. A failed shard simply returns false → its lease eventually
    // reassigns it (or it poisons after max_attempts).
    // A cross-instance cancel (F10) flows in via the shard's registered coop
    // token: `cancel_run` flags the parent → `pending_cancellations` →
    // `claim_loop` fires `registry().cancel(run_id)`. The token is registered
    // under the run id by `resume_claimed_shard` before this runs.
    let mut fenced = false;
    let terminal = tokio::select! {
        biased;
        // A cancelled shard's pipeline also returns Ok, so the cancel is checked first.
        _ = coop.cancelled() => {
            // Fired by the claim loop for a remote cancel. Flush within the grace
            // window; a cooperative cancel returns Ok(partial), so the shard is
            // Cancelled — but a flush that FAILS must surface, not be masked.
            fenced = state.cluster().is_fenced();
            let grace = state.cluster().flush_grace(RUN_FLUSH_GRACE);
            Terminal::cancelled()
                .after_interrupt(tokio::time::timeout(grace, &mut work).await.ok())
        }
        t = &mut work => t,
        _ = server_shutdown.cancelled() => {
            coop.cancel();
            Terminal::shutdown_failed()
                .after_interrupt(tokio::time::timeout(RUN_FLUSH_GRACE, &mut work).await.ok())
        }
        _ = &mut timeout_fut => {
            coop.cancel();
            Terminal::timeout(timeout_secs.unwrap_or(0))
                .after_interrupt(tokio::time::timeout(RUN_FLUSH_GRACE, &mut work).await.ok())
        }
    };
    // Return the allowance this shard was granted but did not spend, on every
    // exit; a missed return only stops the run early.
    if let Some(budget) = &budget_state {
        budget.close().await;
    }
    let exit = match terminal {
        Terminal::ShutdownFailed { .. } => ShardExit::Shutdown,
        Terminal::Cancelled { .. } if fenced => ShardExit::Fenced,
        _ => ShardExit::Finished,
    };
    let outcome = match terminal {
        Terminal::Completed { .. } => ShardOutcome::Completed,
        Terminal::Cancelled { .. } => ShardOutcome::Cancelled,
        _ => ShardOutcome::Failed,
    };
    // What the shard wrote reaches the parent's finalize, whatever its status.
    (
        ShardResult {
            outcome,
            datasets: terminal.datasets(),
        },
        exit,
    )
}

/// Why a shard stopped, which decides whether it is finalized or handed back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShardExit {
    Finished,
    Shutdown,
    Fenced,
}

/// The owner-fenced terminal write of one shard, then the parent's finalize
/// once every shard is terminal. A write the backend refuses is queued and
/// retried from the lease loop: until it lands the shard row reads `running`
/// under this instance's renewed lease, so no peer reclaims it and the parent
/// would otherwise stay `sharded` for good.
async fn finalize_shard(
    state: &ServerState,
    run_id: &str,
    shard_id: &str,
    outcome: ShardOutcome,
    claim: &ClaimToken,
) {
    finalize_shard_result(state, run_id, shard_id, outcome.into(), claim).await;
}

/// [`finalize_shard`] for a shard that ran: its datasets go with its status,
/// so the parent can record the union (#1184).
async fn finalize_shard_result(
    state: &ServerState,
    run_id: &str,
    shard_id: &str,
    result: ShardResult,
    claim: &ClaimToken,
) {
    let pending = PendingFinalize::Shard {
        run_id: run_id.to_string(),
        shard_id: shard_id.to_string(),
        outcome: result.outcome,
        datasets: result.datasets,
        claim: claim.clone(),
    };
    if let Err(e) = write_pending(state, &pending).await {
        tracing::error!(
            run_id,
            shard_id,
            error = %e,
            "finalize_shard failed; retrying from the lease loop"
        );
        state.queue_finalize(pending);
    }
}

/// Finalize a `Sharded` parent run once all its shards are terminal. The last
/// shard to finish always observes `all_terminal` (its own `finalize_shard`
/// committed first), so the run never lingers `Sharded`. A benign double-finalize
/// (two shards finishing simultaneously) writes the same terminal status twice.
pub(crate) async fn maybe_finalize_parent(state: &ServerState, run_id: &str) {
    let progress = match state.history().shard_progress(run_id).await {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(run_id, error = %e, "shard_progress failed");
            return;
        }
    };
    if !progress.all_terminal() {
        return;
    }
    let (status, error) = progress.parent_outcome();
    // Status-fenced finalize: transitions the parent only while it is still
    // `Sharded`, and does NOT re-stamp owner/lease on the terminal record, so a
    // near-simultaneous double-finalize from two instances has a single winner
    // (F45). The loser (and any non-`Sharded` parent) is a no-op.
    match state
        .history()
        .finalize_sharded_parent(run_id, status, Utc::now(), error)
        .await
    {
        Ok(true) => {
            metrics::record_run_finished(status, status.finished_reason());
            tracing::info!(
                run_id,
                shards = progress.total,
                failed = progress.failed,
                "sharded run finalized"
            );
            // Fire the parent's completion callback exactly once — `Ok(true)` is
            // the status-fenced winner, so a near-simultaneous double-finalize
            // from two instances delivers a single callback (#481). Re-read the
            // record: `finalize_sharded_parent` takes fields, not the record, so
            // this is the only way to get the persisted terminal state.
            match state.history().get_authoritative(run_id).await {
                Ok(Some(rec)) => finalized_elsewhere(state, &rec).await,
                Ok(None) => tracing::warn!(
                    run_id,
                    "sharded parent vanished before its callback could fire"
                ),
                Err(e) => tracing::warn!(
                    run_id,
                    error = %e,
                    "could not read sharded parent for its completion callback"
                ),
            }
        }
        Ok(false) => {} // already finalized by another shard/instance — nothing to do
        Err(e) => {
            tracing::error!(run_id, error = %e, "finalizing sharded parent run failed");
        }
    }
}

/// Warn at submit when a clustered or source-sharded run is at-least-once with
/// a non-idempotent destination (F26/F39). Cluster failover and shard reclaim
/// are at-least-once by construction: an owner whose lease lapses while it is
/// still alive (slow, paused), or a reassigned shard whose source re-reads from
/// the start (postgres PK-range sharding yields no resumable bookmark), can
/// re-execute work and write **duplicate** rows to an append-mode sink. The
/// safe configuration is `write_mode: upsert`/`delete` (keyed, so re-writes are
/// idempotent); a sharded `delivery: exactly_once` run must be keyed too
/// (`check_sharding` refuses the watermark mechanism). We surface the risk loudly rather
/// than silently duplicating — the repo's #1 worst bug class.
/// Pure decision for [`warn_if_cluster_at_least_once`]: the sink kinds that
/// would write non-idempotently under cluster failover / shard reclaim. Empty
/// when the run is neither clustered nor sharded, is `exactly_once`, or every
/// sink is keyed (`upsert`/`delete`).
fn at_least_once_risky_sinks(
    loaded: &LoadedSubmission,
    clustered: bool,
    sharded: bool,
) -> Vec<&str> {
    if !(clustered || sharded) || loaded.cfg.delivery == faucet_core::DeliveryMode::ExactlyOnce {
        return Vec::new();
    }
    loaded
        .nodes
        .iter()
        .filter(|n| {
            !matches!(
                n.sink
                    .config
                    .get("write_mode")
                    .and_then(|v| v.as_str())
                    .unwrap_or("append"),
                "upsert" | "delete"
            )
        })
        .map(|n| n.sink.kind.as_str())
        .collect()
}

fn warn_if_cluster_at_least_once(loaded: &LoadedSubmission, clustered: bool, sharded: bool) {
    let risky = at_least_once_risky_sinks(loaded, clustered, sharded);
    if !risky.is_empty() {
        let scope = if sharded {
            "source-sharded (Mode B)"
        } else {
            "clustered"
        };
        tracing::warn!(
            sinks = ?risky,
            "{scope} execution is at-least-once: a failover or shard reclaim can re-run work \
             and write duplicate rows to an append-mode sink. Set `write_mode: upsert` with a \
             `key` on the destination to make re-execution idempotent (F26/F39)."
        );
    }
}

/// Best-effort release of an idempotency claim whose paired run-record upsert
/// failed (F21). No-op when the request carried no key; the release itself is
/// scoped by `run_id` (a newer run that re-claimed the key keeps its claim).
/// Release the claim of a request that failed after claiming, retrying the
/// release: a claim left behind would hold the key in doubt for a minute.
#[allow(clippy::disallowed_methods)] // a runtime backoff timer, not a connector call
async fn release_claim_with_retry(state: &ServerState, req: &SubmitRequest, run_id: &str) {
    if req.idempotency_key.is_none() {
        return;
    }
    for attempt in 0..3u32 {
        match state.history().release_idempotency(run_id).await {
            Ok(_) => return,
            Err(e) if attempt == 2 => tracing::warn!(
                run_id,
                error = %e,
                "failed to release the idempotency claim of a request that failed its preflight; \
                 the key stays in doubt until the claim ages out"
            ),
            Err(_) => tokio::time::sleep(Duration::from_millis(100 << attempt)).await,
        }
    }
}

async fn release_orphaned_claim(state: &ServerState, req: &SubmitRequest, run_id: &str) {
    if req.idempotency_key.is_some()
        && let Err(e) = state.history().release_idempotency(run_id).await
    {
        tracing::warn!(
            run_id,
            error = %e,
            "failed to release idempotency claim after a run-record write error; \
             a replay of the key may 404 until the claim self-expires"
        );
    }
}

/// Submit a run without the approval gate: the runtime's `submit`
/// (`crate::runtime::server::submit`) under a standing approval, for `actor`.
pub async fn submit(
    state: ServerState,
    req: SubmitRequest,
    actor: AuthContext,
) -> Result<SubmitResponse, ServeError> {
    let principal = submit_principal(&state, &req, actor);
    crate::runtime::server::submit(
        &state,
        &principal,
        req,
        crate::runtime::server::Approval::Standing,
    )
    .await?
    .accepted()
}

/// The execution stage of an admitted submission: validate what only a
/// queued run needs (sharding, the callback), reserve a queue slot, run the
/// `doctor_first` preflight, claim the idempotency key, record the run and
/// spawn it — or store it pending for a cluster peer. Called only by the
/// runtime, after every gate.
pub(crate) async fn enqueue(
    state: &ServerState,
    principal: &crate::runtime::Principal,
    admitted: crate::runtime::server::Admitted,
    req: SubmitRequest,
) -> Result<SubmitResponse, ServeError> {
    let state = state.clone();
    let actor = principal.actor();
    let crate::runtime::server::Admitted {
        loaded,
        admission: _admission,
        ..
    } = admitted;

    // Recorded on a single server too, so a restart's resume is checked.
    let dynamic_rows_digest = crate::runtime::server::dynamic_rows_digest(&loaded)?;
    // At-least-once duplicate-write warning for clustered / source-sharded runs
    // with an append-mode destination (F26/F39).
    let sharded = loaded.cfg.shard.as_ref().is_some_and(|s| s.count >= 2);
    if sharded && state.cluster().enabled() {
        crate::expand::check_sharding(&loaded.cfg, &loaded.nodes).map_err(|e| {
            ServeError::Unprocessable {
                message: e.to_string(),
                details: None,
            }
        })?;
    }
    warn_if_cluster_at_least_once(&loaded, state.cluster().enabled(), sharded);

    // Completion-callback validation (#481) — before the queue reservation, so a
    // malformed or refused destination costs nothing and surfaces as a 422 on
    // the submission rather than as a silent no-op when the run finishes.
    if let Some(cb) = req.callback.as_ref() {
        cb.validate_for(state.callback_allow_hosts(), principal.tenant().is_some())
            .map_err(|message| ServeError::Unprocessable {
                message,
                details: None,
            })?;
        cb.reject_persisted_headers(state.persistent_history())
            .map_err(|message| ServeError::Unprocessable {
                message,
                details: None,
            })?;
    }

    // A malformed `clock` is the submission's error, not a run that fails
    // once it is queued or claimed.
    resolve_clock(req.clock.as_deref(), Utc::now())?;
    // `0` would cancel the run the moment it starts; schedules and feeds
    // already refuse it. This is the one place every submit passes through
    // (#1190, SERVE-AUTO-L5).
    if let Err(message) = check_run_timeout(req.timeout_secs) {
        return Err(ServeError::Unprocessable {
            message,
            details: None,
        });
    }

    // Reserve a queue slot first, so a Fresh idempotency claim is always followed
    // by a spawned run (no orphaned claims — spec §20.2).
    if !state.registry().try_reserve() {
        return Err(ServeError::QueueFull {
            retry_after_secs: QUEUE_FULL_RETRY_AFTER_SECS,
        });
    }
    // Releases the reservation on ANY early return below (doctor_first 422 /
    // replay / conflict / claim or upsert error). Defused just before spawn.
    let reservation = ReservationGuard::new(state.clone());
    // Nothing is admitted that could not be recorded (#1050): checked again
    // here, before the preflight and the idempotency claim, since the
    // history may have become unreachable after the admission gates.
    crate::runtime::server::refuse_while_unavailable(&state)?;

    // doctor_first preflight: run BEHIND the reservation so concurrent preflight
    // probing is bounded by `max_queued_runs` (#146 R), and AFTER the
    // idempotency claim, so a replay or a conflict never probes (#1190,
    // SERVE-CORE-L13). The (redacted) report is stored on the run record so
    // `GET /v1/runs/{id}` exposes it.
    let mut doctor_report = None;

    let run_id = uuid::Uuid::now_v7().to_string();

    // Config fingerprint (sha256) — the idempotency identity AND the value
    // recorded on the `run.submit` audit entry (#205).
    let fp_config = idempotency::fingerprint(
        &submitted_document(&req, loaded.default_base.as_deref())?,
        loaded.cfg.name.as_deref(),
    );

    // The key as stored in the idempotency table (tenant-scoped); also what
    // the run's record write confirms (#1168, R56).
    let scoped_key = req
        .idempotency_key
        .as_deref()
        .map(|k| idempotency_scope(principal.tenant(), k));
    // Idempotency claim (if a key was supplied).
    if let Some(key) = &req.idempotency_key {
        // Fold the run-affecting request fields (clock / timeout_secs / labels)
        // into the fingerprint, not just the config — so a key replayed with a
        // different backfill `clock` is a 409, not a replay of the original
        // run's window (#146 M7).
        let fp = idempotency::request_fingerprint(
            &fp_config,
            req.clock.as_deref(),
            req.timeout_secs,
            req.concurrency,
            &req.labels,
        );
        let fp = crate::serve::pools::fold_fingerprint(fp, req.pool.as_deref());
        // The callback is part of the request's identity once every member
        // can compute the fold (#1190, SERVE-CORE-L9). A claim made before
        // the upgrade, or by an older member, holds the unfolded value and is
        // matched below.
        let fold_callback =
            crate::runtime::server::members_have(&state, crate::serve::history::CAP_IDEM_CALLBACK)
                .await
                .map_err(ServeError::from)?;
        let unfolded = fp.clone();
        let fp = if fold_callback {
            idempotency::fold_callback(&fp, req.callback.as_ref())
        } else {
            fp
        };
        let key = idempotency_scope(principal.tenant(), key);
        // A claim whose run was never recorded is in doubt until it is old
        // enough that its submitter cannot still be alive, and is taken over
        // only once every member confirms its claims (#1168, R56).
        let policy = crate::serve::history::InDoubtPolicy {
            after: idem_in_doubt(state.lease_ttl()),
            takeover: crate::runtime::server::members_have(
                &state,
                crate::serve::history::CAP_IDEM_CONFIRM,
            )
            .await
            .map_err(ServeError::from)?,
        };
        let claim = |fp: String| {
            let state = state.clone();
            let key = key.clone();
            let run_id = run_id.clone();
            async move {
                state
                    .history()
                    .claim_idempotency_confirmed(
                        &key,
                        &fp,
                        &run_id,
                        state.idempotency_retention(),
                        policy,
                    )
                    .await
                    .map_err(ServeError::from)
            }
        };
        let mut outcome = claim(fp).await?;
        if matches!(outcome, Claim::Conflict) && fold_callback {
            outcome = claim(unfolded).await?;
        }
        if matches!(outcome, Claim::Conflict) && req.sealed_params.is_none() {
            // A claim stored by an earlier release (or by an older peer during
            // a rolling upgrade) holds the fingerprint of the resolved config.
            // Accept it for one release so a retry spanning the upgrade
            // replays instead of answering 409.
            outcome = claim(legacy_request_fingerprint(&req, &loaded.cfg)).await?;
        }
        match outcome {
            Claim::Fresh => {}
            Claim::Replay(existing) => {
                metrics::record_idempotency_hit();
                return replay_response(&state, &actor, &existing).await;
            }
            Claim::Conflict => {
                metrics::record_idempotency_conflict();
                return Err(ServeError::Conflict(IDEMPOTENCY_CONFLICT.into()));
            }
            Claim::InDoubt(_) => {
                metrics::record_idempotency_in_doubt("retry_later");
                return Err(ServeError::IdempotencyInDoubt {
                    retry_after_secs: IDEM_RETRY_AFTER_SECS,
                });
            }
            Claim::RunRemoved(_) => {
                return Err(ServeError::NotFoundBecause(
                    "the run for this idempotency key was removed by retention; submit again \
                     with a new key"
                        .into(),
                ));
            }
        }
        // A `Fresh` claim is recorded BEFORE the record upsert below. The memory
        // backend's `upsert` is infallible, but a SQL backend's can fail — so if
        // the upsert fails, `release_orphaned_claim` drops the claim (F21) rather
        // than leaving a replay 404-ing until the claim self-expires.
    }
    if req.doctor_first {
        // The probe must end well inside the window in which the claim is in
        // doubt, or a concurrent retry could take the claim over while this
        // request still probes (#1190, SERVE-CORE-L13).
        let bound = idem_in_doubt(state.lease_ttl()) / 2;
        let probed = tokio::time::timeout(
            bound,
            crate::runtime::under(principal, run_doctor_first(&state, &loaded)),
        )
        .await
        .unwrap_or_else(|_| {
            Err(ServeError::Unprocessable {
                message: format!(
                    "the doctor_first preflight did not finish within {} s",
                    bound.as_secs()
                ),
                details: None,
            })
        });
        match probed {
            Ok(report) => doctor_report = Some(report),
            Err(e) => {
                release_claim_with_retry(&state, &req, &run_id).await;
                return Err(e);
            }
        }
    }

    let submitted_at = Utc::now();
    // The pipeline a run belongs to, whatever the run is named — what
    // `faucet status` / `/v1/state` look runs up by (#732, #735).
    let mut labels = req.labels.clone();
    // The stored label is bounded; the idempotency fingerprint above read the
    // whole value, so keys stored before this bound still match (#1190,
    // SERVE-CORE-L21).
    if let Some(v) = labels.get_mut(crate::select::LABEL_SELECTION) {
        *v = crate::serve::history::labels::bounded_value(v);
    }
    labels.entry(LABEL_PIPELINE.to_string()).or_insert_with(|| {
        loaded
            .cfg
            .name
            .clone()
            .unwrap_or_else(|| "serve".to_string())
    });
    let mut rec = RunRecord::queued(
        run_id.clone(),
        req.name.clone(),
        labels,
        req.idempotency_key.clone(),
        submitted_at,
    );
    rec.doctor_report = doctor_report;
    rec.callback = req.callback.clone();
    rec.tenant = principal.tenant().map(str::to_string);
    rec.selection = req.selection.clone();
    rec.dynamic_rows_digest = dynamic_rows_digest;
    if state.cluster().enabled() {
        rec.default_base_digest = loaded.default_base_digest.clone();
    }
    rec.depends_on = req.depends_on.clone().filter(|d| !d.is_empty());
    rec.host_access = req.server_file;
    rec.caller_config = principal.caller_body();
    rec.operator_hosts = principal.operator_hosts().map(<[String]>::to_vec);
    rec.caller_params = req.caller_fields.clone();
    rec.pool = req
        .pool
        .clone()
        .unwrap_or_else(crate::serve::pools::default_pool);
    rec.submitted_by = Some(actor.principal.clone());
    rec.dlq_location = dlq_location(&loaded);
    rec.policy_pin = loaded.policy_pin.clone();
    rec.feed = req.feed.clone();
    rec.pipeline_name_suffix = req.pipeline_name_suffix.clone();
    rec.upstream_runs = req.upstream_runs.clone();
    // What a policy change's impact checks this run against (#1051).
    #[cfg(feature = "policy")]
    if state.policy_file().is_none() {
        rec.policy_projection = Some(crate::serve::policies::projection(
            &req.config,
            req.config_format.into(),
        ));
    }

    if state.cluster().enabled() {
        // Cluster mode: persist the RAW config so any instance can re-resolve +
        // run it, mark the run Pending, and wake the local claim loop. No local
        // queue slot / spawn — the claim loop owns execution.
        rec.status = RunStatus::Pending;
        rec.config_body = Some(crate::serve::sealed::persisted_body(
            &state,
            &run_id,
            match &req.sealed_params {
                Some(sp) => sp.body().to_string(),
                None => req.config.clone(),
            },
        ));
        if let Some(sp) = &req.sealed_params {
            for v in rec.labels.values_mut() {
                *v = sp.redact_text(v);
            }
        }
        rec.config_format = Some(req.config_format.into());
        rec.timeout_secs = req.timeout_secs;
        rec.clock = req.clock.clone();
        rec.concurrency = req.concurrency;
        // The tenant link goes first (#789 SERVE-29): once the record exists
        // a peer may claim and run it, so nothing may fail after that.
        if let Err(e) = link_tenant_run(&state, &rec).await {
            release_orphaned_claim(&state, &req, &run_id).await;
            return Err(e);
        }
        // The sealed values go before the record a peer would claim (#956).
        if let Some(sp) = &req.sealed_params
            && let Err(e) = crate::serve::sealed::store(&state, &run_id, sp).await
        {
            release_orphaned_claim(&state, &req, &run_id).await;
            return Err(e);
        }
        // The run record and the confirmation of the idempotency claim are one
        // transaction (#1168, R56): the claim is still this run's, or nothing
        // is written.
        match state
            .history()
            .insert_new_confirming(&rec, scoped_key.as_deref())
            .await
        {
            Ok(crate::serve::history::AdmitOutcome::Inserted) => {
                store_request_digest(&state, scoped_key.as_deref(), &run_id, &req).await;
            }
            Ok(crate::serve::history::AdmitOutcome::Exists) => {
                if req.sealed_params.is_some() {
                    crate::serve::sealed::forget(&state, &run_id).await;
                }
                release_orphaned_claim(&state, &req, &run_id).await;
                return Err(ServeError::Internal(format!(
                    "run id {run_id} is already recorded"
                )));
            }
            Ok(crate::serve::history::AdmitOutcome::ClaimLost) => {
                // Only this submitter's own run id is forgotten: the takeover
                // run has another id, so the winner's sealed values stay.
                if req.sealed_params.is_some() {
                    crate::serve::sealed::forget(&state, &run_id).await;
                }
                return Err(claim_lost());
            }
            Err(e) => {
                if req.sealed_params.is_some() {
                    crate::serve::sealed::forget(&state, &run_id).await;
                }
                // The record write that should follow a `Fresh` claim failed — release
                // the orphaned claim so a replay starts fresh instead of 404-ing for
                // the whole retention window (F21). Best-effort.
                release_orphaned_claim(&state, &req, &run_id).await;
                return Err(ServeError::from(e));
            }
        }
        // The admission lock is per instance, so two instances can both have
        // admitted the last slot: re-count with the record in place and back
        // out (#789 SERVE-43). Racing submitters may both back out — the safe
        // direction; either retries.
        #[cfg(feature = "tenants")]
        if let Some(t) = rec.tenant.as_deref()
            && let Some(refusal) =
                recount_refusal(t, crate::serve::tenants::over_limit(&state, t).await)
        {
            back_out_pending(&state, &run_id).await;
            release_orphaned_claim(&state, &req, &run_id).await;
            return Err(refusal);
        }
        // Release the local queue reservation (cluster runs are bounded by the
        // claim loop + semaphore, not the submit-side queue).
        drop(reservation);
        state.cluster().kick();
        crate::serve::audit::write(
            &state,
            &actor,
            "run.submit",
            Some(run_id.clone()),
            Some(fp_config.clone()),
            "ok",
        )
        .await;
        return Ok(SubmitResponse {
            run_id,
            status: RunStatus::Pending,
            submitted_at,
        });
    }

    if let Err(e) = link_tenant_run(&state, &rec).await {
        release_orphaned_claim(&state, &req, &run_id).await;
        return Err(e);
    }
    // The admission write is never kept in memory only (#1050): a history
    // that fails now refuses the run before anything has run.
    match state
        .history()
        .insert_new_confirming(&rec, scoped_key.as_deref())
        .await
    {
        Ok(crate::serve::history::AdmitOutcome::Inserted) => {
            store_request_digest(&state, scoped_key.as_deref(), &run_id, &req).await;
        }
        Ok(crate::serve::history::AdmitOutcome::Exists) => {
            release_orphaned_claim(&state, &req, &run_id).await;
            return Err(ServeError::Internal(format!(
                "run id {run_id} is already recorded"
            )));
        }
        Ok(crate::serve::history::AdmitOutcome::ClaimLost) => {
            return Err(claim_lost());
        }
        Err(e) => {
            // See the cluster path above: release the orphaned claim (F21).
            release_orphaned_claim(&state, &req, &run_id).await;
            return Err(ServeError::from(e));
        }
    }

    let run_token = CancellationToken::new();
    state
        .registry()
        .register_run(run_id.clone(), run_token.clone(), rec.tenant.clone());
    metrics::set_run_gauges(&state);

    // The spawned task now owns the queued→running→finished lifecycle.
    reservation.defuse();
    spawn_run(
        state.clone(),
        principal.clone(),
        loaded,
        req,
        run_id.clone(),
        run_token,
        submitted_at,
        rec,
    );

    crate::serve::audit::write(
        &state,
        &actor,
        "run.submit",
        Some(run_id.clone()),
        Some(fp_config.clone()),
        "ok",
    )
    .await;

    Ok(SubmitResponse {
        run_id,
        status: RunStatus::Queued,
        submitted_at,
    })
}

/// How long a client is told to wait before retrying a submission whose
/// idempotency claim is still in doubt (#1168, R56).
const IDEM_RETRY_AFTER_SECS: u64 = 5;

/// How long an idempotency claim whose run is not yet recorded is in doubt
/// (its submitter may still be about to record it): `max(60 s, 2 x lease TTL)`
/// (#1168, R56).
pub(crate) fn idem_in_doubt(lease_ttl: Duration) -> Duration {
    Duration::from_secs(60).max(lease_ttl * 2)
}

/// The answer for a submitter whose idempotency claim was taken over while it
/// was recording its run: nothing was recorded, the key now belongs to another
/// run (#1168, R56).
fn claim_lost() -> ServeError {
    metrics::record_idempotency_in_doubt("claim_lost");
    ServeError::IdempotencyInDoubt {
        retry_after_secs: IDEM_RETRY_AFTER_SECS,
    }
}

/// Record a tenant run in the run → tenant mapping (#709) so a listing can
/// filter by tenant. A failure fails the submission: an unmapped tenant run
/// would be invisible to the tenant's own listing.
async fn link_tenant_run(state: &ServerState, rec: &RunRecord) -> Result<(), ServeError> {
    if let Some(t) = &rec.tenant {
        state
            .history()
            .tenant_run_link(&rec.run_id, t)
            .await
            .map_err(ServeError::from)?;
    }
    Ok(())
}

/// Run the `doctor_first` probes; on any failure return 422 with the report.
/// Run the `doctor_first` probes. On success returns the (redacted) report so
/// the caller can store it on the run record (`doctor_report`); on any probe
/// failure returns 422 with the same redacted report as `details`.
pub(crate) async fn run_doctor_first(
    state: &ServerState,
    loaded: &LoadedSubmission,
) -> Result<serde_json::Value, ServeError> {
    use faucet_core::check::CheckContext;
    loaded.require_matrix()?;
    let auth = loaded
        .auth_catalog()
        .map_err(|e| ServeError::Unprocessable {
            message: e.to_string(),
            details: None,
        })?;
    let ctx = CheckContext {
        timeout: state.probe_timeout(),
    };
    // Same pipeline-name derivation as the run path above, so SLA probes read
    // the state keys the executor writes.
    let pipeline_name = loaded
        .tenant
        .as_ref()
        .map(|t| t.state_scope())
        .unwrap_or_default()
        .prefix(loaded.cfg.name.as_deref().unwrap_or("serve"));
    let mut invs = crate::commands::doctor::probe_roots(
        &loaded.nodes,
        &auth,
        &ctx,
        loaded.cfg.sla.as_ref(),
        loaded.cfg.profiling.as_ref(),
        &pipeline_name,
    )
    .await;
    let failed = crate::commands::doctor::count_failures(&invs);
    // Redact regardless of outcome — the report is surfaced either way (as the
    // 422 `details` on failure, or stored on the run record on success).
    crate::commands::doctor::redact_invocations(&mut invs);
    let report = serde_json::json!({ "invocations": invs });
    if failed > 0 {
        return Err(ServeError::Unprocessable {
            message: format!("doctor_first preflight failed: {failed} probe(s) failed"),
            details: Some(report),
        });
    }
    Ok(report)
}

/// Build the replay response for an idempotency hit (the existing run's status).
/// The digest of a keyed request: everything that makes the request what it is
/// (its body and every field that changes the run it starts), the origin the
/// body was trusted under, and the server's `--default-config`. Two requests
/// with one digest under one key are the same request, so a replay may be
/// answered from the run the first one made without loading the config again
/// (#1190, SERVE-CORE-L13). `None` without a key.
pub(crate) fn request_digest(
    state: &ServerState,
    principal: &crate::runtime::Principal,
    req: &SubmitRequest,
) -> Option<String> {
    use sha2::{Digest, Sha256};
    req.idempotency_key.as_ref()?;
    let mut body = serde_json::to_value(req).ok()?;
    if let Some(o) = body.as_object_mut() {
        // Only the key's owner can replay it; the callback's headers are part
        // of the request but never stored, only hashed with the rest.
        o.remove("idempotency_key");
    }
    let tagged = serde_json::json!({
        "v": 1,
        "request": body,
        "caller_body": principal.caller_body(),
        "trusted_config": req.trusted_config,
        "server_file": req.server_file,
        "default_base": state.default_base_digest(),
    });
    let bytes = serde_json::to_vec(&tagged).ok()?;
    Some(format!("{:x}", Sha256::digest(bytes)))
}

/// Tag the claim of a run just recorded with its request's digest. Best
/// effort: a claim without one is simply replayed on the full path.
async fn store_request_digest(
    state: &ServerState,
    scoped_key: Option<&str>,
    run_id: &str,
    req: &SubmitRequest,
) {
    let (Some(key), Some(digest)) = (scoped_key, req.request_digest.as_deref()) else {
        return;
    };
    if let Err(e) = state
        .history()
        .idempotency_set_digest(key, run_id, digest)
        .await
    {
        tracing::debug!(run_id, error = %e, "idempotency request digest not stored");
    }
}

pub(crate) async fn replay_response(
    state: &ServerState,
    actor: &AuthContext,
    run_id: &str,
) -> Result<SubmitResponse, ServeError> {
    let rec = state
        .history()
        .get(run_id)
        .await
        .map_err(ServeError::from)?
        .ok_or(ServeError::NotFound)?;
    if !actor.sees_tenant(rec.tenant.as_deref()) {
        return Err(ServeError::Conflict(IDEMPOTENCY_CONFLICT.into()));
    }
    Ok(SubmitResponse {
        run_id: rec.run_id,
        status: rec.status,
        submitted_at: rec.submitted_at,
    })
}

/// Prefixes of the idempotency keys the server derives itself (tenant
/// namespaces, trigger fires, schedule ticks, backfill units, approved
/// changes).
pub(crate) const RESERVED_IDEMPOTENCY_PREFIXES: &[&str] = &[
    "tenant:",
    "trig:",
    "sched:",
    "backfill:",
    "change:",
    "feed:",
];

/// How a run's `feed` source reads: refused in an ordinary run, bound to the
/// claimed range in a delivery run.
async fn feed_run(
    state: &ServerState,
    binding: Option<&crate::serve::history::feeds::RunFeedBinding>,
) -> Result<crate::executor::FeedRun, String> {
    let Some(binding) = binding else {
        return Ok(crate::executor::FeedRun::Refused);
    };
    #[cfg(feature = "feeds")]
    {
        let binding = binding
            .binding()
            .map_err(|e| format!("feed binding: {e}"))?;
        let execution = state
            .feeds()
            .execution(state, &binding)
            .await
            .map_err(|e| format!("feed store: {e}"))?;
        Ok(crate::executor::FeedRun::Delivery(Box::new(execution)))
    }
    #[cfg(not(feature = "feeds"))]
    {
        let _ = (state, binding);
        Err("this run delivers a feed, and this server is built without the `feeds` feature".into())
    }
}

/// Refuse a caller's idempotency key in a namespace the server derives keys
/// in: an unscoped caller could otherwise occupy a tenant's key or a
/// trigger's fire and turn the real one into a replay of its run.
pub(crate) fn refuse_reserved_idempotency_key(key: Option<&str>) -> Result<(), ServeError> {
    match key {
        Some(k)
            if RESERVED_IDEMPOTENCY_PREFIXES
                .iter()
                .any(|p| k.starts_with(p)) =>
        {
            Err(ServeError::BadConfig(format!(
                "idempotency_key '{k}' uses a prefix the server reserves for its own keys \
                 ({}); choose another key",
                RESERVED_IDEMPOTENCY_PREFIXES.join(", ")
            )))
        }
        _ => Ok(()),
    }
}

/// The key an idempotency claim is stored under: a tenant's keys live in
/// their own namespace, so two tenants sending the same key never meet.
/// The longest idempotency key (as stored, with a tenant's prefix) a submit
/// accepts (#1190, SERVE-CORE-L25).
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 2048;
/// The longest run `name`, in characters.
pub const MAX_RUN_NAME_CHARS: usize = 256;
/// The longest change-request or run `reason`, in characters.
pub const MAX_REASON_CHARS: usize = 1024;

/// Refuse what a run's `idempotency_key`, `name` and `reason` may not hold:
/// a scoped key over 2,048 bytes or with a NUL (Postgres TEXT cannot store
/// one), a name over 256 characters, a reason over 1,024.
pub fn check_request_text(
    tenant: Option<&str>,
    idempotency_key: Option<&str>,
    name: Option<&str>,
    reason: Option<&str>,
) -> Result<(), String> {
    if let Some(key) = idempotency_key {
        if key.contains('\0') {
            return Err("idempotency_key must not contain a NUL character".into());
        }
        let scoped = idempotency_scope(tenant, key).len();
        if scoped > MAX_IDEMPOTENCY_KEY_BYTES {
            return Err(format!(
                "idempotency_key is too long ({scoped} bytes including its scope; at most \
                 {MAX_IDEMPOTENCY_KEY_BYTES})"
            ));
        }
    }
    if name.is_some_and(|n| n.chars().count() > MAX_RUN_NAME_CHARS) {
        return Err(format!(
            "name is longer than {MAX_RUN_NAME_CHARS} characters"
        ));
    }
    if reason.is_some_and(|r| r.chars().count() > MAX_REASON_CHARS) {
        return Err(format!(
            "reason is longer than {MAX_REASON_CHARS} characters"
        ));
    }
    Ok(())
}

pub(crate) fn idempotency_scope(tenant: Option<&str>, key: &str) -> String {
    match tenant {
        Some(t) => format!("tenant:{t}:{key}"),
        None => key.to_string(),
    }
}

/// Releases a queue reservation on drop unless [`Self::defuse`]d. Guarantees the
/// `queued` counter is balanced on every early-return path (replay / conflict /
/// claim-or-upsert error) without a manual `release_reservation` at each site.
/// Defused once the run is handed to the spawned task, which then owns the
/// queued→running transition via `mark_running`.
struct ReservationGuard {
    state: Option<ServerState>,
}

impl ReservationGuard {
    fn new(state: ServerState) -> Self {
        Self { state: Some(state) }
    }

    /// Hand the reservation off to the spawned task (no release on drop).
    fn defuse(mut self) {
        self.state = None;
    }
}

impl Drop for ReservationGuard {
    fn drop(&mut self) {
        if let Some(state) = self.state.take() {
            state.registry().release_reservation();
            metrics::set_run_gauges(&state);
        }
    }
}

/// Releases the in-flight slot (decrement `in_flight`, drop the cancel token, wake
/// the shutdown drain) on drop — on EVERY path including panic. Without this, a
/// panic between `mark_running` and a manual `mark_finished` would leak the
/// counter and hang graceful shutdown forever.
struct InFlightGuard {
    state: ServerState,
    run_id: String,
    /// The claim this attempt runs under (`None`: a single-server run); only
    /// its own registry entry is dropped (#1168, R25).
    claim: Option<ClaimToken>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.state
            .registry()
            .mark_finished_claimed(&self.run_id, self.claim.as_ref());
        metrics::set_run_gauges(&self.state);
    }
}

/// Releases a claimed shard's in-flight slot (decrement `in_flight`, drop the
/// shard cancel token, wake the shutdown drain) on drop — on EVERY path
/// including panic. Mirrors [`InFlightGuard`] but keys on the per-shard token so
/// a Mode-B shard participates in the graceful-shutdown drain (audit #321 H5).
struct ShardInFlightGuard {
    state: ServerState,
    run_id: String,
    shard_id: String,
    claim: ClaimToken,
}

impl Drop for ShardInFlightGuard {
    fn drop(&mut self) {
        self.state.registry().mark_shard_finished_claimed(
            &self.run_id,
            &self.shard_id,
            Some(&self.claim),
        );
        metrics::set_run_gauges(&self.state);
    }
}

/// Terminal classification of a run task.
enum Terminal {
    Completed {
        records: u64,
        invs: Vec<InvocationRecord>,
    },
    Failed {
        reason: String,
        records: u64,
        invs: Vec<InvocationRecord>,
    },
    /// The interrupted variants keep what the pipeline wrote before it
    /// stopped (#789 SERVE-28): rows landed even though the run did not finish.
    Timeout {
        secs: u64,
        records: u64,
        invs: Vec<InvocationRecord>,
    },
    Cancelled {
        records: u64,
        invs: Vec<InvocationRecord>,
    },
    ShutdownFailed {
        records: u64,
        invs: Vec<InvocationRecord>,
    },
    /// A claimed run or shard that could not get started within the claim's
    /// reload window: released for a peer (or a later poll), not failed
    /// (#1168, R28).
    HandBack { reason: String },
}

impl Terminal {
    fn hand_back(reason: String) -> Self {
        Terminal::HandBack { reason }
    }

    fn cancelled() -> Self {
        Terminal::Cancelled {
            records: 0,
            invs: Vec::new(),
        }
    }

    fn shutdown_failed() -> Self {
        Terminal::ShutdownFailed {
            records: 0,
            invs: Vec::new(),
        }
    }

    fn timeout(secs: u64) -> Self {
        Terminal::Timeout {
            secs,
            records: 0,
            invs: Vec::new(),
        }
    }

    /// An interrupted run's terminal state, carrying what the pipeline wrote
    /// before it stopped at a page boundary.
    fn with_partial(self, written: u64, done: Vec<InvocationRecord>) -> Self {
        match self {
            Terminal::Timeout { secs, .. } => Terminal::Timeout {
                secs,
                records: written,
                invs: done,
            },
            Terminal::Cancelled { .. } => Terminal::Cancelled {
                records: written,
                invs: done,
            },
            Terminal::ShutdownFailed { .. } => Terminal::ShutdownFailed {
                records: written,
                invs: done,
            },
            other => other,
        }
    }

    /// After a cancel trigger: a flush failure surfaces as itself, a
    /// cooperative stop keeps its partial counts under the trigger's status,
    /// and a run that never answered within the grace keeps nothing.
    fn after_interrupt(self, finished: Option<Terminal>) -> Self {
        match finished {
            Some(failed @ Terminal::Failed { .. }) => failed,
            Some(Terminal::Completed { records, invs }) => self.with_partial(records, invs),
            _ => self,
        }
    }

    /// The datasets the run's invocations wrote (#1184).
    fn datasets(&self) -> Vec<DatasetWrite> {
        match self {
            Terminal::Completed { invs, .. }
            | Terminal::Failed { invs, .. }
            | Terminal::Timeout { invs, .. }
            | Terminal::Cancelled { invs, .. }
            | Terminal::ShutdownFailed { invs, .. } => {
                crate::serve::history::dataset_writes_of(invs)
            }
            Terminal::HandBack { .. } => Vec::new(),
        }
    }

    /// (status, metric reason label, records, invocations, error message)
    fn into_parts(
        self,
    ) -> (
        RunStatus,
        &'static str,
        u64,
        Vec<InvocationRecord>,
        Option<String>,
    ) {
        match self {
            Terminal::Completed { records, invs } => {
                (RunStatus::Completed, "ok", records, invs, None)
            }
            Terminal::Failed {
                reason,
                records,
                invs,
            } => (RunStatus::Failed, "error", records, invs, Some(reason)),
            Terminal::Timeout {
                secs,
                records,
                invs,
            } => (
                RunStatus::Failed,
                "timeout",
                records,
                invs,
                Some(format!("run exceeded timeout_secs ({secs}s)")),
            ),
            Terminal::Cancelled { records, invs } => {
                (RunStatus::Cancelled, "cancelled", records, invs, None)
            }
            Terminal::ShutdownFailed { records, invs } => (
                RunStatus::Failed,
                "server_shutdown",
                records,
                invs,
                Some("server shutdown before the run finished".into()),
            ),
            Terminal::HandBack { reason } => (
                RunStatus::Failed,
                "claim_reload_timeout",
                0,
                Vec::new(),
                Some(reason),
            ),
        }
    }
}

/// Audit every invocation a data-flow policy's runtime backstop denied (#702)
/// as `policy.denied` attributed to `runtime`, so the audit log carries both
/// the submit-time refusals and the ones only the real records revealed.
async fn audit_runtime_policy_denials(
    state: &ServerState,
    run_id: &str,
    tenant: Option<&str>,
    result: &crate::error::CliResult<RunSummary>,
) {
    // Each denial with what the typed error says about it (#1051): never
    // parsed back out of the error text.
    let denied: Vec<(String, Option<crate::executor::PolicyDenial>)> = match result {
        Ok(summary) => summary
            .invocations
            .iter()
            .filter(|i| {
                matches!(
                    i.error_kind,
                    Some(crate::executor::InvocationErrorKind::Policy)
                )
            })
            .map(|i| (i.row_id.clone(), i.policy_denial.clone()))
            .collect(),
        Err(crate::error::CliError::Faucet(faucet_core::FaucetError::PolicyViolation {
            rule,
            column,
            facts,
            ..
        })) => {
            let f = facts.as_deref().cloned().unwrap_or_default();
            vec![(
                String::new(),
                Some(crate::executor::PolicyDenial {
                    rule: rule.clone(),
                    column: column.clone(),
                    labels: f.label.into_iter().collect(),
                    sink: f.sink.unwrap_or_default(),
                    sink_kind: f.sink_kind.unwrap_or_default(),
                }),
            )]
        }
        Err(crate::error::CliError::PolicyViolations { .. }) => vec![(String::new(), None)],
        Err(_) => Vec::new(),
    };
    let mut actor = AuthContext::runtime();
    actor.tenant = tenant.map(str::to_string);
    for (row, denial) in denied {
        let result = if row.is_empty() {
            "denied".to_string()
        } else {
            format!("denied:{row}")
        };
        #[cfg(feature = "policy")]
        {
            // A run-time refusal fails the run; a quarantining rule sends
            // rows to the DLQ without one, so it never lands here.
            let mut detail = serde_json::json!({ "phase": "runtime", "outcome": "failed" });
            if let Some(d) = &denial {
                detail["rule"] = serde_json::json!(d.rule);
                detail["column"] = serde_json::json!(d.column);
                if let Some(l) = d.labels.first() {
                    detail["label"] = serde_json::json!(l);
                }
                if !d.sink.is_empty() {
                    detail["sink"] = serde_json::json!(d.sink);
                    detail["sink_kind"] = serde_json::json!(d.sink_kind);
                }
            }
            crate::serve::audit::record_detail(
                state,
                &actor,
                "policy.denied",
                Some(run_id.to_string()),
                None,
                (!row.is_empty()).then(|| format!("row:{row}")),
                detail.to_string(),
                &result,
            )
            .await;
        }
        #[cfg(not(feature = "policy"))]
        {
            let _ = denial;
            crate::serve::audit::write(
                state,
                &actor,
                "policy.denied",
                Some(run_id.to_string()),
                None,
                &result,
            )
            .await;
        }
    }
}

/// A finished run with more invocations than this is warned about once and
/// counted: the whole list is stored in the run record, and everything that
/// reads a run (dataset events, the overview, feed checks, rollback) derives
/// from it, so it cannot be truncated without those readers (#1190,
/// SERVE-CORE-L14). Past it each invocation is compacted (`InvocationRecord::compact`).
pub(crate) const LARGE_INVOCATION_LIST: usize = 50_000;

/// Warn about, and compact, an oversized invocation list.
fn compact_if_large(invs: &mut [InvocationRecord]) {
    note_large_invocation_list(invs.len());
    if invs.len() > LARGE_INVOCATION_LIST {
        invs.iter_mut().for_each(InvocationRecord::compact);
    }
}

fn note_large_invocation_list(n: usize) {
    if n > LARGE_INVOCATION_LIST {
        metrics::record_large_invocation_list();
        static WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        if !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
            tracing::warn!(
                invocations = n,
                "a finished run has more than {LARGE_INVOCATION_LIST} invocations; its record \
                 stores every one and the write can be large enough to strain the history \
                 (execution.max_fan_out_records bounds a fan-out)"
            );
        }
    }
}

/// Classify a finished `run_expanded` result into a `Terminal`.
fn classify_run(result: crate::error::CliResult<RunSummary>) -> Terminal {
    match result {
        Ok(summary) => {
            let records: u64 = summary
                .invocations
                .iter()
                .map(|i| i.records_written as u64)
                .sum();
            let mut invs: Vec<InvocationRecord> = summary
                .invocations
                .iter()
                .map(InvocationRecord::from)
                .collect();
            compact_if_large(&mut invs);
            if summary.had_failures() {
                Terminal::Failed {
                    reason: format!("{} invocation(s) failed", summary.failure_count()),
                    records,
                    invs,
                }
            } else {
                Terminal::Completed { records, invs }
            }
        }
        Err(e) => Terminal::Failed {
            reason: e.to_string(),
            records: 0,
            invs: Vec::new(),
        },
    }
}

/// The submitted document as the caller sent it, merged onto the server's
/// default config but before any reference resolves: what an idempotency key
/// identifies, so a retry still matches after a resolved secret rotates or a
/// discovered dataset list changes.
fn submitted_document(
    req: &SubmitRequest,
    default_base: Option<&serde_json::Value>,
) -> Result<serde_json::Value, ServeError> {
    // A sealed run is identified by its persisted body, which names no secret.
    let text = req
        .sealed_params
        .as_ref()
        .map_or(req.config.as_str(), |sp| sp.body());
    let submitted: serde_json::Value = match req.config_format {
        ConfigFormatWire::Yaml => crate::yaml::from_str(text)
            .map_err(|e| ServeError::BadConfig(format!("invalid YAML: {e}")))?,
        ConfigFormatWire::Json => serde_json::from_str(text)
            .map_err(|e| ServeError::BadConfig(format!("invalid JSON: {e}")))?,
    };
    Ok(match default_base {
        Some(base) => {
            let mut merged = base.clone();
            crate::merge::merge_value(&mut merged, submitted);
            merged
        }
        None => submitted,
    })
}

/// The request fingerprint releases before this one stored: the same request
/// fields over the *resolved* config. Only compared on a conflict.
// TODO(#930): drop after one release, once no claim can still hold it.
#[doc(hidden)]
pub fn legacy_request_fingerprint(
    req: &SubmitRequest,
    cfg: &crate::config::PipelineConfig,
) -> String {
    let merged = serde_json::to_value(cfg).unwrap_or(serde_json::Value::Null);
    idempotency::request_fingerprint(
        &idempotency::fingerprint(&merged, cfg.name.as_deref()),
        req.clock.as_deref(),
        req.timeout_secs,
        req.concurrency,
        &req.labels,
    )
}

/// Parse the optional request `clock` (RFC3339), defaulting to `submitted_at`.
pub(crate) fn resolve_clock(
    flag: Option<&str>,
    default: DateTime<Utc>,
) -> Result<DateTime<FixedOffset>, ServeError> {
    match flag {
        None => Ok(default.fixed_offset()),
        Some(s) => DateTime::parse_from_rfc3339(s)
            .map_err(|_| ServeError::BadConfig(format!("clock '{s}' is not RFC3339"))),
    }
}

/// Spawn the detached run task: acquire a permit, run under the 3-arm select,
/// finalize the terminal status.
#[allow(clippy::too_many_arguments)]
fn spawn_run(
    state: ServerState,
    principal: crate::runtime::Principal,
    loaded: LoadedSubmission,
    req: SubmitRequest,
    run_id: String,
    run_token: CancellationToken,
    submitted_at: DateTime<Utc>,
    own: RunRecord,
) {
    let server_shutdown = state.shutdown_token();
    tokio::spawn(async move {
        // Race the permit acquisition against cancel / shutdown so a run
        // cancelled while STILL QUEUED (before any permit frees) is finalized
        // immediately, instead of only after it eventually acquires a permit
        // (#146 R). `biased` prefers the cancel/shutdown signals over a
        // simultaneously-available permit.
        let _permit = tokio::select! {
            biased;
            _ = run_token.cancelled() => {
                finalize_queued_cancel(&state, own, submitted_at, Terminal::cancelled()).await;
                return;
            }
            _ = server_shutdown.cancelled() => {
                finalize_queued_cancel(&state, own, submitted_at, Terminal::shutdown_failed())
                    .await;
                return;
            }
            permit = state.semaphore().acquire_owned() => permit.expect("semaphore not closed"),
        };
        crate::runtime::under(
            &principal.clone(),
            execute_run(
                state,
                principal,
                loaded,
                run_id,
                run_token,
                submitted_at,
                req.timeout_secs,
                req.clock,
                req.concurrency,
                None,
                own,
            ),
        )
        .await;
        // `_permit` drops here.
    });
}

/// Screen a tenant run's config again under its run-time reference policy:
/// the hosts its connectors dial with their own drivers are resolved now, so a
/// name re-pointed while the run waited (queue, approval) is refused. Not
/// address pinning: a driver resolves the name itself when it connects, so a
/// re-pointing in the seconds between this check and the dial remains.
pub(crate) async fn rescreen_tenant_hosts(
    refs: &crate::serve::references::ServeReferencePolicy,
    principal: &crate::runtime::Principal,
    nodes: &[crate::expand::ExpandedNode],
) -> Result<(), String> {
    if principal.tenant().is_none() {
        return Ok(());
    }
    // The policy the submit used: the server's own configured one, for this
    // tenant, with the hosts the operator wrote into the run's stored body.
    let Some(policy) = principal.reference_policy_under(refs) else {
        return Ok(());
    };
    if !policy.refuses_local_hosts() {
        return Ok(());
    }
    crate::serve::load::refuse_dialled_hosts(nodes, &policy).await
}

/// The queued→running→finalize execution tail, shared by the submit path
/// (`spawn_run`) and the cluster claim path (`resume_claimed_run`). Assumes the
/// caller already holds an execution permit and has registered `run_token`.
/// `from_queue` is `true` when the run consumed a local queue slot (submit path)
/// and `false` for a cluster claim-path run that never reserved one (#228).
#[allow(clippy::too_many_arguments)]
#[allow(clippy::disallowed_methods)] // a runtime timer, not a connector backend call
async fn execute_run(
    state: ServerState,
    principal: crate::runtime::Principal,
    loaded: LoadedSubmission,
    run_id: String,
    run_token: CancellationToken,
    submitted_at: DateTime<Utc>,
    timeout_secs: Option<u64>,
    clock_flag: Option<String>,
    concurrency: Option<usize>,
    claimed: Option<InFlightGuard>,
    mut own: RunRecord,
) {
    let server_shutdown = state.shutdown_token();
    let claim_path = claimed.is_some();
    let untrusted_targets = own.caller_config || !own.caller_params.is_empty();
    let auth_result = loaded.auth_catalog();
    let LoadedSubmission {
        cfg, nodes, tenant, ..
    } = loaded;
    #[cfg(feature = "catalog")]
    let catalog_tenant = tenant.as_ref().map(|t| t.values.id.clone());

    // Queued → running. From here the guard guarantees `mark_finished` (and a
    // gauge refresh) on EVERY exit, including early returns and panics.
    // A submit-path run consumed a local queue slot (Queued→Running); a cluster
    // claim-path run never did (#228) — only bump in_flight for it.
    let _guard = match claimed {
        Some(g) => g,
        None => {
            state.registry().mark_running();
            InFlightGuard {
                state: state.clone(),
                run_id: run_id.clone(),
                claim: None,
            }
        }
    };
    let started = Utc::now();
    own.status = RunStatus::Running;
    own.started_at = Some(started);
    if claim_path {
        // A claimed run starts only while this instance still owns it: a peer
        // that reclaimed it (this instance's lease lapsed while it loaded)
        // runs it instead.
        if run_token.is_cancelled() {
            stop_claimed(&state, &own, Terminal::cancelled()).await;
            return;
        }
        // The start is fenced by the claim and must be recorded before
        // anything reaches a sink (#1168, R26): a run that cannot prove it
        // still owns its row is handed back, never executed.
        let history = state.history();
        match start_claimed(&state, &run_token, "run", || history.start_owned(&own)).await {
            StartOutcome::Started => {}
            StartOutcome::Lost => return,
            StartOutcome::Refused => {
                hand_back(
                    &state,
                    PendingFinalize::ReleaseRun {
                        rec: Box::new(own.clone()),
                    },
                )
                .await;
                state.log_hub().finish(&run_id);
                schedule_log_drop(state.clone(), run_id.clone());
                return;
            }
        }
    } else if let Err(e) = state.history().upsert(&own).await {
        tracing::warn!(%run_id, error = %e, "could not record the run as running");
    }
    metrics::set_run_gauges(&state);

    // Build execution options (auth/clock failures finalize as Failed).
    let auth = match auth_result {
        Ok(a) => a,
        Err(e) => {
            finalize(
                &state,
                Some(own.clone()),
                &run_id,
                started,
                Terminal::Failed {
                    reason: format!("auth catalog: {e}"),
                    records: 0,
                    invs: Vec::new(),
                },
            )
            .await;
            return;
        }
    };
    let clock = match resolve_clock(clock_flag.as_deref(), submitted_at) {
        Ok(c) => c,
        Err(e) => {
            finalize(
                &state,
                Some(own.clone()),
                &run_id,
                started,
                Terminal::Failed {
                    reason: e.api_error().error.message,
                    records: 0,
                    invs: Vec::new(),
                },
            )
            .await;
            return;
        }
    };
    // A run admitted on this server is executed as admitted, so a host a
    // tenant's connector dials with its own driver was last resolved when the
    // run was submitted. Resolve it again right before the run starts, as a
    // cluster claim does by reloading the config (#1194 round 2, R2S4).
    if !claim_path
        && let Err(reason) = rescreen_tenant_hosts(&state.references(), &principal, &nodes).await
    {
        finalize(
            &state,
            Some(own.clone()),
            &run_id,
            started,
            Terminal::Failed {
                reason,
                records: 0,
                invs: Vec::new(),
            },
        )
        .await;
        return;
    }

    // Cooperative-cancel token the pipeline observes so it flushes buffered
    // output (e.g. a Parquet footer, an S3 multipart upload) at its next
    // page boundary on cancel / timeout / shutdown — instead of having its
    // future hard-dropped, which flushes nothing (#146 H16).
    let coop = CancellationToken::new();
    // Notifier from the submitted config's `notifications:` block. A malformed
    // block disables notifications for this run (logged) rather than failing an
    // already-accepted run.
    #[cfg(feature = "notify")]
    let notifier = crate::notify::Notifier::from_specs(&cfg.notifications).unwrap_or_else(|e| {
        tracing::error!(%run_id, "notifications config invalid, disabling: {e}");
        None
    });
    #[cfg(feature = "notify")]
    if let Some(n) = &notifier {
        state.log_export().register_notifier(&run_id, n.clone());
    }
    // A feed delivery's store is opened on the executing server (#1034).
    let feed = match feed_run(&state, own.feed.as_ref()).await {
        Ok(f) => f,
        Err(reason) => {
            finalize(
                &state,
                Some(own.clone()),
                &run_id,
                started,
                Terminal::Failed {
                    reason,
                    records: 0,
                    invs: Vec::new(),
                },
            )
            .await;
            return;
        }
    };
    // The governed options (budget, state namespace, resilience, lineage,
    // pricing, catalog); a malformed block finalizes the run as Failed,
    // mirroring the auth/clock failure handling above. Every serve run is
    // recorded in the Data Movement Catalog (#279) under its run id.
    let opts = match crate::runtime::server::governed_options(
        &state,
        &cfg,
        tenant.as_deref(),
        crate::runtime::server::GovernedRun {
            run_id: run_id.clone(),
            auth,
            clock,
            cancel: coop.clone(),
            concurrency,
            shard: None,
            run_started: None,
            #[cfg(feature = "notify")]
            notifier,
            catalog: true,
            feed,
        },
    ) {
        Ok(o) => o,
        Err(reason) => {
            finalize(
                &state,
                Some(own.clone()),
                &run_id,
                started,
                Terminal::Failed {
                    reason,
                    records: 0,
                    invs: Vec::new(),
                },
            )
            .await;
            return;
        }
    };

    // Register this instance's log writer before the run can log, so a peer
    // exporting a newer line of the same run cannot skip an older one (R299).
    state.log_hub().open_run(&run_id).await;
    let span = tracing::info_span!(parent: None, "faucet.serve.run", serve_run_id = %run_id);
    let audit_state = state.clone();
    let audit_run_id = run_id.clone();
    // The resolved+expanded config snapshot (#374) a successful run leaves in
    // the catalog — what `plan --diff` diffs against and what impact analysis
    // (#707) reads a downstream row's contract from. Same never-fails-the-run
    // contract as the CLI runtimes.
    #[cfg(feature = "catalog")]
    let snapshot_inputs = (
        crate::catalog::CatalogHandle {
            store: state.history(),
            run_id: Some(run_id.clone()),
            sample_records: crate::catalog::DEFAULT_SAMPLE_RECORDS,
            annotations: Vec::new(),
            tenant: catalog_tenant.clone(),
        },
        cfg.name.clone().unwrap_or_else(|| "serve".to_string()),
        crate::catalog::snapshot::on_error_str(&cfg.execution).to_string(),
        nodes.clone(),
    );
    // A topology config runs as its node graph (#789 CLI-17), with the same
    // cancel token, clock, budget and run id a matrix run gets.
    let topology = crate::topology::is_topology(&cfg).then(|| {
        (
            cfg.clone(),
            opts.auth.clone(),
            crate::topology::TopologyRunOptions {
                cancel: opts.cancel.clone(),
                dry_run: false,
                limit: None,
                clock: Some(opts.clock),
                budget: opts.budget.clone(),
                run_id: opts.run_id.clone(),
                force_lease: opts.force_lease,
            },
        )
    });
    let work = async move {
        // Emitted inside the run span so it is captured by the SSE log layer
        // (and gives every `/logs` reader at least one line to anchor on).
        tracing::info!("pipeline run starting");
        let result = match &topology {
            Some((cfg, auth, run)) => crate::topology::run_topology(cfg, auth, run.clone()).await,
            None => {
                crate::executor::with_untrusted_targets(
                    untrusted_targets,
                    crate::runtime::run(&principal, nodes, opts),
                )
                .await
            }
        };
        audit_runtime_policy_denials(&audit_state, &audit_run_id, principal.tenant(), &result)
            .await;
        #[cfg(feature = "catalog")]
        {
            let (handle, pipeline, on_error, nodes) = &snapshot_inputs;
            let succeeded = matches!(&result, Ok(s) if !s.had_failures());
            crate::catalog::snapshot::record_if_ok(
                Some(handle),
                pipeline,
                on_error,
                nodes,
                succeeded,
                chrono::Utc::now(),
            )
            .await;
        }
        classify_run(result)
    }
    .instrument(span);
    tokio::pin!(work);

    // The run timeout is modelled as a cancel trigger (not a hard
    // `tokio::time::timeout` drop) so a timed-out run still flushes.
    let timeout_fut = async {
        match timeout_secs {
            Some(s) => tokio::time::sleep(Duration::from_secs(s)).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(timeout_fut);

    enum Trigger {
        Done(Terminal),
        Cancel,
        Shutdown,
        Timeout(u64),
    }

    // Phase 1: run to natural completion, or until a cancel trigger fires.
    // `biased` prefers a just-completed run over a simultaneous trigger.
    let trigger = tokio::select! {
        biased;
        t = &mut work => Trigger::Done(t),
        _ = run_token.cancelled() => Trigger::Cancel,
        _ = server_shutdown.cancelled() => Trigger::Shutdown,
        _ = &mut timeout_fut => Trigger::Timeout(timeout_secs.unwrap_or(0)),
    };

    let shutting_down = matches!(trigger, Trigger::Shutdown);
    let fenced = matches!(trigger, Trigger::Cancel) && state.cluster().is_fenced();
    let terminal = match trigger {
        Trigger::Done(t) => t,
        triggered => {
            // Phase 2: a trigger fired. Cancel cooperatively and give the
            // pipeline a bounded grace to flush at its next page boundary,
            // then hard-drop it (drops the JoinSet, aborting any pipeline
            // genuinely stuck mid-write) so a hung run can't wedge shutdown.
            coop.cancel();
            let trigger_terminal = match triggered {
                Trigger::Cancel => Terminal::cancelled(),
                Trigger::Shutdown => Terminal::shutdown_failed(),
                Trigger::Timeout(secs) => Terminal::timeout(secs),
                Trigger::Done(_) => unreachable!("matched in the outer arm"),
            };
            // A cooperative cancel makes `run_stream` flush and return Ok(partial),
            // so the trigger label (Cancelled/Timeout/ShutdownFailed) is the
            // correct status for that path. But if the flush itself FAILS within
            // the grace window, surface that real failure — never mask it behind
            // the trigger label, which would hide a data error / partial write.
            let grace = state.cluster().flush_grace(RUN_FLUSH_GRACE);
            trigger_terminal.after_interrupt(tokio::time::timeout(grace, &mut work).await.ok())
        }
    };

    // A clustered instance shutting down hands an unfinished run back to the
    // cluster rather than failing it (#789 SERVE-25): a peer claims it and
    // resumes from its bookmark (at-least-once, as any failover is).
    if shutting_down
        && state.cluster().enabled()
        && matches!(terminal, Terminal::ShutdownFailed { .. })
        && release_for_peer(&state, &own).await
    {
        // A history that is down now keeps the release queued until it
        // answers, instead of failing the run (#1168, R27).
        state.log_hub().finish(&run_id);
        schedule_log_drop(state.clone(), run_id.clone());
        return;
    }
    // A run cancelled by this instance's own fence was not cancelled by anyone:
    // it goes back to the cluster, once the backend answers again.
    if fenced && matches!(terminal, Terminal::Cancelled { .. }) {
        hand_back(
            &state,
            PendingFinalize::ReleaseRun {
                rec: Box::new(own.clone()),
            },
        )
        .await;
        state.log_hub().finish(&run_id);
        schedule_log_drop(state.clone(), run_id.clone());
        return;
    }
    finalize(&state, Some(own), &run_id, started, terminal).await;
    // Signal `/logs` readers the run is done, then drop the buffer after a
    // drain window so a late fetcher can still replay it (spec §12).
    state.log_hub().finish(&run_id);
    schedule_log_drop(state.clone(), run_id.clone());
    // `_guard` drops here → mark_finished + gauge refresh.
}

/// Requeue a run this instance holds as `pending` for a peer, from its own
/// claimed record (never a read, #1168 R27). `true` = handled: released, or
/// queued because the history refused it for now (the lease keeps renewing
/// until it lands, so no peer re-runs it meanwhile). `false` = the store
/// answered that the run is not this instance's to release; the caller then
/// writes its fenced terminal result, which is a no-op if it is not ours.
pub(crate) async fn release_for_peer(state: &ServerState, own: &RunRecord) -> bool {
    match state.history().release_owned(own).await {
        Ok(true) => {
            tracing::info!(run_id = %own.run_id, "run handed back to the cluster as pending");
            state.cluster().kick();
            true
        }
        Ok(false) => false,
        Err(e) => {
            tracing::warn!(
                run_id = %own.run_id,
                error = %e,
                "could not hand the run back yet; retrying from the lease loop"
            );
            state.queue_finalize(PendingFinalize::ReleaseRun {
                rec: Box::new(own.clone()),
            });
            true
        }
    }
}

/// After this many refusals that are not transient, a held terminal record
/// falls back to a status-only update, then is dropped (#1050).
pub(crate) const FINALIZE_ATTEMPTS: u32 = 5;

/// Write a run's terminal state, built from the run's own record (`own`,
/// the redacted copy written when it was admitted or claimed) so a held
/// record is never a skeleton (#1050). The write is owner-fenced on every
/// server; one the backend does not take is held and retried from the lease
/// loop, and the completion side effects follow only a landed write.
async fn finalize(
    state: &ServerState,
    own: Option<RunRecord>,
    run_id: &str,
    started: DateTime<Utc>,
    term: Terminal,
) {
    let finished = Utc::now();
    let elapsed = (finished - started).to_std().ok().map(|d| d.as_secs_f64());
    let (status, reason, records, invs, error) = term.into_parts();
    let error = error.map(|e| crate::secrets::registry::redact_message(&e));
    let own = match own {
        Some(rec) => Some(rec),
        None => {
            tracing::error!(
                run_id,
                "finalize: the run task holds no copy of its record; reading it from the history"
            );
            state
                .history()
                .get_authoritative(run_id)
                .await
                .ok()
                .flatten()
        }
    };
    // The datasets the run wrote come from its own invocations, never from a
    // re-read record: they ride with every form of the terminal write (#1184).
    let datasets = crate::serve::history::dataset_writes_of(&invs);
    let without = crate::serve::history::invocations_without_dataset(&invs);
    if without > 0 {
        metrics::record_dataset_events_skipped("no_uri", without as u64);
    }
    let pending = match own {
        Some(mut rec) => {
            rec.status = status;
            rec.started_at.get_or_insert(started);
            rec.finished_at = Some(finished);
            rec.elapsed_secs = elapsed;
            rec.records_written = records;
            rec.invocations = invs;
            rec.error = error;
            PendingFinalize::Run {
                rec: Box::new(rec),
                reason,
                failures: 0,
            }
        }
        None => PendingFinalize::Status {
            run_id: run_id.to_string(),
            status,
            finished_at: finished,
            error,
            reason,
            refusals: 0,
            retry_at: None,
            claim: None,
            datasets,
        },
    };
    if let Err(e) = write_pending(state, &pending).await {
        // The row still says `running` and this instance keeps renewing its
        // lease, so nothing re-runs it; the lease loop retries the write.
        tracing::error!(
            run_id,
            error = %e,
            "finalize: the terminal write failed; holding it and retrying from the lease loop"
        );
        state.queue_finalize(pending.failed_once(&e));
    }
}

/// A terminal write waiting for the backend to take it.
pub(crate) enum PendingFinalize {
    /// A whole run's owner-fenced terminal record.
    Run {
        rec: Box<RunRecord>,
        reason: &'static str,
        /// Refusals so far that were not transient.
        failures: u32,
    },
    /// A run's terminal status alone, when no copy of its record is at hand
    /// (or the full record kept being refused): the stored body keeps its
    /// name, labels and tenant.
    Status {
        run_id: String,
        status: RunStatus,
        finished_at: DateTime<Utc>,
        error: Option<String>,
        reason: &'static str,
        /// Refusals so far that were not transient (clustered only).
        refusals: u32,
        /// No retry before this instant (clustered backoff).
        retry_at: Option<std::time::Instant>,
        /// The claim the run ran under (`None`: a single-server run).
        claim: Option<ClaimToken>,
        /// What the run wrote: its dataset events survive a record held
        /// without its invocations (#1184).
        datasets: Vec<DatasetWrite>,
    },
    /// One shard's owner- and claim-fenced terminal state.
    Shard {
        run_id: String,
        shard_id: String,
        outcome: ShardOutcome,
        /// What the shard wrote (#1184).
        datasets: Vec<DatasetWrite>,
        claim: ClaimToken,
    },
    /// A run this instance holds and will not run (its fence, a clustered
    /// shutdown, a start that could not be recorded), to hand back as
    /// `pending`. Carries the claimed record, so no read can miss it (#1168).
    ReleaseRun { rec: Box<RunRecord> },
    /// A shard this instance holds and will not run, to hand back as `pending`.
    ReleaseShard {
        run_id: String,
        shard_id: String,
        claim: ClaimToken,
    },
}

impl PendingFinalize {
    pub(crate) fn run_id(&self) -> &str {
        match self {
            PendingFinalize::Run { rec, .. } => &rec.run_id,
            PendingFinalize::Status { run_id, .. }
            | PendingFinalize::Shard { run_id, .. }
            | PendingFinalize::ReleaseShard { run_id, .. } => run_id,
            PendingFinalize::ReleaseRun { rec } => &rec.run_id,
        }
    }

    /// The claim this write still holds: a run or shard whose result waits for
    /// the backend is live, never an orphan (#1168, R24).
    pub(crate) fn lease_key(&self) -> Option<crate::serve::history::LeaseKey> {
        use crate::serve::history::LeaseKey;
        match self {
            PendingFinalize::Run { rec, .. } => rec.claim.clone().map(|claim| LeaseKey {
                key: rec.run_id.clone(),
                claim: Some(claim),
            }),
            PendingFinalize::ReleaseRun { rec } => rec.claim.clone().map(|claim| LeaseKey {
                key: rec.run_id.clone(),
                claim: Some(claim),
            }),
            PendingFinalize::Status { run_id, claim, .. } => claim.clone().map(|claim| LeaseKey {
                key: run_id.clone(),
                claim: Some(claim),
            }),
            PendingFinalize::Shard {
                run_id,
                shard_id,
                claim,
                ..
            }
            | PendingFinalize::ReleaseShard {
                run_id,
                shard_id,
                claim,
            } => Some(LeaseKey {
                key: crate::serve::registry::shard_key(run_id, shard_id),
                claim: Some(claim.clone()),
            }),
        }
    }

    /// Count a refusal that is not transient against a held run record.
    fn failed_once(self, e: &crate::serve::history::HistoryError) -> Self {
        match self {
            PendingFinalize::Run {
                rec,
                reason,
                failures,
            } if !e.is_transient() => PendingFinalize::Run {
                rec,
                reason,
                failures: failures + 1,
            },
            other => other,
        }
    }
}

/// Hand a fenced run or shard back to the cluster; while the backend is still
/// unreachable the release is queued and retried from the lease loop, which
/// keeps renewing the row's lease until it lands so no peer runs it meanwhile.
async fn hand_back(state: &ServerState, pending: PendingFinalize) {
    if let Err(e) = write_pending(state, &pending).await {
        tracing::warn!(
            run_id = %pending.run_id(),
            error = %e,
            "fence: could not hand the run back yet; retrying from the lease loop"
        );
        state.queue_finalize(pending);
    }
}

/// Write one pending terminal state and, when this instance won it, run its
/// completion side effects. `Err` means the backend did not take the write
/// and it must be retried.
async fn write_pending(
    state: &ServerState,
    pending: &PendingFinalize,
) -> Result<(), crate::serve::history::HistoryError> {
    match pending {
        PendingFinalize::Run { rec, reason, .. } => finalize_owned(state, rec, reason).await,
        PendingFinalize::Status {
            run_id,
            status,
            finished_at,
            error,
            reason,
            claim,
            datasets,
            ..
        } => {
            let fence = Fence::of(claim.as_ref());
            match state
                .history()
                .finalize_status_owned(
                    run_id,
                    *status,
                    *finished_at,
                    error.clone(),
                    fence,
                    datasets,
                )
                .await?
            {
                Some(rec) => completed(state, &rec, reason).await,
                None => tracing::warn!(
                    run_id,
                    "finalize: the run is no longer this instance's, or no longer stored; \
                     discarding its terminal status"
                ),
            }
            Ok(())
        }
        PendingFinalize::Shard {
            run_id,
            shard_id,
            outcome,
            datasets,
            claim,
        } => {
            if !state
                .history()
                .finalize_shard_with(run_id, shard_id, *outcome, Fence::Claimed(claim), datasets)
                .await?
            {
                metrics::record_stale_attempt("finalize");
                tracing::warn!(
                    run_id,
                    shard_id,
                    "shard was reclaimed by another instance; discarding result"
                );
            }
            maybe_finalize_parent(state, run_id).await;
            Ok(())
        }
        PendingFinalize::ReleaseRun { rec } => {
            // From the claimed record, never a read (#1168, R27): a degraded
            // history answers a read with "no such run", which would settle
            // the release. Only the primary's `false` means it is not ours.
            let run_id = &rec.run_id;
            if state.history().release_owned(rec).await? {
                tracing::info!(%run_id, "run handed back to the cluster as pending");
                state.cluster().kick();
            } else {
                metrics::record_stale_attempt("release");
                tracing::warn!(%run_id, "run is no longer this instance's; not handed back");
            }
            Ok(())
        }
        PendingFinalize::ReleaseShard {
            run_id,
            shard_id,
            claim,
        } => {
            if state
                .history()
                .release_shard(run_id, shard_id, Fence::Claimed(claim))
                .await?
            {
                tracing::info!(%run_id, %shard_id, "shard handed back to the cluster as pending");
                state.cluster().kick();
            } else {
                metrics::record_stale_attempt("release");
                tracing::warn!(%run_id, %shard_id, "shard is no longer this instance's; not handed back");
            }
            Ok(())
        }
    }
}

/// The completion side effects of a terminal write this instance landed.
async fn completed(state: &ServerState, rec: &RunRecord, reason: &'static str) {
    crate::serve::sealed::forget(state, &rec.run_id).await;
    metrics::record_run_finished(rec.status, reason);
    record_tenant_run(rec);
    if !state.history().durable_completion_callbacks() {
        crate::serve::callback::fire_detached(rec).await;
    }
}

/// The owner-fenced terminal write of a run and, when this instance won it,
/// the completion side effects. `Err` means the backend did not take the
/// write and it must be retried.
async fn finalize_owned(
    state: &ServerState,
    rec: &RunRecord,
    reason: &'static str,
) -> Result<(), crate::serve::history::HistoryError> {
    // Owner-fenced: if another instance reclaimed this run (lease expired),
    // our write is a no-op and we discard our result — the reclaimer is now
    // authoritative (#197).
    if state.history().finalize_owned(rec).await? {
        completed(state, rec, reason).await;
    } else {
        metrics::record_stale_attempt("finalize");
        tracing::warn!(
            run_id = %rec.run_id,
            "finalize: run was reclaimed by another instance (or claimed again); discarding result"
        );
    }
    Ok(())
}

/// The longest wait between retries of a status the backend keeps refusing.
const STATUS_RETRY_MAX: Duration = Duration::from_secs(600);

/// The wait before the next retry after `refusals` non-transient refusals.
fn status_retry_delay(refusals: u32) -> Duration {
    Duration::from_secs(10)
        .saturating_mul(1u32 << refusals.min(10))
        .min(STATUS_RETRY_MAX)
}

/// Retry every terminal write (a run's or a shard's) that failed earlier; one
/// that fails again stays queued. Returns how many were written.
pub(crate) async fn retry_pending_finalize(state: &ServerState) -> usize {
    retry_pending_finalize_with(state, false).await
}

/// [`retry_pending_finalize`], optionally ignoring a status's retry backoff
/// (the shutdown drain, #1168 R29). The whole pass holds
/// [`ServerState::finalize_pass`]: a write taken out of the queue is in
/// neither the queue nor the registry, and the held-claim reconciler must not
/// look at the claims while that is so (R24).
pub(crate) async fn retry_pending_finalize_with(state: &ServerState, force: bool) -> usize {
    let _pass = state.finalize_pass().lock().await;
    let mut written = 0;
    for pending in state.take_pending_finalize() {
        if !force
            && let PendingFinalize::Status {
                retry_at: Some(at), ..
            } = &pending
            && *at > std::time::Instant::now()
        {
            state.queue_finalize(pending);
            continue;
        }
        // A record the backend keeps refusing for good: its status alone,
        // then nothing (#1050).
        let pending = match pending {
            PendingFinalize::Run {
                rec,
                reason,
                failures,
            } if failures >= FINALIZE_ATTEMPTS => {
                tracing::error!(
                    run_id = %rec.run_id,
                    failures,
                    "finalize: the backend keeps refusing the terminal record; writing its status alone"
                );
                PendingFinalize::Status {
                    run_id: rec.run_id.clone(),
                    status: rec.status,
                    finished_at: rec.finished_at.unwrap_or_else(Utc::now),
                    error: rec.error.clone(),
                    reason,
                    refusals: 0,
                    retry_at: None,
                    claim: rec.claim.clone(),
                    datasets: crate::serve::history::dataset_writes_of(&rec.invocations),
                }
            }
            other => other,
        };
        match write_pending(state, &pending).await {
            Ok(()) => written += 1,
            Err(e) if matches!(pending, PendingFinalize::Status { .. }) && !e.is_transient() => {
                if state.cluster().enabled() {
                    metrics::record_pending_finalize_refused();
                    // Clustered, a run whose lease lapses is requeued and run
                    // again by a peer: keep the lease and keep retrying.
                    let PendingFinalize::Status {
                        run_id,
                        status,
                        finished_at,
                        error,
                        reason,
                        refusals,
                        claim,
                        datasets,
                        ..
                    } = pending
                    else {
                        unreachable!("matched a status above")
                    };
                    let delay = status_retry_delay(refusals);
                    tracing::error!(
                        run_id,
                        error = %e,
                        refusals = refusals + 1,
                        retry_in_secs = delay.as_secs(),
                        "finalize: the backend refused the terminal status; keeping the run's \
                         lease and retrying"
                    );
                    state.queue_finalize(PendingFinalize::Status {
                        run_id,
                        status,
                        finished_at,
                        error,
                        reason,
                        refusals: refusals + 1,
                        retry_at: Some(std::time::Instant::now() + delay),
                        claim,
                        datasets,
                    });
                } else {
                    tracing::error!(
                        run_id = %pending.run_id(),
                        error = %e,
                        "finalize: the backend refused the terminal status too; dropping it (orphan \
                         recovery fails the run once its lease is no longer renewed)"
                    );
                    metrics::record_pending_finalize_dropped();
                    state.forget_run_lease(pending.run_id());
                }
            }
            Err(e) => {
                tracing::warn!(
                    run_id = %pending.run_id(),
                    error = %e,
                    "finalize: terminal write still failing; will retry"
                );
                state.queue_finalize(pending.failed_once(&e));
            }
        }
    }
    written
}

/// The longest the shutdown waits for held terminal writes to land (#1168, R29).
const FINALIZE_DRAIN_MAX: Duration = Duration::from_secs(15);

/// `min(shutdown grace, 15 s)`: how long the shutdown drain of held terminal
/// writes may take.
pub(crate) fn finalize_drain(shutdown_grace: Duration) -> Duration {
    shutdown_grace.min(FINALIZE_DRAIN_MAX)
}

/// Write the terminal results still queued before the server stops (#1168,
/// R29): a result this instance knows but could not write (the history was
/// down) is not dropped by a graceful shutdown. Runs while the lease loop
/// still renews, so no peer requeues the run meanwhile. Entries still queued
/// at `bound` are logged and **left in the queue** (they stay live for the
/// held-claim reconciler and are never released, which would re-run a run
/// whose rows already landed); their leases lapse and failover applies, the
/// documented at-least-once contract of a crash. Returns how many it
/// abandoned.
#[allow(clippy::disallowed_methods)] // a shutdown poll timer, not a connector call
pub(crate) async fn drain_pending_finalize(state: &ServerState, bound: Duration) -> usize {
    if state.pending_finalize_len() == 0 {
        return 0;
    }
    let deadline = tokio::time::Instant::now() + bound;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        // Each history call is bounded by what is left of the drain, so a
        // stalled backend ends the pass instead of holding the shutdown; a
        // call that times out leaves its write queued.
        crate::serve::history::fallback::with_call_bound(
            remaining.max(Duration::from_millis(100)),
            retry_pending_finalize_with(state, true),
        )
        .await;
        let left = state.pending_finalize_len();
        if left == 0 {
            metrics::record_finalize_drain("drained", 1);
            return 0;
        }
        if tokio::time::Instant::now() >= deadline {
            let ids = state.pending_finalize_ids();
            tracing::error!(
                abandoned = left,
                run_ids = ?ids,
                "shutdown: terminal writes the history never took; their runs keep their rows \
                 and are re-run by a peer once the leases lapse (at-least-once)"
            );
            metrics::record_finalize_drain("abandoned", left as u64);
            metrics::record_pending_finalize_abandoned(left as u64);
            return left;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Finalize every `sharded` parent whose shards are all terminal but which no
/// shard task finalized inline (F11), firing the completion side effects for
/// each one this call won. Returns how many it finalized.
pub(crate) async fn sweep_sharded_parents(
    state: &ServerState,
) -> Result<usize, crate::serve::history::HistoryError> {
    let done = state
        .history()
        .finalize_completed_sharded_parents_records()
        .await;
    // Parents this binary cannot read are surfaced, never silently skipped
    // for good (#1168, R30).
    let blocked = state.history().sweep_blocked();
    metrics::set_sweep_blocked(blocked.len());
    let done = done?;
    for rec in &done {
        finalized_elsewhere(state, rec).await;
    }
    Ok(done.len())
}

/// The completion side effects of a run finalized outside `finalize` (a
/// sharded parent, by the last shard or by the cluster sweep): tenant
/// accounting and the completion callback. Called only by the writer that
/// won the status-fenced finalize, so each fires once.
pub(crate) async fn finalized_elsewhere(state: &ServerState, rec: &RunRecord) {
    record_tenant_run(rec);
    if !state.history().durable_completion_callbacks() {
        crate::serve::callback::fire_detached(rec).await;
    }
}

/// Count a finished tenant run (#709).
fn record_tenant_run(rec: &RunRecord) {
    #[cfg(feature = "tenants")]
    if let Some(t) = &rec.tenant {
        crate::serve::tenants::metrics::record_run(t, rec.status.as_str());
    }
    #[cfg(not(feature = "tenants"))]
    let _ = rec;
}

/// Finalize a run that was cancelled / hit shutdown while still QUEUED (before
/// it acquired an execution permit, so it never became in-flight and has no
/// `InFlightGuard`). Releases the queue slot, writes the terminal record, closes
/// the log buffer, and refreshes the gauges — the queued-path analogue of the
/// normal `finalize` + `InFlightGuard`-drop cleanup.
async fn finalize_queued_cancel(
    state: &ServerState,
    own: RunRecord,
    submitted_at: DateTime<Utc>,
    term: Terminal,
) {
    let run_id = own.run_id.clone();
    state.registry().mark_queued_cancelled(&run_id);
    finalize(state, Some(own), &run_id, submitted_at, term).await;
    state.log_hub().finish(&run_id);
    schedule_log_drop(state.clone(), run_id);
    metrics::set_run_gauges(state);
}

/// Spawn a detached timer that drops a finished run's log buffer after the drain
/// window, freeing its ring once late `/logs` fetchers have had a chance to read.
#[allow(clippy::disallowed_methods)] // a runtime timer, not a connector backend call
fn schedule_log_drop(state: ServerState, run_id: String) {
    tokio::spawn(async move {
        tokio::time::sleep(crate::serve::logs::LOG_DRAIN).await;
        state.log_hub().drop_run(&run_id);
    });
}

/// Withdraw a clustered run recorded for a tenant that must not have it
/// (#789 SERVE-43): a run still pending is removed with its tenant link, so
/// nothing names a tenant a concurrent delete is removing; one a peer
/// already claimed is asked to cancel.
#[cfg(feature = "tenants")]
async fn back_out_pending(state: &ServerState, run_id: &str) {
    let history = state.history();
    match history.withdraw_pending(run_id).await {
        Ok(true) => {
            if let Err(e) = history.delete(run_id).await {
                tracing::warn!(run_id, error = %e, "could not remove a backed-out run record");
            }
        }
        Ok(false) => {
            if let Err(e) = history.request_cancel(run_id).await {
                tracing::warn!(run_id, error = %e, "could not cancel a backed-out run a peer claimed");
            }
        }
        Err(e) => tracing::warn!(run_id, error = %e, "could not back out a clustered run"),
    }
}

/// The cluster re-count's verdict once the run is recorded: the refusal
/// when the tenant is gone, suspended or over its limit. A failed re-count
/// admits the run (logged) — the record already exists and a peer may have
/// claimed it, so an error here must not report a failure for a run that
/// will still execute.
#[cfg(feature = "tenants")]
fn recount_refusal(
    tenant: &str,
    recount: Result<Option<ServeError>, ServeError>,
) -> Option<ServeError> {
    match recount {
        Ok(refusal) => refusal,
        Err(e) => {
            tracing::warn!(
                tenant,
                error = %e,
                "could not re-count the tenant's runs after recording a clustered run; admitting it"
            );
            None
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;

    /// PR #1194 round 2 (R2S4): a tenant run's hosts are screened again right
    /// before it starts, so a private host that appeared while it queued is
    /// refused; an operator's run, and a tenant run whose host is public, are
    /// not.
    #[cfg(all(feature = "source-rest", feature = "sink-stdout"))]
    #[tokio::test]
    async fn a_tenant_run_is_screened_again_before_it_starts() {
        // The run-start screen refuses a name it cannot resolve (R4-3), so the
        // test names a public answer instead of reaching the real resolver.
        let _lookup = crate::serve::load::set_test_lookup(std::rc::Rc::new(|_h: &str| {
            Ok(vec!["93.184.216.34:0".parse().unwrap()])
        }));
        let cfg = |base: &str| {
            crate::config::PipelineConfig::from_value(serde_json::json!({
                "version": 1,
                "pipeline": {
                    "source": {"type": "rest", "config": {"base_url": base}},
                    "sink": {"type": "stdout", "config": {}}
                }
            }))
            .unwrap()
        };
        let mut actor = crate::serve::rbac::AuthContext::system("t");
        actor.tenant = Some("acme".into());
        let tenant = crate::runtime::Principal::new(actor, crate::runtime::Origin::Trusted);
        let refs = crate::serve::references::ServeReferencePolicy::default();
        let nodes = |c: &str| crate::expand::expand(&cfg(c)).unwrap();
        let err = rescreen_tenant_hosts(&refs, &tenant, &nodes("http://10.1.2.3/api"))
            .await
            .unwrap_err();
        assert!(err.contains("tenant network policy"), "{err}");
        assert!(err.contains("`10.1.2.3`"), "the host is named: {err}");
        rescreen_tenant_hosts(&refs, &tenant, &nodes("https://api.example.com/v1"))
            .await
            .unwrap();
        // Not a tenant's run: nothing to screen again.
        rescreen_tenant_hosts(
            &refs,
            &crate::runtime::Principal::local(),
            &nodes("http://10.1.2.3/api"),
        )
        .await
        .unwrap();
    }

    /// PR #1194 round 3 (R3-2): a NAME that resolved to a public address when
    /// the run was admitted and points at a private one when it starts is
    /// refused by the second screen (nothing is remembered between the two).
    #[cfg(all(feature = "source-rest", feature = "sink-stdout"))]
    #[tokio::test]
    async fn a_name_that_re_points_while_a_tenant_run_waits_is_refused_at_start() {
        let cfg = crate::config::PipelineConfig::from_value(serde_json::json!({
            "version": 1,
            "pipeline": {
                "source": {"type": "rest", "config": {"base_url": "https://api.tenant.test/v1"}},
                "sink": {"type": "stdout", "config": {}}
            }
        }))
        .unwrap();
        let mut actor = crate::serve::rbac::AuthContext::system("t");
        actor.tenant = Some("acme".into());
        let tenant = crate::runtime::Principal::new(actor, crate::runtime::Origin::Trusted);
        let answer = std::rc::Rc::new(std::cell::RefCell::new("93.184.216.34:0"));
        let current = answer.clone();
        let _lookup = crate::serve::load::set_test_lookup(std::rc::Rc::new(move |_host: &str| {
            Ok(vec![current.borrow().parse().unwrap()])
        }));
        let refs = crate::serve::references::ServeReferencePolicy::default();
        let nodes = crate::expand::expand(&cfg).unwrap();
        // Admission: the name is public.
        rescreen_tenant_hosts(&refs, &tenant, &nodes).await.unwrap();
        // While the run waited, the name was re-pointed at a private address.
        *answer.borrow_mut() = "10.1.2.3:0";
        let err = rescreen_tenant_hosts(&refs, &tenant, &nodes)
            .await
            .unwrap_err();
        assert!(err.contains("tenant network policy"), "{err}");
        assert!(err.contains("api.tenant.test"), "the host is named: {err}");
    }

    /// The run-start screen judges hosts only, under the server's own policy:
    /// a tenant run writing files under a custom tenant path root is not
    /// refused for its paths (the defect that failed the tenants tests).
    #[cfg(all(feature = "source-rest", feature = "sink-jsonl"))]
    #[tokio::test]
    async fn the_run_start_screen_does_not_re_judge_paths() {
        let _lookup = crate::serve::load::set_test_lookup(std::rc::Rc::new(|_h: &str| {
            Ok(vec!["93.184.216.34:0".parse().unwrap()])
        }));
        let root = tempfile::tempdir().unwrap();
        let refs =
            crate::serve::references::ServeReferencePolicy::from_args(&crate::cli::ReferenceArgs {
                tenant_path_root: Some(root.path().to_path_buf()),
                ..Default::default()
            })
            .unwrap();
        let cfg = crate::config::PipelineConfig::from_value(serde_json::json!({
            "version": 1,
            "pipeline": {
                "source": {"type": "rest", "config": {"base_url": "https://api.example.com/v1"}},
                "sink": {"type": "jsonl", "config": {
                    "path": root.path().join("acme/out.jsonl").display().to_string()
                }}
            }
        }))
        .unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        let mut actor = crate::serve::rbac::AuthContext::system("t");
        actor.tenant = Some("acme".into());
        // A caller-supplied body and an operator's template body alike.
        for origin in [
            crate::runtime::Origin::Trusted,
            crate::runtime::Origin::Caller {
                allow_subprocess: false,
            },
        ] {
            let tenant = crate::runtime::Principal::new(actor.clone(), origin);
            rescreen_tenant_hosts(&refs, &tenant, &nodes).await.unwrap();
        }
    }

    fn tenant_principal() -> crate::runtime::Principal {
        let mut actor = crate::serve::rbac::AuthContext::system("t");
        actor.tenant = Some("acme".into());
        crate::runtime::Principal::new(actor, crate::runtime::Origin::Trusted)
    }

    /// PR #1194 round 4 (R4-1): a tenant's own state store is dialled by a
    /// driver, so a name re-pointed at a private address is refused at start
    /// when only the state URL changed.
    #[cfg(all(
        feature = "source-rest",
        feature = "sink-stdout",
        feature = "state-redis"
    ))]
    #[tokio::test]
    async fn a_state_store_host_re_pointed_while_a_tenant_run_waits_is_refused() {
        let cfg = crate::config::PipelineConfig::from_value(serde_json::json!({
            "version": 1,
            "pipeline": {
                "source": {"type": "rest", "config": {"base_url": "https://api.example.com/v1"}},
                "sink": {"type": "stdout", "config": {}},
                "state": {"type": "redis", "config": {"url": "redis://state.tenant.test:6379"}}
            }
        }))
        .unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        let answer = std::rc::Rc::new(std::cell::RefCell::new("93.184.216.34:0"));
        let current = answer.clone();
        let _lookup = crate::serve::load::set_test_lookup(std::rc::Rc::new(move |host: &str| {
            if host == "state.tenant.test" {
                Ok(vec![current.borrow().parse().unwrap()])
            } else {
                Ok(vec!["93.184.216.34:0".parse().unwrap()])
            }
        }));
        let refs = crate::serve::references::ServeReferencePolicy::default();
        rescreen_tenant_hosts(&refs, &tenant_principal(), &nodes)
            .await
            .unwrap();
        *answer.borrow_mut() = "10.9.9.9:0";
        let err = rescreen_tenant_hosts(&refs, &tenant_principal(), &nodes)
            .await
            .unwrap_err();
        assert!(err.contains("state.tenant.test"), "{err}");
        assert!(err.contains("tenant network policy"), "{err}");
    }

    /// R4-3: at run start a name that does not resolve is refused, not passed.
    #[cfg(all(feature = "source-rest", feature = "sink-stdout"))]
    #[tokio::test]
    async fn a_name_that_does_not_resolve_is_refused_at_start() {
        let cfg = crate::config::PipelineConfig::from_value(serde_json::json!({
            "version": 1,
            "pipeline": {
                "source": {"type": "rest", "config": {"base_url": "https://gone.tenant.test/v1"}},
                "sink": {"type": "stdout", "config": {}}
            }
        }))
        .unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        let _lookup = crate::serve::load::set_test_lookup(std::rc::Rc::new(|_h: &str| {
            Err(std::io::Error::other("SERVFAIL"))
        }));
        let refs = crate::serve::references::ServeReferencePolicy::default();
        let err = rescreen_tenant_hosts(&refs, &tenant_principal(), &nodes)
            .await
            .unwrap_err();
        assert!(err.contains("could not be resolved"), "{err}");
        assert!(err.contains("gone.tenant.test"), "{err}");
    }

    /// R4-2: a resolver that never answers is cut off by the timeout and the
    /// run is refused, without blocking a worker; hosts resolve concurrently.
    #[cfg(all(feature = "source-rest", feature = "sink-stdout"))]
    #[tokio::test]
    async fn a_resolver_that_never_answers_is_timed_out_and_refused() {
        let cfg = crate::config::PipelineConfig::from_value(serde_json::json!({
            "version": 1,
            "pipeline": {
                "source": {"type": "rest", "config": {"base_url": "https://hung.tenant.test/v1"}},
                "sink": {"type": "stdout", "config": {}}
            }
        }))
        .unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        let policy = crate::serve::references::ServeReferencePolicy::default();
        let policy = tenant_principal().reference_policy_under(&policy).unwrap();
        let started = std::time::Instant::now();
        let err = crate::serve::load::refuse_dialled_hosts_with(
            &nodes,
            &policy,
            |_h| Box::pin(std::future::pending()),
            std::time::Duration::from_millis(50),
        )
        .await
        .unwrap_err();
        assert!(err.contains("did not answer in time"), "{err}");
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    /// Nodes whose REST sources dial `count` distinct host names.
    fn nodes_dialling(count: usize) -> Vec<crate::expand::ExpandedNode> {
        let matrix: Vec<_> = (0..count)
            .map(|i| {
                serde_json::json!({
                    "id": format!("r{i}"),
                    "source": {"config": {"base_url": format!("https://h{i}.tenant.test/v1")}}
                })
            })
            .collect();
        let cfg = crate::config::PipelineConfig::from_value(serde_json::json!({
            "version": 1,
            "pipeline": {
                "source": {"type": "rest", "config": {"base_url": "https://h0.tenant.test/v1"}},
                "sink": {"type": "stdout", "config": {}}
            },
            "matrix": matrix
        }))
        .unwrap();
        crate::expand::expand(&cfg).unwrap()
    }

    /// PR #1194 review R5-2: a run naming more distinct hosts than the
    /// start-time screen resolves is refused before any lookup.
    #[tokio::test]
    async fn a_run_naming_too_many_hosts_is_refused_before_any_lookup() {
        let nodes = nodes_dialling(crate::serve::load::RUN_START_MAX_HOSTS + 1);
        let policy = crate::serve::references::ServeReferencePolicy::default();
        let policy = tenant_principal().reference_policy_under(&policy).unwrap();
        let lookups = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = lookups.clone();
        let err = crate::serve::load::refuse_dialled_hosts_with(
            &nodes,
            &policy,
            move |_h| {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async { Ok(vec!["93.184.216.34:443".parse().unwrap()]) })
            },
            std::time::Duration::from_secs(5),
        )
        .await
        .unwrap_err();
        assert!(err.contains("distinct host names"), "{err}");
        assert_eq!(lookups.load(std::sync::atomic::Ordering::SeqCst), 0);
        // At the limit every host is looked up and a public answer passes.
        let nodes = nodes_dialling(crate::serve::load::RUN_START_MAX_HOSTS);
        crate::serve::load::refuse_dialled_hosts_with(
            &nodes,
            &policy,
            |_h| Box::pin(async { Ok(vec!["93.184.216.34:443".parse().unwrap()]) }),
            std::time::Duration::from_secs(5),
        )
        .await
        .expect("a run at the host limit with public answers passes");
    }

    /// PR #1194 review R5-2: at most a bounded number of lookups run at once.
    #[tokio::test]
    #[allow(clippy::disallowed_methods)] // holds each fake lookup open; not a connector call
    async fn run_start_lookups_are_bounded_in_flight() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let nodes = nodes_dialling(40);
        let policy = crate::serve::references::ServeReferencePolicy::default();
        let policy = tenant_principal().reference_policy_under(&policy).unwrap();
        let in_flight = std::sync::Arc::new(AtomicUsize::new(0));
        let peak = std::sync::Arc::new(AtomicUsize::new(0));
        let (f, p) = (in_flight.clone(), peak.clone());
        crate::serve::load::refuse_dialled_hosts_with(
            &nodes,
            &policy,
            move |_h| {
                let (f, p) = (f.clone(), p.clone());
                Box::pin(async move {
                    let now = f.fetch_add(1, Ordering::SeqCst) + 1;
                    p.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    f.fetch_sub(1, Ordering::SeqCst);
                    Ok(vec!["93.184.216.34:443".parse().unwrap()])
                })
            },
            std::time::Duration::from_secs(5),
        )
        .await
        .expect("public answers pass");
        let peak = peak.load(Ordering::SeqCst);
        assert!(
            (2..=crate::serve::load::RUN_START_LOOKUP_CONCURRENCY).contains(&peak),
            "peak lookups in flight: {peak}"
        );
    }

    /// #1190 SERVE-CORE-L14 (interim): only an oversized invocation list is
    /// reported; the list itself is never truncated.
    #[test]
    fn an_oversized_invocation_list_is_reported_not_truncated() {
        let _log = log_everything();
        note_large_invocation_list(0);
        note_large_invocation_list(LARGE_INVOCATION_LIST);
        note_large_invocation_list(LARGE_INVOCATION_LIST + 1);
        note_large_invocation_list(LARGE_INVOCATION_LIST + 2);
    }

    /// PR #1194 review (CORE-L14): an oversized list is compacted, a normal
    /// one is left whole.
    #[test]
    fn only_an_oversized_invocation_list_is_compacted() {
        let with_batches = || InvocationRecord {
            row_id: "a".into(),
            parent_record_key: None,
            run_id: None,
            records_written: 1,
            duration_ms: 0,
            error: None,
            usage: None,
            batches: Some(faucet_core::BatchOutcomes::default()),
            source_lag: None,
            rows: None,
            skipped: false,
            status: None,
            feed_error: None,
            dataset: None,
        };
        let mut small = vec![with_batches(); 3];
        compact_if_large(&mut small);
        assert!(small.iter().all(|i| i.batches.is_some()));
        let mut large = vec![with_batches(); LARGE_INVOCATION_LIST + 1];
        compact_if_large(&mut large);
        assert!(large.iter().all(|i| i.batches.is_none()));
    }

    /// #1190 SERVE-AUTO-L5: a zero timeout is refused at the one place every
    /// submit passes through.
    #[tokio::test]
    async fn a_zero_timeout_is_a_422() {
        let state = crate::serve::test_support::test_state();
        let req: SubmitRequest = serde_json::from_value(serde_json::json!({
            "config": "version: 1\npipeline:\n  source: { type: csv, config: { path: a.csv } }\n  sink: { type: jsonl, config: { path: a.jsonl } }\n",
            "timeout_secs": 0
        }))
        .unwrap();
        let err = submit(state, req, AuthContext::system("t"))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, ServeError::Unprocessable { message, .. } if message.contains("timeout_secs")),
            "{err:?}"
        );
    }

    /// Records every event, so the fields of logged branches are evaluated.
    fn log_everything() -> tracing::subscriber::DefaultGuard {
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(std::io::sink)
                .with_max_level(tracing::Level::TRACE)
                .finish(),
        )
    }

    fn dlq(kind: &str, config: serde_json::Value) -> crate::config::DlqSpec {
        serde_json::from_value(serde_json::json!({ "sink": { "type": kind, "config": config } }))
            .unwrap()
    }

    #[test]
    fn a_dlq_location_is_set_exactly_when_inspect_can_read_it() {
        let at = |kind: &str, config: serde_json::Value| dlq_location_of(&dlq(kind, config));
        // Local JSON Lines, however the sink is spelled.
        assert_eq!(
            at("file", serde_json::json!({ "path": "/d/dlq.jsonl" })).as_deref(),
            Some("/d/dlq.jsonl")
        );
        assert_eq!(
            at("jsonl", serde_json::json!({ "path": "/d/dlq.out" })).as_deref(),
            Some("/d/dlq.out")
        );
        assert_eq!(
            at(
                "file",
                serde_json::json!({ "path": "/d/dlq", "format": "json_lines" })
            )
            .as_deref(),
            Some("/d/dlq")
        );
        // A dated path is every dated file; a `{part}` template stays, inspect
        // reads it as numbered parts.
        assert_eq!(
            at(
                "file",
                serde_json::json!({ "path": "/d/${now.date}/dlq.jsonl" })
            )
            .as_deref(),
            Some("/d/*/dlq.jsonl")
        );
        assert_eq!(
            at("file", serde_json::json!({ "path": "/d/dlq-{part}.jsonl" })).as_deref(),
            Some("/d/dlq-{part}.jsonl")
        );
        assert!(
            crate::dlq_replay::reader::expand_location("/nonexistent/dlq-{part}.jsonl")
                .unwrap_err()
                .to_string()
                .contains("matched no files"),
            "inspect understands the template"
        );
        // Formats and sinks the DLQ reader cannot read back.
        for (kind, config) in [
            ("csv", serde_json::json!({ "path": "/d/dlq.csv" })),
            ("file", serde_json::json!({ "path": "/d/dlq.csv" })),
            ("file", serde_json::json!({ "path": "/d/dlq.parquet" })),
            (
                "file",
                serde_json::json!({ "path": "/d/dlq.jsonl", "compression": "gzip" }),
            ),
            (
                "s3",
                serde_json::json!({ "bucket": "b", "path": "dlq.jsonl" }),
            ),
            ("file", serde_json::json!({ "path": "" })),
        ] {
            assert_eq!(at(kind, config.clone()), None, "{kind} {config}");
        }
    }

    /// A memory store whose owner-fenced finalize fails while `down` is set.
    struct FlakyFinalize {
        inner: crate::serve::history::memory::MemoryHistory,
        down: std::sync::atomic::AtomicBool,
        shards: std::sync::Mutex<Vec<(String, String, ShardOutcome)>>,
    }

    #[async_trait::async_trait]
    impl crate::serve::history::RunHistory for FlakyFinalize {
        async fn claim_idempotency(
            &self,
            key: &str,
            fingerprint: &str,
            run_id: &str,
            window: Duration,
        ) -> Result<Claim, crate::serve::history::HistoryError> {
            self.inner
                .claim_idempotency(key, fingerprint, run_id, window)
                .await
        }
        async fn upsert(&self, rec: &RunRecord) -> Result<(), crate::serve::history::HistoryError> {
            self.inner.upsert(rec).await
        }
        async fn get(
            &self,
            id: &str,
        ) -> Result<Option<RunRecord>, crate::serve::history::HistoryError> {
            self.inner.get(id).await
        }
        async fn list(
            &self,
            f: &crate::serve::history::ListFilter,
        ) -> Result<crate::serve::history::ListPage, crate::serve::history::HistoryError> {
            self.inner.list(f).await
        }
        async fn delete(
            &self,
            id: &str,
        ) -> Result<crate::serve::history::DeleteOutcome, crate::serve::history::HistoryError>
        {
            self.inner.delete(id).await
        }
        async fn purge_expired(
            &self,
            retain_for: Duration,
        ) -> Result<usize, crate::serve::history::HistoryError> {
            self.inner.purge_expired(retain_for).await
        }
        async fn recover_orphans(&self) -> Result<usize, crate::serve::history::HistoryError> {
            self.inner.recover_orphans().await
        }
        fn degraded(&self) -> bool {
            false
        }
        async fn finalize_owned(
            &self,
            rec: &RunRecord,
        ) -> Result<bool, crate::serve::history::HistoryError> {
            if self.down.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(crate::serve::history::HistoryError::Backend("down".into()));
            }
            self.inner.upsert(rec).await.map(|_| true)
        }
        async fn finalize_shard(
            &self,
            run_id: &str,
            shard_id: &str,
            outcome: ShardOutcome,
            _fence: Fence<'_>,
        ) -> Result<bool, crate::serve::history::HistoryError> {
            if self.down.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(crate::serve::history::HistoryError::Backend("down".into()));
            }
            self.shards
                .lock()
                .unwrap()
                .push((run_id.into(), shard_id.into(), outcome));
            Ok(true)
        }
        async fn release_owned(
            &self,
            rec: &RunRecord,
        ) -> Result<bool, crate::serve::history::HistoryError> {
            if self.down.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(crate::serve::history::HistoryError::Backend("down".into()));
            }
            // As a real store: a run that is not stored is not releasable.
            if self.inner.get(&rec.run_id).await?.is_none() {
                return Ok(false);
            }
            let mut rec = rec.clone();
            rec.status = RunStatus::Pending;
            self.inner.upsert(&rec).await.map(|_| true)
        }
        async fn release_shard(
            &self,
            run_id: &str,
            shard_id: &str,
            _fence: Fence<'_>,
        ) -> Result<bool, crate::serve::history::HistoryError> {
            if self.down.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(crate::serve::history::HistoryError::Backend("down".into()));
            }
            Ok(run_id == "r1" && shard_id == "0")
        }
    }

    fn flaky_state(down: bool) -> (ServerState, std::sync::Arc<FlakyFinalize>) {
        let mut config = crate::serve::test_support::test_config();
        config.cluster.enabled = true;
        let history = std::sync::Arc::new(FlakyFinalize {
            inner: crate::serve::history::memory::MemoryHistory::new(Duration::from_secs(60)),
            down: std::sync::atomic::AtomicBool::new(down),
            shards: Default::default(),
        });
        let state = ServerState::new(
            &config,
            None,
            CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        (state, history)
    }

    /// A fenced run handed back while the backend is still down waits in the
    /// queue and lands as `pending` once it answers, never as `cancelled`.
    #[tokio::test]
    async fn a_fenced_hand_back_waits_for_the_backend() {
        let (state, history) = flaky_state(true);
        let mut rec = RunRecord::queued("r1".into(), None, BTreeMap::new(), None, Utc::now());
        rec.status = RunStatus::Running;
        state.history().upsert(&rec).await.unwrap();
        hand_back(
            &state,
            PendingFinalize::ReleaseRun {
                rec: Box::new(rec.clone()),
            },
        )
        .await;
        hand_back(
            &state,
            PendingFinalize::ReleaseShard {
                run_id: "r1".into(),
                shard_id: "0".into(),
                claim: ClaimToken::mint(),
            },
        )
        .await;
        assert_eq!(retry_pending_finalize(&state).await, 0, "still down");
        let now = state.history().get("r1").await.unwrap().unwrap();
        assert_eq!(now.status, RunStatus::Running);
        history
            .down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(retry_pending_finalize(&state).await, 2);
        let now = state.history().get("r1").await.unwrap().unwrap();
        assert_eq!(now.status, RunStatus::Pending);
        assert_eq!(retry_pending_finalize(&state).await, 0);
    }

    /// A hand-back of a run or shard this instance no longer holds is dropped.
    #[tokio::test]
    async fn a_hand_back_of_a_run_no_longer_held_is_dropped() {
        let (state, _) = flaky_state(false);
        hand_back(
            &state,
            PendingFinalize::ReleaseRun {
                rec: Box::new(RunRecord::queued(
                    "gone".into(),
                    None,
                    BTreeMap::new(),
                    None,
                    Utc::now(),
                )),
            },
        )
        .await;
        hand_back(
            &state,
            PendingFinalize::ReleaseShard {
                run_id: "r1".into(),
                shard_id: "9".into(),
                claim: ClaimToken::mint(),
            },
        )
        .await;
        assert_eq!(retry_pending_finalize(&state).await, 0, "nothing queued");
        assert!(state.history().get("gone").await.unwrap().is_none());
        let p = PendingFinalize::ReleaseShard {
            run_id: "r1".into(),
            shard_id: "0".into(),
            claim: ClaimToken::mint(),
        };
        assert_eq!(p.run_id(), "r1");
    }

    /// A clustered terminal write the backend refuses is kept and retried by
    /// the lease loop, so the run does not stay `running` (#934 R1-004).
    #[tokio::test]
    async fn a_failed_cluster_finalize_is_retried_until_it_lands() {
        let mut config = crate::serve::test_support::test_config();
        config.cluster.enabled = true;
        let history = std::sync::Arc::new(FlakyFinalize {
            inner: crate::serve::history::memory::MemoryHistory::new(Duration::from_secs(60)),
            down: std::sync::atomic::AtomicBool::new(true),
            shards: Default::default(),
        });
        let state = ServerState::new(
            &config,
            None,
            CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        let started = Utc::now();
        let mut rec = RunRecord::queued("r1".into(), None, BTreeMap::new(), None, started);
        rec.status = RunStatus::Running;
        state.history().upsert(&rec).await.unwrap();
        finalize(
            &state,
            Some(rec.clone()),
            "r1",
            started,
            Terminal::Completed {
                records: 3,
                invs: Vec::new(),
            },
        )
        .await;
        let now = state.history().get("r1").await.unwrap().unwrap();
        assert_eq!(now.status, RunStatus::Running);
        // Still down: the record stays queued.
        assert_eq!(retry_pending_finalize(&state).await, 0);
        history
            .down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(retry_pending_finalize(&state).await, 1);
        let done = state.history().get("r1").await.unwrap().unwrap();
        assert_eq!(done.status, RunStatus::Completed);
        assert_eq!(done.records_written, 3);
        assert_eq!(retry_pending_finalize(&state).await, 0);
    }

    /// A single server holds a finished run's own record, not a skeleton,
    /// until the history takes it (#1050).
    #[tokio::test]
    async fn a_single_server_holds_the_runs_own_record_until_it_lands() {
        let (_, history) = flaky_state(true);
        let mut config = crate::serve::test_support::test_config();
        config.cluster.enabled = false;
        let state = ServerState::new(
            &config,
            None,
            CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        let started = Utc::now();
        let mut rec = RunRecord::queued(
            "r1".into(),
            Some("nightly".into()),
            BTreeMap::from([("team".to_string(), "data".to_string())]),
            None,
            started,
        );
        rec.tenant = Some("acme".into());
        rec.status = RunStatus::Running;
        state.history().upsert(&rec).await.unwrap();
        finalize(
            &state,
            Some(rec.clone()),
            "r1",
            started,
            Terminal::Completed {
                records: 7,
                invs: Vec::new(),
            },
        )
        .await;
        assert_eq!(state.pending_finalize_len(), 1, "held, not dropped");
        let now = state.history().get("r1").await.unwrap().unwrap();
        assert_eq!(now.status, RunStatus::Running, "nothing landed yet");
        history
            .down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(retry_pending_finalize(&state).await, 1);
        let done = state.history().get("r1").await.unwrap().unwrap();
        assert_eq!(done.status, RunStatus::Completed);
        assert_eq!(done.records_written, 7);
        assert_eq!(done.name.as_deref(), Some("nightly"));
        assert_eq!(done.labels.get("team").map(String::as_str), Some("data"));
        assert_eq!(done.tenant.as_deref(), Some("acme"));
        assert_eq!(state.pending_finalize_len(), 0);
    }

    fn single_flaky_state(down: bool) -> (ServerState, std::sync::Arc<FlakyFinalize>) {
        let (_, history) = flaky_state(down);
        let mut config = crate::serve::test_support::test_config();
        config.cluster.enabled = false;
        let state = ServerState::new(
            &config,
            None,
            CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        (state, history)
    }

    /// On a single server a record the backend keeps refusing for good falls
    /// back to its status alone, then is dropped and its lease left to lapse
    /// so orphan recovery fails it (#1050).
    #[tokio::test]
    async fn a_single_server_drops_a_record_refused_for_good_after_its_status() {
        let _log = log_everything();
        let (state, _history) = single_flaky_state(true);
        let started = Utc::now();
        let mut rec = RunRecord::queued("r1".into(), None, BTreeMap::new(), None, started);
        rec.status = RunStatus::Running;
        state.history().upsert(&rec).await.unwrap();
        finalize(&state, Some(rec), "r1", started, Terminal::cancelled()).await;
        for _ in 0..FINALIZE_ATTEMPTS {
            assert_eq!(state.pending_finalize_len(), 1);
            retry_pending_finalize(&state).await;
        }
        assert_eq!(state.pending_finalize_len(), 0, "dropped");
        assert_eq!(state.forgotten_runs(), vec!["r1".to_string()]);
        state.clear_forgotten_run("r1");
        assert!(state.forgotten_runs().is_empty());
    }

    /// In a cluster a refused terminal status is never dropped: the run's
    /// lease stays renewed (so no peer requeues and re-runs a finished run)
    /// and the status is retried with a growing backoff (#1050).
    #[tokio::test]
    async fn a_cluster_keeps_a_refused_status_and_its_lease() {
        let _log = log_everything();
        let (state, history) = flaky_state(true);
        let started = Utc::now();
        let mut rec = RunRecord::queued("r1".into(), None, BTreeMap::new(), None, started);
        rec.status = RunStatus::Running;
        state.history().upsert(&rec).await.unwrap();
        finalize(&state, Some(rec), "r1", started, Terminal::cancelled()).await;
        for _ in 0..FINALIZE_ATTEMPTS + 1 {
            retry_pending_finalize(&state).await;
        }
        assert_eq!(state.pending_finalize_len(), 1, "kept");
        assert!(state.forgotten_runs().is_empty(), "lease still renewed");
        // Backed off: a retry before the deadline does not write.
        history
            .down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(retry_pending_finalize(&state).await, 0);
        assert_eq!(state.pending_finalize_len(), 1);
        let queued = state.take_pending_finalize();
        let [
            PendingFinalize::Status {
                refusals, retry_at, ..
            },
        ] = queued.as_slice()
        else {
            panic!("a status is queued");
        };
        assert_eq!(*refusals, 1);
        assert!(retry_at.is_some());
        assert_eq!(status_retry_delay(0), Duration::from_secs(10));
        assert_eq!(status_retry_delay(20), STATUS_RETRY_MAX);
        // Once the deadline passes the status lands.
        state.queue_finalize(PendingFinalize::Status {
            run_id: "r1".into(),
            status: RunStatus::Cancelled,
            finished_at: started,
            error: None,
            reason: "cancelled",
            refusals: 1,
            retry_at: Some(std::time::Instant::now()),
            claim: None,
            datasets: Vec::new(),
        });
        assert_eq!(retry_pending_finalize(&state).await, 1);
        let done = state.history().get("r1").await.unwrap().unwrap();
        assert_eq!(done.status, RunStatus::Cancelled);
    }

    /// The shutdown drain (#1168, R29): a terminal write the backend refused
    /// lands once the backend answers inside the drain bound, and is
    /// abandoned (left queued, never cleared) when it never does.
    #[tokio::test]
    async fn the_shutdown_drain_writes_held_results_or_abandons_them() {
        let mut config = crate::serve::test_support::test_config();
        config.cluster.enabled = true;
        let history = std::sync::Arc::new(FlakyFinalize {
            inner: crate::serve::history::memory::MemoryHistory::new(Duration::from_secs(60)),
            down: std::sync::atomic::AtomicBool::new(true),
            shards: Default::default(),
        });
        let state = ServerState::new(
            &config,
            None,
            CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        let started = Utc::now();
        let mut rec = RunRecord::queued("r1".into(), None, BTreeMap::new(), None, started);
        rec.status = RunStatus::Running;
        state.history().upsert(&rec).await.unwrap();
        finalize(
            &state,
            Some(rec.clone()),
            "r1",
            started,
            Terminal::Completed {
                records: 3,
                invs: Vec::new(),
            },
        )
        .await;
        assert_eq!(state.pending_finalize_len(), 1);
        // Never recovers inside the bound: abandoned, still queued, still live.
        let abandoned = drain_pending_finalize(&state, Duration::from_millis(700)).await;
        assert_eq!(abandoned, 1);
        assert_eq!(state.pending_finalize_len(), 1, "never cleared at shutdown");
        // Recovers during the drain: the original outcome lands.
        let back = history.clone();
        #[allow(clippy::disallowed_methods)] // the outage ends on a timer
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(400)).await;
            back.down.store(false, std::sync::atomic::Ordering::SeqCst);
        });
        assert_eq!(
            drain_pending_finalize(&state, Duration::from_secs(10)).await,
            0
        );
        assert_eq!(state.pending_finalize_len(), 0);
        let done = state.history().get("r1").await.unwrap().unwrap();
        assert_eq!(done.status, RunStatus::Completed);
    }

    /// R26: a start the history refuses (for good, or past the bounded retry)
    /// is `Refused`, a fenced-out start is `Lost`, and neither runs anything.
    #[tokio::test]
    async fn a_start_that_cannot_be_recorded_is_refused_not_run() {
        use crate::serve::history::HistoryError;
        let state = crate::serve::test_support::test_state();
        let cancel = CancellationToken::new();
        let r = start_claimed(&state, &cancel, "run", || async { Ok(true) }).await;
        assert!(matches!(r, StartOutcome::Started));
        let r = start_claimed(&state, &cancel, "run", || async { Ok(false) }).await;
        assert!(matches!(r, StartOutcome::Lost));
        let r = start_claimed(&state, &cancel, "run", || async {
            Err(HistoryError::Backend("corrupt".into()))
        })
        .await;
        assert!(
            matches!(r, StartOutcome::Refused),
            "a lasting error is refused at once"
        );
        let r = start_claimed(&state, &cancel, "run", || async {
            Err(HistoryError::Unreachable("down".into()))
        })
        .await;
        assert!(
            matches!(r, StartOutcome::Refused),
            "a transient one after the bound"
        );
        assert_eq!(
            start_retry(Duration::from_secs(30)),
            Duration::from_secs(10)
        );
        assert_eq!(start_retry(Duration::from_secs(6)), Duration::from_secs(2));
    }

    #[test]
    fn a_transient_refusal_is_never_counted() {
        let started = Utc::now();
        let e = crate::serve::history::HistoryError::Unreachable("x".into());
        let p = PendingFinalize::Run {
            rec: Box::new(RunRecord::queued(
                "r2".into(),
                None,
                BTreeMap::new(),
                None,
                started,
            )),
            reason: "ok",
            failures: 0,
        };
        assert!(matches!(
            p.failed_once(&e),
            PendingFinalize::Run { failures: 0, .. }
        ));
    }

    /// A shard's terminal write the backend refuses is retried by the lease
    /// loop like a whole run's, so the shard (and its parent) does not stay
    /// `running` / `sharded` for good (#934 R1-004).
    #[tokio::test]
    async fn a_failed_shard_finalize_is_retried_until_it_lands() {
        let mut config = crate::serve::test_support::test_config();
        config.cluster.enabled = true;
        let history = std::sync::Arc::new(FlakyFinalize {
            inner: crate::serve::history::memory::MemoryHistory::new(Duration::from_secs(60)),
            down: std::sync::atomic::AtomicBool::new(true),
            shards: Default::default(),
        });
        let state = ServerState::new(
            &config,
            None,
            CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        finalize_shard(
            &state,
            "r1",
            "0",
            ShardOutcome::Completed,
            &ClaimToken::mint(),
        )
        .await;
        assert!(history.shards.lock().unwrap().is_empty());
        assert_eq!(retry_pending_finalize(&state).await, 0);
        history
            .down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(retry_pending_finalize(&state).await, 1);
        assert_eq!(
            *history.shards.lock().unwrap(),
            vec![("r1".to_string(), "0".to_string(), ShardOutcome::Completed)]
        );
        assert_eq!(retry_pending_finalize(&state).await, 0);
    }

    /// A caller's config runs with the caller reference policy scoped over
    /// it, so its HTTP clients check every request and redirect hop (#881).
    #[tokio::test]
    async fn a_caller_run_executes_under_the_caller_reference_policy() {
        use crate::runtime::{Origin, Principal};
        let trusted = Principal::new(AuthContext::system("t"), Origin::Trusted);
        assert!(trusted.reference_policy().is_none());
        let caller = Principal::new(
            AuthContext::system("t"),
            Origin::Caller {
                allow_subprocess: false,
            },
        );
        let policy = caller.reference_policy().expect("a caller run is scoped");
        assert!(policy.check_url("http://169.254.169.254/").is_err());
        assert!(!policy.allows_subprocess());
        let seen = crate::runtime::under(&caller, async {
            faucet_core::http::current_reference_policy()
        })
        .await;
        assert!(seen.is_some());
        assert!(
            crate::runtime::under(&trusted, async {
                faucet_core::http::current_reference_policy()
            })
            .await
            .is_none()
        );
    }

    #[test]
    fn caller_idempotency_keys_stay_out_of_the_server_namespaces() {
        assert!(refuse_reserved_idempotency_key(None).is_ok());
        assert!(refuse_reserved_idempotency_key(Some("nightly-2026-10-12")).is_ok());
        for k in [
            "tenant:acme:k",
            "trig:t:1",
            "sched:nightly:2026-11-12T00:00:00Z",
            "backfill:h:u",
            "change:c1",
        ] {
            let err = refuse_reserved_idempotency_key(Some(k)).unwrap_err();
            assert!(
                matches!(err, ServeError::BadConfig(ref m) if m.contains(k)),
                "{err:?}"
            );
        }
    }

    #[cfg(feature = "tenants")]
    #[test]
    fn a_failed_cluster_recount_admits_the_recorded_run() {
        assert!(recount_refusal("acme", Ok(None)).is_none());
        assert!(matches!(
            recount_refusal("acme", Ok(Some(ServeError::TooManyRequests("over".into())))),
            Some(ServeError::TooManyRequests(m)) if m == "over"
        ));
        assert!(recount_refusal("acme", Err(ServeError::Internal("db".into()))).is_none());
    }

    /// A run backed out after the cluster re-count is removed while still
    /// pending, so no record names a tenant a concurrent delete removed; one
    /// a peer already claimed is left to its owner and asked to cancel.
    #[cfg(feature = "tenants")]
    #[tokio::test]
    async fn a_backed_out_pending_run_leaves_no_record() {
        let state = crate::serve::test_support::test_state_clustered();
        let mut rec = RunRecord::queued("r1".into(), None, Default::default(), None, Utc::now());
        rec.status = RunStatus::Pending;
        rec.tenant = Some("acme".into());
        state.history().upsert(&rec).await.unwrap();
        back_out_pending(&state, "r1").await;
        assert!(state.history().get("r1").await.unwrap().is_none());

        rec.run_id = "r2".into();
        rec.status = RunStatus::Running;
        state.history().upsert(&rec).await.unwrap();
        back_out_pending(&state, "r2").await;
        assert_eq!(
            state.history().get("r2").await.unwrap().unwrap().status,
            RunStatus::Running,
            "a claimed run stays with the instance running it"
        );
    }

    /// A stand-in admin actor for the submit() tests.
    fn admin_actor() -> AuthContext {
        AuthContext {
            principal: "test".into(),
            role: crate::serve::rbac::Role::Admin,
            source_ip: None,
            tenant: None,
        }
    }

    #[tokio::test]
    async fn a_replay_never_reveals_another_tenants_run() {
        assert_eq!(idempotency_scope(None, "k"), "k");
        assert_eq!(idempotency_scope(Some("acme"), "k"), "tenant:acme:k");
        let state = crate::serve::test_support::test_state();
        let mut rec = RunRecord::queued("r1".into(), None, BTreeMap::new(), None, Utc::now());
        rec.tenant = Some("acme".into());
        state.history().upsert(&rec).await.unwrap();
        let globex = AuthContext {
            tenant: Some("globex".into()),
            ..admin_actor()
        };
        assert!(matches!(
            replay_response(&state, &globex, "r1").await,
            Err(ServeError::Conflict(_))
        ));
        assert_eq!(
            replay_response(&state, &admin_actor(), "r1")
                .await
                .unwrap()
                .run_id,
            "r1"
        );
    }

    #[test]
    fn classify_ok_no_failures_is_completed() {
        let summary = RunSummary {
            invocations: vec![crate::executor::InvocationOutcome {
                row_id: "r".into(),
                parent_record_key: None,
                run_id: None,
                records_written: 3,
                error: None,
                error_kind: None,
                metrics: None,
                usage: None,
                policy_denial: None,
                dataset: None,
            }],
        };
        let (status, reason, records, _, error) = classify_run(Ok(summary)).into_parts();
        assert_eq!(status, RunStatus::Completed);
        assert_eq!(reason, "ok");
        assert_eq!(records, 3);
        assert!(error.is_none());
    }

    #[test]
    fn classify_ok_with_failures_is_failed() {
        let summary = RunSummary {
            invocations: vec![crate::executor::InvocationOutcome {
                row_id: "r".into(),
                parent_record_key: None,
                run_id: None,
                records_written: 0,
                error: Some("boom".into()),
                error_kind: None,
                metrics: None,
                usage: None,
                policy_denial: None,
                dataset: None,
            }],
        };
        let (status, reason, _, _, error) = classify_run(Ok(summary)).into_parts();
        assert_eq!(status, RunStatus::Failed);
        assert_eq!(reason, "error");
        assert!(error.unwrap().contains("invocation(s) failed"));
    }

    #[test]
    fn interrupted_runs_keep_what_they_wrote() {
        let inv: InvocationRecord = serde_json::from_value(serde_json::json!({
            "row_id": "r", "parent_record_key": null, "records_written": 7, "error": null
        }))
        .unwrap();
        let done = || Terminal::Completed {
            records: 7,
            invs: vec![inv.clone()],
        };
        for (t, status) in [
            (Terminal::cancelled(), RunStatus::Cancelled),
            (Terminal::shutdown_failed(), RunStatus::Failed),
            (Terminal::timeout(3), RunStatus::Failed),
        ] {
            let (s, _, records, invs, _) = t.after_interrupt(Some(done())).into_parts();
            assert_eq!((s, records, invs.len()), (status, 7, 1));
        }
        let (_, _, records, _, _) = Terminal::cancelled().after_interrupt(None).into_parts();
        assert_eq!(records, 0, "a run that never answered keeps nothing");
        let failed = Terminal::Failed {
            reason: "flush".into(),
            records: 1,
            invs: Vec::new(),
        };
        let (s, reason, ..) = Terminal::cancelled()
            .after_interrupt(Some(failed))
            .into_parts();
        assert_eq!((s, reason), (RunStatus::Failed, "error"));
        let (_, _, records, ..) = done().with_partial(1, Vec::new()).into_parts();
        assert_eq!(records, 7, "only interrupted variants take partial counts");
    }

    #[tokio::test]
    async fn a_draining_server_refuses_submissions() {
        let state = crate::serve::test_support::test_state();
        assert!(!state.is_draining());
        state.set_draining();
        let req: SubmitRequest =
            serde_json::from_value(serde_json::json!({ "config": "version: 1\n" })).unwrap();
        let err = submit(state, req, AuthContext::system("t"))
            .await
            .unwrap_err();
        assert!(matches!(err, ServeError::Draining), "{err:?}");
    }

    async fn wait_terminal(state: &ServerState, run_id: &str) -> RunRecord {
        for _ in 0..200 {
            if let Some(r) = state.history().get(run_id).await.unwrap()
                && r.status.is_terminal()
            {
                return r;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("run {run_id} never finished");
    }

    #[tokio::test]
    async fn an_inline_action_is_refused_while_every_run_slot_is_busy() {
        let state = crate::serve::test_support::test_state();
        let held = state.semaphore().acquire_many_owned(4).await.unwrap();
        assert!(matches!(
            inline_permit(&state),
            Err(ServeError::TooManyRequests(_))
        ));
        drop(held);
        assert!(inline_permit(&state).is_ok());
    }

    #[tokio::test]
    async fn an_inline_action_counts_for_the_drain_and_is_refused_while_draining() {
        let state = crate::serve::test_support::test_state();
        let permit = inline_permit(&state).expect("a slot is free");
        assert_eq!(state.registry().inline_ops(), 1);
        drop(permit);
        assert_eq!(state.registry().inline_ops(), 0);
        state.set_draining();
        assert!(matches!(inline_permit(&state), Err(ServeError::Draining)));
        // The refused attempt released its count and its slot.
        assert_eq!(state.registry().inline_ops(), 0);
        assert_eq!(state.semaphore().available_permits(), 4);
    }

    #[tokio::test]
    async fn a_queued_run_is_failed_by_a_shutdown_before_it_starts() {
        let state = crate::serve::test_support::test_state();
        let _held = state.semaphore().acquire_many_owned(4).await.unwrap();
        let req: SubmitRequest = serde_json::from_value(serde_json::json!({
            "config": "version: 1\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n"
        }))
        .unwrap();
        let resp = submit(state.clone(), req, admin_actor()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        state.shutdown_token().cancel();
        let rec = wait_terminal(&state, &resp.run_id).await;
        assert_eq!(rec.status, RunStatus::Failed, "{rec:?}");
    }

    #[cfg(feature = "source-webhook")]
    #[tokio::test]
    async fn a_clustered_run_the_store_cannot_hand_back_is_failed_at_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::serve::test_support::test_state_clustered();
        let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
        rec.status = RunStatus::Running;
        rec.config_body = Some(format!(
            "version: 1\npipeline:\n  source: {{ type: webhook, config: {{ listen_addr: \"127.0.0.1:0\", timeout_secs: 60 }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}\", append: true }} }}\n",
            dir.path().join("out.jsonl").display()
        ));
        rec.claim = Some(ClaimToken::mint());
        state.history().upsert(&rec).await.unwrap();
        resume_claimed_run(state.clone(), rec);
        tokio::time::sleep(Duration::from_millis(500)).await;
        state.shutdown_token().cancel();
        let rec = wait_terminal(&state, "r").await;
        assert_eq!(rec.status, RunStatus::Failed, "{rec:?}");
    }

    /// A free port a caller's listener may take by default (the
    /// `--allow-listen` range), distinct per test in this process.
    #[cfg(feature = "source-webhook")]
    fn caller_listen_port() -> u16 {
        use std::sync::atomic::{AtomicU16, Ordering};
        static NEXT: AtomicU16 = AtomicU16::new(29100);
        loop {
            let port = NEXT.fetch_add(1, Ordering::Relaxed);
            assert!(port <= 29199, "no free port in the default listener range");
            if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
                return port;
            }
        }
    }

    #[cfg(feature = "source-webhook")]
    #[tokio::test]
    async fn a_run_that_outlives_its_timeout_is_stopped_and_failed() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::serve::test_support::test_state();
        let req: SubmitRequest = serde_json::from_value(serde_json::json!({
            "config": format!(
                "version: 1\npipeline:\n  source: {{ type: webhook, config: {{ listen_addr: \"127.0.0.1:{}\", timeout_secs: 60 }} }}\n  sink: {{ type: jsonl, config: {{ path: \"{}\", append: true }} }}\n",
                caller_listen_port(),
                dir.path().join("out.jsonl").display()
            ),
            "timeout_secs": 1,
        }))
        .unwrap();
        let resp = submit(state.clone(), req, admin_actor()).await.unwrap();
        let rec = wait_terminal(&state, &resp.run_id).await;
        assert_eq!(rec.status, RunStatus::Failed, "{rec:?}");
        assert!(
            rec.error.as_deref().unwrap_or_default().contains("1s"),
            "{rec:?}"
        );
    }

    #[test]
    fn timeout_maps_to_failed_with_timeout_reason() {
        let (status, reason, _, _, error) = Terminal::timeout(30).into_parts();
        assert_eq!(status, RunStatus::Failed);
        assert_eq!(reason, "timeout");
        assert!(error.unwrap().contains("30s"));
    }

    #[test]
    fn the_idempotency_document_is_the_unresolved_submission() {
        let req: SubmitRequest = serde_json::from_value(serde_json::json!({
            "config": "version: 1\nname: n\npipeline:\n  source: { type: csv, config: { path: \"${env:IN}\" } }\n"
        }))
        .unwrap();
        let base = serde_json::json!({"execution": {"max_concurrent": 2}});
        let doc = submitted_document(&req, Some(&base)).unwrap();
        assert_eq!(doc["pipeline"]["source"]["config"]["path"], "${env:IN}");
        assert_eq!(doc["execution"]["max_concurrent"], 2);
        let bad: SubmitRequest = serde_json::from_value(serde_json::json!({
            "config": "{",
            "config_format": "json"
        }))
        .unwrap();
        assert!(matches!(
            submitted_document(&bad, None),
            Err(ServeError::BadConfig(_))
        ));
    }

    #[test]
    fn resolve_clock_defaults_and_parses() {
        let default = Utc::now();
        assert_eq!(
            resolve_clock(None, default).unwrap(),
            default.fixed_offset()
        );
        assert!(resolve_clock(Some("2026-01-31T00:00:00Z"), default).is_ok());
        assert!(resolve_clock(Some("not-a-time"), default).is_err());
    }

    #[tokio::test]
    async fn conflict_releases_reservation() {
        use crate::serve::config::{AuthMode, HistoryBackendSpec, ServeConfig};
        use crate::serve::history::RunHistory;
        use crate::serve::history::memory::MemoryHistory;
        use crate::serve::state::ServerState;
        use std::sync::Arc;
        use tokio_util::sync::CancellationToken;

        let cfg = ServeConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            log_format: crate::cli::LogFormat::Text,
            auth: AuthMode::None,
            max_concurrent_runs: 4,
            max_queued_runs: 4,
            max_run_concurrency: 1024,
            run_log_level: None,
            http: Default::default(),
            callback_limits: Default::default(),
            refuse_trigger_loops: false,
            default_config_path: None,
            history: HistoryBackendSpec::Memory,
            cors_origins: vec![],
            body_limit_bytes: 1_048_576,
            shutdown_grace: Duration::from_secs(60),
            shutdown_inline_grace: Duration::from_secs(30),
            retain_terminal_runs: Duration::from_secs(60),
            idempotency_retention: Duration::from_secs(60),
            log_retention: std::time::Duration::from_secs(0),
            log_max_lines_per_run: 100_000,
            log_buffer: Default::default(),
            local_output_retention_days: 7,
            local_output_in_flight_grace: Duration::from_secs(60),
            preview: crate::serve::preview::PreviewConfig::default(),
            lease_ttl: Duration::from_secs(30),
            metrics_idle_timeout: None,
            probe_timeout: Duration::from_secs(10),
            env_file: None,
            no_env_file: false,
            log_level: "info".into(),
            ui_enabled: true,
            cluster: crate::serve::cluster::ClusterConfig::disabled(),
            triggers_path: None,
            schedules: Default::default(),
            feeds: Default::default(),
            templates_sync_path: None,
            policy_path: None,
            policy_store: Default::default(),
            otel: None,
            callback_allow_hosts: Vec::new(),
            request_guard: Default::default(),
            require_approval: Vec::new(),
            approval_expiry: std::time::Duration::from_secs(86_400),
            vault: None,
            connect_providers_path: None,
            allow_subprocess_connectors: false,
            grafana_url: None,
            references: Default::default(),
        };
        let history = Arc::new(MemoryHistory::new(Duration::from_secs(60))) as Arc<dyn RunHistory>;
        let state = ServerState::new(
            &cfg,
            None,
            CancellationToken::new(),
            history,
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );

        // Pre-claim the key with a DIFFERENT fingerprint so submit() hits Conflict.
        state
            .history()
            .claim_idempotency("k", "different-fp", "prior", Duration::from_secs(60))
            .await
            .unwrap();

        let req = SubmitRequest {
            config: "version: 1\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n".into(),
            config_format: ConfigFormatWire::Yaml,
            name: None,
            labels: BTreeMap::new(),
            timeout_secs: None,
            doctor_first: false,
            callback: None,
            idempotency_key: Some("k".into()),
            clock: None,
            concurrency: None,
            require_approval: false,
            reason: None,
            budget: None,
            approved_change: None,
            selection: None,
            depends_on: None,
            pool: None,
            trusted_config: false,
            server_file: false,
            sealed_params: None,
            caller_fields: Default::default(),
            request_digest: None,
            server_key: false,
            feed: None,
            pipeline_name_suffix: None,
            upstream_runs: Vec::new(),
        };

        let err = submit(state.clone(), req, admin_actor()).await.unwrap_err();
        assert!(
            matches!(err, ServeError::Conflict(_)),
            "expected Conflict, got {err:?}"
        );
        // The reservation taken before the claim must have been released by the guard.
        assert_eq!(state.registry().queued(), 0);
    }

    #[tokio::test]
    async fn a_malformed_clock_is_refused_at_submit() {
        let state = crate::serve::test_support::test_state();
        let req: SubmitRequest = serde_json::from_value(serde_json::json!({
            "config": "version: 1\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n",
            "clock": "2026-10-01"
        }))
        .unwrap();
        let err = submit(state.clone(), req, admin_actor()).await.unwrap_err();
        assert!(
            matches!(&err, ServeError::BadConfig(m) if m.contains("not RFC3339")),
            "{err:?}"
        );
        assert_eq!(state.registry().queued(), 0);
        let page = state.history().list(&Default::default()).await.unwrap();
        assert!(page.runs.is_empty(), "no run is recorded");
    }

    #[tokio::test]
    async fn cluster_submit_writes_pending_with_config_and_does_not_spawn() {
        use crate::serve::cluster::ClusterConfig;
        use crate::serve::config::{AuthMode, HistoryBackendSpec, ServeConfig};
        use crate::serve::history::RunHistory;
        use crate::serve::history::memory::MemoryHistory;
        use crate::serve::state::ServerState;
        use std::sync::Arc;
        use tokio_util::sync::CancellationToken;

        let mut cluster = ClusterConfig::disabled();
        cluster.enabled = true;
        let cfg = ServeConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            log_format: crate::cli::LogFormat::Text,
            auth: AuthMode::None,
            max_concurrent_runs: 4,
            max_queued_runs: 4,
            max_run_concurrency: 1024,
            run_log_level: None,
            http: Default::default(),
            callback_limits: Default::default(),
            refuse_trigger_loops: false,
            default_config_path: None,
            history: HistoryBackendSpec::Memory,
            cors_origins: vec![],
            body_limit_bytes: 1_048_576,
            shutdown_grace: Duration::from_secs(60),
            shutdown_inline_grace: Duration::from_secs(30),
            retain_terminal_runs: Duration::from_secs(60),
            idempotency_retention: Duration::from_secs(60),
            log_retention: std::time::Duration::from_secs(0),
            log_max_lines_per_run: 100_000,
            log_buffer: Default::default(),
            local_output_retention_days: 7,
            local_output_in_flight_grace: Duration::from_secs(60),
            preview: crate::serve::preview::PreviewConfig::default(),
            lease_ttl: Duration::from_secs(30),
            metrics_idle_timeout: None,
            probe_timeout: Duration::from_secs(10),
            env_file: None,
            no_env_file: false,
            log_level: "info".into(),
            ui_enabled: true,
            cluster,
            triggers_path: None,
            schedules: Default::default(),
            feeds: Default::default(),
            templates_sync_path: None,
            policy_path: None,
            policy_store: Default::default(),
            otel: None,
            callback_allow_hosts: Vec::new(),
            request_guard: Default::default(),
            require_approval: Vec::new(),
            approval_expiry: std::time::Duration::from_secs(86_400),
            vault: None,
            connect_providers_path: None,
            allow_subprocess_connectors: false,
            grafana_url: None,
            references: Default::default(),
        };
        let history = Arc::new(MemoryHistory::new(Duration::from_secs(60))) as Arc<dyn RunHistory>;
        let state = ServerState::new(
            &cfg,
            None,
            CancellationToken::new(),
            history,
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );

        let req = SubmitRequest {
            config: "version: 1\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n".into(),
            config_format: ConfigFormatWire::Yaml,
            name: Some("n".into()),
            labels: BTreeMap::new(),
            timeout_secs: Some(99),
            doctor_first: false,
            callback: None,
            idempotency_key: None,
            clock: None,
            concurrency: None,
            require_approval: false,
            reason: None,
            budget: None,
            approved_change: None,
            selection: None,
            depends_on: None,
            pool: None,
            trusted_config: false,
            server_file: false,
            sealed_params: None,
            caller_fields: Default::default(),
            request_digest: None,
            server_key: false,
            feed: None,
            pipeline_name_suffix: None,
            upstream_runs: Vec::new(),
        };
        let resp = submit(state.clone(), req, admin_actor()).await.unwrap();
        assert_eq!(resp.status, RunStatus::Pending);
        // No local queue slot was consumed (cluster runs don't queue locally).
        assert_eq!(state.registry().queued(), 0);
        let rec = state.history().get(&resp.run_id).await.unwrap().unwrap();
        assert_eq!(rec.status, RunStatus::Pending);
        assert!(rec.config_body.as_deref().unwrap().contains("version: 1"));
        assert_eq!(rec.timeout_secs, Some(99));
    }

    /// A `ServerState` backed by an in-memory history, for finalize tests.
    fn memory_state() -> crate::serve::state::ServerState {
        use crate::serve::config::{AuthMode, HistoryBackendSpec, ServeConfig};
        use crate::serve::history::RunHistory;
        use crate::serve::history::memory::MemoryHistory;
        use crate::serve::state::ServerState;
        use std::sync::Arc;
        use tokio_util::sync::CancellationToken;

        let cfg = ServeConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            log_format: crate::cli::LogFormat::Text,
            auth: AuthMode::None,
            max_concurrent_runs: 4,
            max_queued_runs: 4,
            max_run_concurrency: 1024,
            run_log_level: None,
            http: Default::default(),
            callback_limits: Default::default(),
            refuse_trigger_loops: false,
            default_config_path: None,
            history: HistoryBackendSpec::Memory,
            cors_origins: vec![],
            body_limit_bytes: 1_048_576,
            shutdown_grace: Duration::from_secs(60),
            shutdown_inline_grace: Duration::from_secs(30),
            retain_terminal_runs: Duration::from_secs(60),
            idempotency_retention: Duration::from_secs(60),
            log_retention: std::time::Duration::from_secs(0),
            log_max_lines_per_run: 100_000,
            log_buffer: Default::default(),
            local_output_retention_days: 7,
            local_output_in_flight_grace: Duration::from_secs(60),
            preview: crate::serve::preview::PreviewConfig::default(),
            lease_ttl: Duration::from_secs(30),
            metrics_idle_timeout: None,
            probe_timeout: Duration::from_secs(10),
            env_file: None,
            no_env_file: false,
            log_level: "info".into(),
            ui_enabled: true,
            cluster: crate::serve::cluster::ClusterConfig::disabled(),
            triggers_path: None,
            schedules: Default::default(),
            feeds: Default::default(),
            templates_sync_path: None,
            policy_path: None,
            policy_store: Default::default(),
            otel: None,
            callback_allow_hosts: Vec::new(),
            request_guard: Default::default(),
            require_approval: Vec::new(),
            approval_expiry: std::time::Duration::from_secs(86_400),
            vault: None,
            connect_providers_path: None,
            allow_subprocess_connectors: false,
            grafana_url: None,
            references: Default::default(),
        };
        let history = Arc::new(MemoryHistory::new(Duration::from_secs(60))) as Arc<dyn RunHistory>;
        ServerState::new(
            &cfg,
            None,
            CancellationToken::new(),
            history,
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        )
    }

    #[tokio::test]
    async fn finalize_never_writes_a_skeleton_for_a_record_it_cannot_find() {
        // With neither the run's own copy nor a stored record, nothing is
        // invented: a skeleton would wipe the run's name, labels and tenant
        // (#1050). The terminal status goes over a stored record only.
        let state = memory_state();
        let started = Utc::now();
        finalize(
            &state,
            None,
            "ghost",
            started,
            Terminal::Failed {
                reason: "boom".into(),
                records: 0,
                invs: Vec::new(),
            },
        )
        .await;
        assert!(state.history().get("ghost").await.unwrap().is_none());
        let mut rec = RunRecord::queued(
            "r2".into(),
            Some("nightly".into()),
            BTreeMap::from([("team".to_string(), "data".to_string())]),
            None,
            started,
        );
        rec.status = RunStatus::Running;
        state.history().upsert(&rec).await.unwrap();
        finalize(
            &state,
            None,
            "r2",
            started,
            Terminal::Failed {
                reason: "boom".into(),
                records: 0,
                invs: Vec::new(),
            },
        )
        .await;
        let got = state.history().get("r2").await.unwrap().unwrap();
        assert_eq!(got.status, RunStatus::Failed);
        assert_eq!(got.error.as_deref(), Some("boom"));
        assert!(got.finished_at.is_some());
        assert_eq!(got.name.as_deref(), Some("nightly"));
        assert_eq!(got.labels.get("team").map(String::as_str), Some("data"));
    }

    /// An invocation that wrote `id`, for the dataset-event tests below.
    fn wrote(row: &str, id: &str, records: u64) -> InvocationRecord {
        InvocationRecord {
            row_id: row.into(),
            parent_record_key: None,
            run_id: None,
            records_written: records as usize,
            duration_ms: 0,
            error: None,
            usage: None,
            batches: None,
            source_lag: None,
            rows: None,
            skipped: false,
            status: Some(crate::serve::history::InvocationStatus::Succeeded),
            feed_error: None,
            dataset: Some(DatasetWrite {
                dataset_id: id.into(),
                dataset_uri: format!("file://{id}"),
                records,
                quarantined: 0,
            }),
        }
    }

    fn server_scope() -> crate::serve::history::EventScope {
        crate::serve::history::EventScope {
            server: true,
            tenants: Vec::new(),
        }
    }

    /// Every finalize form carries the run's datasets to the history (#1184):
    /// the run's own record, the status-only write for a record that cannot be
    /// found, and the status write a record falls back to after the backend
    /// keeps refusing it.
    #[tokio::test]
    async fn every_finalize_form_carries_the_runs_datasets() {
        let state = memory_state();
        let started = Utc::now();
        let ids = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        // The run's own record.
        let mut own = RunRecord::queued("own".into(), None, BTreeMap::new(), None, started);
        own.status = RunStatus::Running;
        state.history().upsert(&own).await.unwrap();
        finalize(
            &state,
            Some(own),
            "own",
            started,
            Terminal::Completed {
                records: 3,
                invs: vec![wrote("r", "a", 3)],
            },
        )
        .await;
        // No copy of the record: the status-only write still has them.
        let mut stored = RunRecord::queued("bare".into(), None, BTreeMap::new(), None, started);
        stored.status = RunStatus::Running;
        state.history().upsert(&stored).await.unwrap();
        finalize(
            &state,
            None,
            "bare",
            started,
            Terminal::Failed {
                reason: "boom".into(),
                records: 4,
                invs: vec![wrote("r", "b", 4)],
            },
        )
        .await;
        // A held record that is refused for good falls back to its status
        // alone, and keeps the datasets.
        let mut held = RunRecord::queued("held".into(), None, BTreeMap::new(), None, started);
        held.status = RunStatus::Running;
        state.history().upsert(&held).await.unwrap();
        held.status = RunStatus::Completed;
        held.finished_at = Some(Utc::now());
        held.invocations = vec![wrote("r", "c", 5)];
        state.queue_finalize(PendingFinalize::Run {
            rec: Box::new(held),
            reason: "ok",
            failures: FINALIZE_ATTEMPTS,
        });
        assert_eq!(retry_pending_finalize(&state).await, 1);

        let events = state
            .history()
            .dataset_events_after(&ids, &server_scope(), 0, 10)
            .await
            .unwrap();
        let got: Vec<(&str, &str, u64, RunStatus)> = events
            .iter()
            .map(|e| {
                (
                    e.run_id.as_str(),
                    e.dataset_id.as_str(),
                    e.records,
                    e.run_status,
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                ("own", "a", 3, RunStatus::Completed),
                ("bare", "b", 4, RunStatus::Failed),
                ("held", "c", 5, RunStatus::Completed),
            ]
        );
    }

    /// A terminal's datasets come from its invocations, whichever way it ended,
    /// and a hand-back has none.
    #[test]
    fn a_terminal_names_the_datasets_of_its_invocations() {
        let invs = vec![wrote("r", "a", 2), wrote("s", "a", 3)];
        for t in [
            Terminal::Completed {
                records: 5,
                invs: invs.clone(),
            },
            Terminal::Failed {
                reason: "x".into(),
                records: 5,
                invs: invs.clone(),
            },
            Terminal::Timeout {
                secs: 1,
                records: 5,
                invs: invs.clone(),
            },
            Terminal::Cancelled {
                records: 5,
                invs: invs.clone(),
            },
            Terminal::ShutdownFailed {
                records: 5,
                invs: invs.clone(),
            },
        ] {
            let d = t.datasets();
            assert_eq!(d.len(), 1);
            assert_eq!((d[0].dataset_id.as_str(), d[0].records), ("a", 5));
        }
        assert!(
            Terminal::HandBack { reason: "x".into() }
                .datasets()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn finalize_preserves_metadata_of_existing_record() {
        // The happy path still read-modify-writes, preserving name/labels/key.
        let state = memory_state();
        let started = Utc::now();
        let mut rec = RunRecord::queued(
            "r1".into(),
            Some("nightly".into()),
            BTreeMap::new(),
            Some("idem-k".into()),
            started,
        );
        rec.status = RunStatus::Running;
        rec.started_at = Some(started);
        state.history().upsert(&rec).await.unwrap();

        finalize(
            &state,
            Some(rec.clone()),
            "r1",
            started,
            Terminal::Completed {
                records: 5,
                invs: Vec::new(),
            },
        )
        .await;
        let got = state.history().get("r1").await.unwrap().unwrap();
        assert_eq!(got.status, RunStatus::Completed);
        assert_eq!(got.records_written, 5);
        assert_eq!(got.name.as_deref(), Some("nightly"));
        assert_eq!(got.idempotency_key.as_deref(), Some("idem-k"));
    }

    #[cfg(feature = "serve")]
    #[tokio::test]
    async fn cluster_submit_503s_when_history_degraded() {
        // #197 spec §9: a degraded backend can't coordinate a cluster, so submit
        // must fail closed with 503 rather than orphan a never-claimable Pending run.
        use crate::serve::cluster::ClusterConfig;
        use crate::serve::config::{AuthMode, HistoryBackendSpec, ServeConfig};
        use crate::serve::history::RunHistory;
        use crate::serve::history::fallback::FallbackHistory;
        use crate::serve::state::ServerState;
        use std::sync::Arc;
        use tokio_util::sync::CancellationToken;

        let mut cluster = ClusterConfig::disabled();
        cluster.enabled = true;
        let cfg = ServeConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            log_format: crate::cli::LogFormat::Text,
            auth: AuthMode::None,
            max_concurrent_runs: 4,
            max_queued_runs: 4,
            max_run_concurrency: 1024,
            run_log_level: None,
            http: Default::default(),
            callback_limits: Default::default(),
            refuse_trigger_loops: false,
            default_config_path: None,
            history: HistoryBackendSpec::Memory,
            cors_origins: vec![],
            body_limit_bytes: 1_048_576,
            shutdown_grace: Duration::from_secs(60),
            shutdown_inline_grace: Duration::from_secs(30),
            retain_terminal_runs: Duration::from_secs(60),
            idempotency_retention: Duration::from_secs(60),
            log_retention: std::time::Duration::from_secs(0),
            log_max_lines_per_run: 100_000,
            log_buffer: Default::default(),
            local_output_retention_days: 7,
            local_output_in_flight_grace: Duration::from_secs(60),
            preview: crate::serve::preview::PreviewConfig::default(),
            lease_ttl: Duration::from_secs(30),
            metrics_idle_timeout: None,
            probe_timeout: Duration::from_secs(10),
            env_file: None,
            no_env_file: false,
            log_level: "info".into(),
            ui_enabled: true,
            cluster,
            triggers_path: None,
            schedules: Default::default(),
            feeds: Default::default(),
            templates_sync_path: None,
            policy_path: None,
            policy_store: Default::default(),
            otel: None,
            callback_allow_hosts: Vec::new(),
            request_guard: Default::default(),
            require_approval: Vec::new(),
            approval_expiry: std::time::Duration::from_secs(86_400),
            vault: None,
            connect_providers_path: None,
            allow_subprocess_connectors: false,
            grafana_url: None,
            references: Default::default(),
        };
        // A backend that is degraded from startup (primary unreachable).
        let history = Arc::new(FallbackHistory::degraded_at_startup(
            Duration::from_secs(60),
            "test",
        )) as Arc<dyn RunHistory>;
        assert!(history.degraded());
        let state = ServerState::new(
            &cfg,
            None,
            CancellationToken::new(),
            history,
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        let req = SubmitRequest {
            config: "version: 1\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n".into(),
            config_format: ConfigFormatWire::Yaml,
            name: None,
            labels: BTreeMap::new(),
            timeout_secs: None,
            doctor_first: false,
            callback: None,
            idempotency_key: None,
            clock: None,
            concurrency: None,
            require_approval: false,
            reason: None,
            budget: None,
            approved_change: None,
            selection: None,
            depends_on: None,
            pool: None,
            trusted_config: false,
            server_file: false,
            sealed_params: None,
            caller_fields: Default::default(),
            request_digest: None,
            server_key: false,
            feed: None,
            pipeline_name_suffix: None,
            upstream_runs: Vec::new(),
        };
        let err = submit(state.clone(), req, admin_actor()).await.unwrap_err();
        assert!(
            matches!(err, ServeError::Unavailable(_)),
            "expected 503 Unavailable, got {err:?}"
        );
        // The queue reservation must have been released (no leak).
        assert_eq!(state.registry().queued(), 0);
    }

    // ── Mode B coverage: coordinator / parent finalize / shard execution ─────
    // SQLite-backed so the shard RunHistory methods are live (the memory backend
    // is inert for shards). No Docker: the S3 source builds offline and its
    // enumerate_shards is pure (hash-modulo); csv→jsonl runs entirely on temp
    // files.
    #[cfg(feature = "serve")]
    mod shards {
        use super::*;
        use crate::serve::config::{AuthMode, HistoryBackendSpec, ServeConfig};
        use crate::serve::history::RunHistory;
        use crate::serve::history::sqlite::SqliteHistory;
        use crate::serve::load::ConfigFormat;
        use crate::serve::state::ServerState;
        use faucet_core::ShardSpec;
        use std::collections::BTreeMap;
        use std::sync::Arc;
        use tokio_util::sync::CancellationToken;

        async fn sqlite_state(dir: &std::path::Path) -> ServerState {
            sqlite_state_with(dir, crate::serve::cluster::ClusterConfig::disabled()).await
        }

        async fn sqlite_state_with(
            dir: &std::path::Path,
            cluster: crate::serve::cluster::ClusterConfig,
        ) -> ServerState {
            sqlite_state_slots(dir, cluster, 4).await
        }

        async fn sqlite_state_slots(
            dir: &std::path::Path,
            cluster: crate::serve::cluster::ClusterConfig,
            slots: usize,
        ) -> ServerState {
            let url = format!("sqlite://{}/h.db", dir.display());
            let history = Arc::new(
                SqliteHistory::connect(
                    &url,
                    Duration::from_secs(300),
                    Duration::from_secs(300),
                    "inst-test".into(),
                )
                .await
                .expect("sqlite history"),
            ) as Arc<dyn RunHistory>;
            let cfg = ServeConfig {
                listen: "127.0.0.1:0".parse().unwrap(),
                log_format: crate::cli::LogFormat::Text,
                auth: AuthMode::None,
                max_concurrent_runs: slots,
                max_queued_runs: 4,
                max_run_concurrency: 1024,
                run_log_level: None,
                http: Default::default(),
                callback_limits: Default::default(),
                refuse_trigger_loops: false,
                default_config_path: None,
                history: HistoryBackendSpec::Memory,
                cors_origins: vec![],
                body_limit_bytes: 1_048_576,
                shutdown_grace: Duration::from_secs(60),
                shutdown_inline_grace: Duration::from_secs(30),
                retain_terminal_runs: Duration::from_secs(60),
                idempotency_retention: Duration::from_secs(60),
                log_retention: std::time::Duration::from_secs(0),
                log_max_lines_per_run: 100_000,
                log_buffer: Default::default(),
                local_output_retention_days: 7,
                local_output_in_flight_grace: Duration::from_secs(60),
                preview: crate::serve::preview::PreviewConfig::default(),
                lease_ttl: Duration::from_secs(30),
                metrics_idle_timeout: None,
                probe_timeout: Duration::from_secs(10),
                env_file: None,
                no_env_file: false,
                log_level: "info".into(),
                ui_enabled: true,
                cluster,
                triggers_path: None,
                schedules: Default::default(),
                feeds: Default::default(),
                templates_sync_path: None,
                policy_path: None,
                policy_store: Default::default(),
                otel: None,
                callback_allow_hosts: Vec::new(),
                request_guard: Default::default(),
                require_approval: Vec::new(),
                approval_expiry: std::time::Duration::from_secs(86_400),
                vault: None,
                connect_providers_path: None,
                allow_subprocess_connectors: false,
                grafana_url: None,
                references: Default::default(),
            };
            ServerState::new(
                &cfg,
                None,
                CancellationToken::new(),
                history,
                crate::serve::logs::LogHub::new(),
                None,
                #[cfg(feature = "triggers")]
                crate::serve::triggers::health::TriggersHandle::empty(),
            )
        }

        async fn loaded(yaml: &str) -> LoadedSubmission {
            crate::serve::load::load_submission(
                yaml,
                ConfigFormat::Yaml,
                None,
                None,
                BodyOrigin::Trusted,
            )
            .await
            .expect("load submission")
        }

        /// The claim this instance holds on a running shard.
        async fn claim_of(state: &ServerState, run: &str, shard: &str) -> ClaimToken {
            state
                .history()
                .claims_held()
                .await
                .unwrap()
                .into_iter()
                .find(|h| h.key == format!("{run}::{shard}"))
                .expect("the shard is claimed by this instance")
                .claim
        }

        /// R24: a claim the history holds for this instance with no execution
        /// registered (its response was lost) is released without an attempt
        /// bump; a registered one, one whose result is queued, and a pass in
        /// progress are left alone.
        #[tokio::test]
        async fn a_held_claim_with_no_execution_is_released() {
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            let state = sqlite_state_with(dir.path(), cluster).await;
            for id in ["orphan", "live", "queued"] {
                let mut r = RunRecord::queued(id.into(), None, BTreeMap::new(), None, Utc::now());
                r.status = RunStatus::Pending;
                r.config_body = Some("version: 1".into());
                state.history().upsert(&r).await.unwrap();
            }
            let claimed = state
                .history()
                .claim_pending(10, &crate::serve::pools::default_only())
                .await
                .unwrap();
            assert_eq!(claimed.len(), 3);
            let by = |id: &str| claimed.iter().find(|r| r.run_id == id).unwrap().clone();
            let live = by("live");
            state.registry().register_run_claimed(
                "live".into(),
                CancellationToken::new(),
                None,
                live.claim.as_ref().unwrap(),
            );
            state.queue_finalize(PendingFinalize::Run {
                rec: Box::new(by("queued")),
                reason: "ok",
                failures: 0,
            });

            // A pass in progress: skipped.
            let pass = state.finalize_pass().lock().await;
            assert_eq!(
                crate::serve::cluster::reconcile_held(&state, false).await,
                0
            );
            drop(pass);

            assert_eq!(
                crate::serve::cluster::reconcile_held(&state, false).await,
                1
            );
            let get = async |id: &str| state.history().get(id).await.unwrap().unwrap();
            let orphan = get("orphan").await;
            assert_eq!((orphan.status, orphan.attempt), (RunStatus::Pending, 0));
            assert_eq!(get("live").await.status, RunStatus::Running);
            assert_eq!(get("queued").await.status, RunStatus::Running);
            // It is claimable again, once.
            let again = state
                .history()
                .claim_pending(10, &crate::serve::pools::default_only())
                .await
                .unwrap();
            assert_eq!(again.len(), 1);
        }

        /// The same release for a shard: a shard claim held with no execution
        /// goes back to pending through the shard fence.
        #[tokio::test]
        async fn a_held_shard_claim_with_no_execution_is_released() {
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            let state = sqlite_state_with(dir.path(), cluster).await;
            seed_run(&state, "r", RunStatus::Sharded).await;
            state
                .history()
                .insert_shards(
                    "r",
                    &[ShardInsert {
                        shard_id: "0".into(),
                        descriptor: serde_json::json!({}),
                        size_estimate: None,
                    }],
                )
                .await
                .unwrap();
            let claimed = state
                .history()
                .claim_shards(1, &crate::serve::pools::default_only())
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1);
            let p = state.history().shard_progress("r").await.unwrap();
            assert_eq!((p.running, p.pending), (1, 0), "{p:?}");
            assert_eq!(
                crate::serve::cluster::reconcile_held(&state, false).await,
                1
            );
            let p = state.history().shard_progress("r").await.unwrap();
            assert_eq!((p.running, p.pending), (0, 1), "{p:?}");
        }

        /// R28: with one execution slot, a backlog of shards is claimed one
        /// at a time, however many polls pass while it reloads.
        #[tokio::test]
        async fn claimed_shards_are_bounded_by_the_execution_slots() {
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            cluster.poll = Duration::from_millis(20);
            let state = sqlite_state_slots(dir.path(), cluster, 1).await;
            let mut run = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            run.status = RunStatus::Sharded;
            run.config_body = Some(UNREADABLE.into());
            state.history().upsert(&run).await.unwrap();
            let shards: Vec<ShardInsert> = (0..5)
                .map(|i| ShardInsert {
                    shard_id: i.to_string(),
                    descriptor: serde_json::json!({}),
                    size_estimate: None,
                })
                .collect();
            state.history().insert_shards("r", &shards).await.unwrap();
            let stop = CancellationToken::new();
            let looping = tokio::spawn(crate::serve::cluster::claim_loop(
                state.clone(),
                stop.clone(),
            ));
            tokio::time::sleep(Duration::from_millis(600)).await;
            let p = state.history().shard_progress("r").await.unwrap();
            assert_eq!((p.running, p.pending), (1, 4), "{p:?}");
            stop.cancel();
            state.shutdown_token().cancel();
            let _ = looping.await;
        }

        /// A run's stored record, or a queued one when it was never stored.
        async fn stored(state: &ServerState, run_id: &str) -> RunRecord {
            match state.history().get(run_id).await.unwrap() {
                Some(rec) => rec,
                None => RunRecord::queued(run_id.into(), None, BTreeMap::new(), None, Utc::now()),
            }
        }

        async fn seed_run(state: &ServerState, run_id: &str, status: RunStatus) {
            let mut rec = RunRecord::queued(run_id.into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = status;
            rec.config_body = Some("version: 1".into());
            state.history().upsert(&rec).await.expect("seed run");
        }

        /// Sharding a claimed run waits out an unreachable history exactly
        /// like re-loading its config: a cancel cancels it, a shutdown hands
        /// it back, and its own timeout times it out.
        #[tokio::test]
        async fn sharding_waits_out_the_history_like_a_reload() {
            let history = Arc::new(crate::serve::test_support::Flaky {
                inner: Arc::new(crate::serve::history::memory::MemoryHistory::new(
                    Duration::from_secs(60),
                )),
                down: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                writes_down: Default::default(),
            });
            let state = ServerState::new(
                &crate::serve::test_support::test_config(),
                None,
                CancellationToken::new(),
                history,
                crate::serve::logs::LogHub::new(),
                None,
                #[cfg(feature = "triggers")]
                crate::serve::triggers::health::TriggersHandle::empty(),
            );
            let l = loaded(
                "version: 1\npipeline:\n  \
                 source: { type: s3, config: { bucket: my-bucket, prefix: null, \
                 region: null, endpoint_url: null, file_format: json_lines, \
                 max_objects: null, concurrency: 10 } }\n  \
                 sink: { type: stdout, config: {} }\n",
            )
            .await;
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.timeout_secs = Some(30);
            let cancel = CancellationToken::new();
            cancel.cancel();
            let r = shard_with_retry(
                &state,
                &rec,
                &l,
                4,
                &cancel,
                None,
                tokio::time::Instant::now() + Duration::from_secs(3600),
            )
            .await;
            assert!(matches!(r, Err(Terminal::Cancelled { .. })), "cancelled");
            let r = shard_with_retry(
                &state,
                &rec,
                &l,
                4,
                &CancellationToken::new(),
                Some(tokio::time::Instant::now()),
                tokio::time::Instant::now() + Duration::from_secs(3600),
            )
            .await;
            assert!(
                matches!(r, Err(Terminal::Timeout { secs: 30, .. })),
                "timed out"
            );
            state.shutdown_token().cancel();
            let r = shard_with_retry(
                &state,
                &rec,
                &l,
                4,
                &CancellationToken::new(),
                None,
                tokio::time::Instant::now() + Duration::from_secs(3600),
            )
            .await;
            assert!(
                matches!(r, Err(Terminal::ShutdownFailed { .. })),
                "handed back on shutdown"
            );
        }

        #[tokio::test]
        async fn coordinate_matrix_run_is_not_shardable() {
            // A matrix expands to >1 node → not shardable → Ok(false), no build.
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            let l = loaded(
                "version: 1\nname: m\nmatrix:\n  - id: a\n  - id: b\npipeline:\n  \
                 source: { type: rest, config: { url: \"http://localhost/x\" } }\n  \
                 sink: { type: stdout, config: {} }\n",
            )
            .await;
            assert_eq!(
                coordinate_sharded_run(
                    &state,
                    &stored(&state, "r").await,
                    &l,
                    4,
                    &CancellationToken::new()
                )
                .await
                .unwrap(),
                Coordinated::Whole
            );
        }

        #[tokio::test]
        async fn coordinate_non_shardable_source_runs_whole() {
            // A csv source is not shardable → Ok(false) (built offline).
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            let input = dir.path().join("in.csv");
            std::fs::write(&input, "id\n1\n").unwrap();
            let l = loaded(&format!(
                "version: 1\npipeline:\n  \
                 source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  \
                 sink: {{ type: stdout, config: {{}} }}\n",
                input.display()
            ))
            .await;
            assert_eq!(
                coordinate_sharded_run(
                    &state,
                    &stored(&state, "r").await,
                    &l,
                    4,
                    &CancellationToken::new()
                )
                .await
                .unwrap(),
                Coordinated::Whole
            );
        }

        #[tokio::test]
        async fn coordinate_s3_source_inserts_shards_and_marks_sharded() {
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            seed_run(&state, "r", RunStatus::Running).await;
            let l = loaded(
                "version: 1\npipeline:\n  \
                 source: { type: s3, config: { bucket: my-bucket, prefix: null, \
                 region: null, endpoint_url: null, file_format: json_lines, \
                 max_objects: null, concurrency: 10 } }\n  \
                 sink: { type: stdout, config: {} }\n",
            )
            .await;
            assert_eq!(
                coordinate_sharded_run(
                    &state,
                    &stored(&state, "r").await,
                    &l,
                    4,
                    &CancellationToken::new()
                )
                .await
                .unwrap(),
                Coordinated::Sharded
            );
            // 4 shards inserted; parent flipped to Sharded.
            let prog = state.history().shard_progress("r").await.unwrap();
            assert_eq!(prog.total, 4);
            assert_eq!(prog.pending, 4);
            assert_eq!(
                state.history().get("r").await.unwrap().unwrap().status,
                RunStatus::Sharded
            );
        }

        /// A sqlite source split on its key, over a table of ten rows.
        #[cfg(feature = "source-sqlite")]
        async fn sharded_sqlite(dir: &std::path::Path) -> LoadedSubmission {
            use sqlx::Connection as _;
            let db = dir.join("src.db");
            let mut conn =
                sqlx::SqliteConnection::connect(&format!("sqlite:{}?mode=rwc", db.display()))
                    .await
                    .unwrap();
            sqlx::query("CREATE TABLE t (id INTEGER PRIMARY KEY)")
                .execute(&mut conn)
                .await
                .unwrap();
            for i in 1..=10 {
                sqlx::query("INSERT INTO t VALUES (?)")
                    .bind(i)
                    .execute(&mut conn)
                    .await
                    .unwrap();
            }
            loaded(&format!(
                "version: 1\npipeline:\n  \
                 source: {{ type: sqlite, config: {{ database_url: \"sqlite:{}\", \
                 query: \"SELECT id FROM t\", shard: {{ key: id }} }} }}\n  \
                 sink: {{ type: stdout, config: {{}} }}\n",
                db.display()
            ))
            .await
        }

        /// The split is fenced: a run whose cancel was requested, or that
        /// another replica holds, gets no shard rows, and a cancel seen before
        /// the split stops it without a write.
        #[cfg(feature = "source-sqlite")]
        #[tokio::test]
        async fn a_split_writes_nothing_for_a_cancelled_or_lost_run() {
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            let l = sharded_sqlite(dir.path()).await;

            seed_run(&state, "flagged", RunStatus::Running).await;
            state.history().request_cancel("flagged").await.unwrap();
            assert_eq!(
                coordinate_sharded_run(
                    &state,
                    &stored(&state, "flagged").await,
                    &l,
                    2,
                    &CancellationToken::new()
                )
                .await
                .unwrap(),
                Coordinated::Cancelled
            );
            assert_eq!(
                state
                    .history()
                    .shard_progress("flagged")
                    .await
                    .unwrap()
                    .total,
                0
            );
            assert_eq!(
                state
                    .history()
                    .get("flagged")
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                RunStatus::Running
            );

            let peer = SqliteHistory::connect(
                &format!("sqlite://{}/h.db", dir.path().display()),
                Duration::from_secs(300),
                Duration::from_secs(300),
                "inst-peer".into(),
            )
            .await
            .unwrap();
            let mut held =
                RunRecord::queued("held".into(), None, BTreeMap::new(), None, Utc::now());
            held.status = RunStatus::Running;
            peer.upsert(&held).await.unwrap();
            assert_eq!(
                coordinate_sharded_run(
                    &state,
                    &stored(&state, "held").await,
                    &l,
                    2,
                    &CancellationToken::new()
                )
                .await
                .unwrap(),
                Coordinated::Lost
            );
            assert_eq!(
                state.history().shard_progress("held").await.unwrap().total,
                0
            );

            seed_run(&state, "mine", RunStatus::Running).await;
            let cancel = CancellationToken::new();
            cancel.cancel();
            assert_eq!(
                coordinate_sharded_run(&state, &stored(&state, "mine").await, &l, 2, &cancel)
                    .await
                    .unwrap(),
                Coordinated::Cancelled
            );
            let rec = state.history().get("mine").await.unwrap().unwrap();
            let r = shard_with_retry(
                &state,
                &rec,
                &l,
                2,
                &cancel,
                None,
                tokio::time::Instant::now() + Duration::from_secs(3600),
            )
            .await;
            assert!(matches!(r, Err(Terminal::Cancelled { .. })));
            assert_eq!(
                state.history().shard_progress("mine").await.unwrap().total,
                0
            );

            let r = shard_with_retry(
                &state,
                &rec,
                &l,
                2,
                &CancellationToken::new(),
                None,
                tokio::time::Instant::now() + Duration::from_secs(3600),
            )
            .await;
            assert!(matches!(r, Ok(true)));
            assert_eq!(
                state.history().shard_progress("mine").await.unwrap().total,
                2
            );
            assert_eq!(
                state.history().get("mine").await.unwrap().unwrap().status,
                RunStatus::Sharded
            );
            assert_eq!(
                coordinate_sharded_run(
                    &state,
                    &stored(&state, "mine").await,
                    &l,
                    2,
                    &CancellationToken::new()
                )
                .await
                .unwrap(),
                Coordinated::Sharded,
                "a split this instance already made is not split again"
            );
            assert_eq!(
                state.history().shard_progress("mine").await.unwrap().total,
                2
            );
        }

        #[tokio::test]
        async fn at_least_once_risky_sinks_flags_append_cluster_and_shard() {
            // F26/F39: a clustered or sharded run with an append-mode sink is
            // at-least-once → flagged. Neither flag → not flagged.
            let append = loaded(
                "version: 1\npipeline:\n  \
                 source: { type: rest, config: { url: \"http://localhost/x\" } }\n  \
                 sink: { type: stdout, config: {} }\n",
            )
            .await;
            // Not clustered, not sharded → no warning.
            assert!(at_least_once_risky_sinks(&append, false, false).is_empty());
            // Clustered append → flagged.
            assert_eq!(
                at_least_once_risky_sinks(&append, true, false),
                vec!["stdout"]
            );
            // Sharded append → flagged.
            assert_eq!(
                at_least_once_risky_sinks(&append, false, true),
                vec!["stdout"]
            );
        }

        #[tokio::test]
        async fn at_least_once_risky_sinks_safe_for_upsert_and_exactly_once() {
            // Upsert sink → keyed re-writes are idempotent → not flagged.
            let upsert = loaded(
                "version: 1\npipeline:\n  \
                 source: { type: postgres, config: { connection_url: \"postgres://x\", \
                 query: \"select 1\" } }\n  \
                 sink: { type: postgres, config: { connection_url: \"postgres://y\", \
                 table_name: t, column_mapping: auto_map, write_mode: upsert, key: [id] } }\n",
            )
            .await;
            assert!(at_least_once_risky_sinks(&upsert, true, true).is_empty());

            // exactly_once delivery → not flagged even with an append sink.
            let eo = loaded(
                "version: 1\ndelivery: exactly_once\npipeline:\n  \
                 source: { type: postgres-cdc, config: {} }\n  \
                 sink: { type: sqlite, config: {} }\n  \
                 state: { type: file, config: { path: \"/tmp/x.json\" } }\n",
            )
            .await;
            assert!(at_least_once_risky_sinks(&eo, true, false).is_empty());
        }

        async fn seed_sharded_with_shards(state: &ServerState, run_id: &str, n: usize) {
            use crate::serve::history::ShardInsert;
            seed_run(state, run_id, RunStatus::Sharded).await;
            let shards: Vec<ShardInsert> = (0..n)
                .map(|i| ShardInsert {
                    shard_id: i.to_string(),
                    descriptor: serde_json::json!({ "i": i }),
                    size_estimate: None,
                })
                .collect();
            state
                .history()
                .insert_shards(run_id, &shards)
                .await
                .unwrap();
            // Claim them so they are 'running' and finalizable by this instance.
            let claimed = state
                .history()
                .claim_shards(n, &crate::serve::pools::default_only())
                .await
                .unwrap();
            assert_eq!(claimed.len(), n);
        }

        #[tokio::test]
        async fn maybe_finalize_parent_completes_when_all_shards_succeed() {
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            seed_sharded_with_shards(&state, "r", 3).await;
            for i in 0..3 {
                state
                    .history()
                    .finalize_shard(
                        "r",
                        &i.to_string(),
                        crate::serve::history::ShardOutcome::Completed,
                        Fence::Claimed(&claim_of(&state, "r", &i.to_string()).await),
                    )
                    .await
                    .unwrap();
            }
            maybe_finalize_parent(&state, "r").await;
            assert_eq!(
                state.history().get("r").await.unwrap().unwrap().status,
                RunStatus::Completed
            );
        }

        #[tokio::test]
        async fn maybe_finalize_parent_fails_when_a_shard_fails() {
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            seed_sharded_with_shards(&state, "r", 2).await;
            state
                .history()
                .finalize_shard(
                    "r",
                    "0",
                    crate::serve::history::ShardOutcome::Completed,
                    Fence::Claimed(&claim_of(&state, "r", "0").await),
                )
                .await
                .unwrap();
            state
                .history()
                .finalize_shard(
                    "r",
                    "1",
                    crate::serve::history::ShardOutcome::Failed,
                    Fence::Claimed(&claim_of(&state, "r", "1").await),
                )
                .await
                .unwrap();
            maybe_finalize_parent(&state, "r").await;
            assert_eq!(
                state.history().get("r").await.unwrap().unwrap().status,
                RunStatus::Failed
            );
        }

        #[tokio::test]
        async fn maybe_finalize_parent_keeps_sharded_until_all_terminal() {
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            seed_sharded_with_shards(&state, "r", 2).await;
            // Only one shard finalized → run stays Sharded.
            state
                .history()
                .finalize_shard(
                    "r",
                    "0",
                    crate::serve::history::ShardOutcome::Completed,
                    Fence::Claimed(&claim_of(&state, "r", "0").await),
                )
                .await
                .unwrap();
            maybe_finalize_parent(&state, "r").await;
            assert_eq!(
                state.history().get("r").await.unwrap().unwrap().status,
                RunStatus::Sharded
            );
        }

        #[tokio::test]
        async fn finalize_sharded_parent_is_status_fenced_and_idempotent() {
            // F45: the status-fenced finalize transitions the parent exactly
            // once. A concurrent second finalize (e.g. two shards finishing on
            // two instances) is a no-op, and a non-Sharded run is never touched.
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            seed_sharded_with_shards(&state, "r", 2).await;

            let first = state
                .history()
                .finalize_sharded_parent("r", RunStatus::Completed, Utc::now(), None)
                .await
                .unwrap();
            assert!(first, "first finalize wins");
            assert_eq!(
                state.history().get("r").await.unwrap().unwrap().status,
                RunStatus::Completed
            );

            // Second finalize sees a non-Sharded parent → no-op, status unchanged.
            let second = state
                .history()
                .finalize_sharded_parent("r", RunStatus::Failed, Utc::now(), Some("late".into()))
                .await
                .unwrap();
            assert!(!second, "second finalize is a no-op");
            let r = state.history().get("r").await.unwrap().unwrap();
            assert_eq!(r.status, RunStatus::Completed, "status not overwritten");
            assert!(r.error.is_none(), "late error must not be stamped");

            // An unknown / never-sharded run id is not finalized.
            let missing = state
                .history()
                .finalize_sharded_parent("does-not-exist", RunStatus::Completed, Utc::now(), None)
                .await
                .unwrap();
            assert!(!missing);
        }

        #[tokio::test]
        async fn execute_shard_runs_a_csv_to_jsonl_shard() {
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            let input = dir.path().join("in.csv");
            std::fs::write(&input, "id,name\n1,alice\n2,bob\n").unwrap();
            let output = dir.path().join("out.jsonl");
            let yaml = format!(
                "version: 1\npipeline:\n  \
                 source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  \
                 sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\n",
                input.display(),
                output.display()
            );
            let l = loaded(&yaml).await;
            // The whole-dataset shard is a no-op for the (non-shardable) csv source,
            // exercising the apply_shard call + per-shard state-key path end-to-end.
            let ok = execute_shard(
                &state,
                &crate::runtime::Principal::local(),
                l,
                "r",
                "0",
                ShardSpec::whole(),
                CancellationToken::new(),
                None,
                None,
                None,
                Utc::now(),
                None,
            )
            .await
            .0
            .outcome;
            assert_eq!(
                ok,
                ShardOutcome::Completed,
                "csv→jsonl shard should complete"
            );
            let written = std::fs::read_to_string(&output).unwrap();
            assert_eq!(written.lines().count(), 2, "both rows written");
            assert!(written.contains("alice") && written.contains("bob"));
        }

        #[tokio::test]
        async fn resume_claimed_shard_executes_and_finalizes_parent() {
            // End-to-end per-shard entry point: claim a shard whose run is a
            // csv→jsonl pipeline, dispatch it, and confirm the shard runs, is
            // finalized, and the parent run flips to Completed.
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            let input = dir.path().join("in.csv");
            std::fs::write(&input, "id,name\n1,alice\n").unwrap();
            let output = dir.path().join("out.jsonl");
            let yaml = format!(
                "version: 1\npipeline:\n  \
                 source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  \
                 sink: {{ type: jsonl, config: {{ path: \"{}\" }} }}\n",
                input.display(),
                output.display()
            );
            // Seed the parent Sharded run carrying the pipeline config, + one shard.
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Sharded;
            rec.config_body = Some(yaml);
            state.history().upsert(&rec).await.unwrap();
            use crate::serve::history::ShardInsert;
            state
                .history()
                .insert_shards(
                    "r",
                    &[ShardInsert {
                        shard_id: "0".into(),
                        descriptor: serde_json::Value::Null,
                        size_estimate: None,
                    }],
                )
                .await
                .unwrap();
            let claimed = state
                .history()
                .claim_shards(1, &crate::serve::pools::default_only())
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1);

            resume_claimed_shard(state.clone(), claimed.into_iter().next().unwrap(), None);

            // Poll until the parent run reaches a terminal state (the spawned
            // task runs the shard, finalizes it, then finalizes the parent).
            let mut status = RunStatus::Sharded;
            for _ in 0..100 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                status = state.history().get("r").await.unwrap().unwrap().status;
                if status.is_terminal() {
                    break;
                }
            }
            assert_eq!(status, RunStatus::Completed, "shard ran → parent completed");
            assert!(output.exists(), "shard wrote its output");
        }

        /// PR #1194 review (D-3): every claimed shard reopens its run's log
        /// buffer, so a shard claimed after an earlier shard of the same run
        /// finished on this instance (which closed the run's logs) logs
        /// normally again.
        #[tokio::test]
        async fn every_claimed_shard_reopens_its_runs_log_buffer() {
            use crate::serve::history::ShardInsert;
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            let input = dir.path().join("in.csv");
            std::fs::write(&input, "id,name\n1,alice\n").unwrap();
            let yaml = format!(
                "version: 1\npipeline:\n  \
                 source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  \
                 sink: {{ type: jsonl, config: {{ path: \"{}\", append: true }} }}\n",
                input.display(),
                dir.path().join("out.jsonl").display()
            );
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Sharded;
            rec.config_body = Some(yaml);
            state.history().upsert(&rec).await.unwrap();
            let shard = |id: &str| ShardInsert {
                shard_id: id.into(),
                descriptor: serde_json::Value::Null,
                size_estimate: None,
            };
            state
                .history()
                .insert_shards("r", &[shard("0"), shard("1")])
                .await
                .unwrap();
            for expected_opens in [1, 2] {
                let claimed = state
                    .history()
                    .claim_shards(1, &crate::serve::pools::default_only())
                    .await
                    .unwrap();
                assert_eq!(claimed.len(), 1);
                resume_claimed_shard(state.clone(), claimed.into_iter().next().unwrap(), None);
                for _ in 0..200 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    if state.log_hub().opens() >= expected_opens
                        && !state.registry().has_run_shards("r")
                    {
                        break;
                    }
                }
                assert_eq!(state.log_hub().opens(), expected_opens);
            }
        }

        #[cfg(feature = "source-webhook")]
        fn waiting_yaml(dir: &std::path::Path) -> String {
            format!(
                "version: 1\npipeline:\n  \
                 source: {{ type: webhook, config: {{ listen_addr: \"127.0.0.1:0\", timeout_secs: 60 }} }}\n  \
                 sink: {{ type: jsonl, config: {{ path: \"{}\", append: true }} }}\n",
                dir.join("out.jsonl").display()
            )
        }

        #[cfg(feature = "source-webhook")]
        #[tokio::test]
        async fn a_shard_stops_cleanly_on_a_remote_cancel_a_timeout_or_a_shutdown() {
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            let yaml = waiting_yaml(dir.path());
            let run = |coop: CancellationToken, timeout: Option<u64>| {
                let state = state.clone();
                let yaml = yaml.clone();
                async move {
                    let done = execute_shard(
                        &state,
                        &crate::runtime::Principal::local(),
                        loaded(&yaml).await,
                        "r",
                        "0",
                        ShardSpec::whole(),
                        coop,
                        timeout,
                        None,
                        None,
                        Utc::now(),
                        None,
                    )
                    .await;
                    (done.0.outcome, done.1)
                }
            };
            let coop = CancellationToken::new();
            let fire = coop.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                fire.cancel();
            });
            assert_ne!(
                run(coop, None).await,
                (ShardOutcome::Failed, ShardExit::Finished)
            );
            assert_eq!(
                run(CancellationToken::new(), Some(1)).await,
                (ShardOutcome::Failed, ShardExit::Finished)
            );
            let shutdown = state.shutdown_token();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(300)).await;
                shutdown.cancel();
            });
            assert_eq!(
                run(CancellationToken::new(), None).await,
                (ShardOutcome::Failed, ShardExit::Shutdown)
            );
        }

        /// #862 M-003: a clustered shutdown hands a claimed shard back as
        /// pending instead of failing it (and with it the parent run).
        #[cfg(feature = "source-webhook")]
        #[tokio::test]
        async fn a_clustered_shutdown_hands_a_claimed_shard_back_as_pending() {
            use crate::serve::history::ShardInsert;
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            let state = sqlite_state_with(dir.path(), cluster).await;
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Sharded;
            rec.config_body = Some(waiting_yaml(dir.path()));
            state.history().upsert(&rec).await.unwrap();
            let shards = ["0", "1"].map(|id| ShardInsert {
                shard_id: id.into(),
                descriptor: serde_json::Value::Null,
                size_estimate: None,
            });
            state.history().insert_shards("r", &shards).await.unwrap();
            let claimed = state
                .history()
                .claim_shards(1, &crate::serve::pools::default_only())
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1);
            resume_claimed_shard(state.clone(), claimed.into_iter().next().unwrap(), None);
            tokio::time::sleep(Duration::from_millis(500)).await;
            state.shutdown_token().cancel();
            let mut progress = state.history().shard_progress("r").await.unwrap();
            for _ in 0..200 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                progress = state.history().shard_progress("r").await.unwrap();
                if progress.running == 0 {
                    break;
                }
            }
            assert_eq!(progress.pending, 2, "{progress:?}");
            assert_eq!(progress.failed, 0, "{progress:?}");
            let parent = state.history().get("r").await.unwrap().unwrap();
            assert_eq!(parent.status, RunStatus::Sharded, "the parent stays open");
            assert_eq!(
                state
                    .history()
                    .claim_shards(2, &crate::serve::pools::default_only())
                    .await
                    .unwrap()
                    .len(),
                2
            );
            assert!(
                !state
                    .history()
                    .release_shard("r", "nope", Fence::Unclaimed)
                    .await
                    .unwrap()
            );
        }

        /// A cancel answered from a local token is recorded in the history
        /// in a cluster, so the run's shards that run on peers stop too.
        #[tokio::test]
        async fn a_local_cancel_reaches_the_shards_on_peers() {
            use crate::serve::history::ShardInsert;
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            let state = sqlite_state_with(dir.path(), cluster).await;
            seed_run(&state, "r", RunStatus::Running).await;
            let mut sharded = state.history().get("r").await.unwrap().unwrap();
            sharded.status = RunStatus::Sharded;
            let shards: Vec<ShardInsert> = (0..2)
                .map(|i| ShardInsert {
                    shard_id: i.to_string(),
                    descriptor: serde_json::json!({ "i": i }),
                    size_estimate: None,
                })
                .collect();
            state
                .history()
                .coordinate_shards(&sharded, &shards)
                .await
                .unwrap();
            let token = CancellationToken::new();
            state
                .registry()
                .register_run("r".into(), token.clone(), None);
            let out =
                crate::runtime::server::cancel(&state, &crate::runtime::Principal::local(), "r")
                    .await
                    .unwrap();
            assert!(matches!(
                out,
                crate::runtime::server::CancelOutcome::Requested
            ));
            assert!(token.is_cancelled());
            let p = state.history().shard_progress("r").await.unwrap();
            assert_eq!(
                p.cancelled, 2,
                "the pending shards stop wherever they would run"
            );
            assert_eq!(
                state.history().get("r").await.unwrap().unwrap().status,
                RunStatus::Cancelled
            );
        }

        /// A claimed run a peer took over while this instance loaded it is
        /// not started or finished here: the peer runs it.
        #[cfg(all(feature = "source-csv", feature = "sink-stdout"))]
        #[tokio::test]
        async fn a_claimed_run_a_peer_took_over_is_not_started_here() {
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            let state = sqlite_state_with(dir.path(), cluster).await;
            let input = dir.path().join("in.csv");
            std::fs::write(&input, "id\n1\n").unwrap();
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Pending;
            rec.config_body = Some(format!(
                "version: 1\npipeline:\n  source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  \
                 sink: {{ type: stdout, config: {{}} }}\n",
                input.display()
            ));
            state.history().upsert(&rec).await.unwrap();
            let claimed = state
                .history()
                .claim_pending(1, &crate::serve::pools::default_only())
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1);
            let peer = SqliteHistory::connect(
                &format!("sqlite://{}/h.db", dir.path().display()),
                Duration::from_secs(300),
                Duration::from_secs(300),
                "inst-peer".into(),
            )
            .await
            .unwrap();
            peer.upsert(&claimed[0]).await.unwrap();
            resume_claimed_run(state.clone(), claimed.into_iter().next().unwrap());
            for _ in 0..100 {
                tokio::time::sleep(Duration::from_millis(20)).await;
                if state.registry().in_flight() == 0 {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(state.registry().in_flight(), 0);
            let after = state.history().get("r").await.unwrap().unwrap();
            assert_eq!(after.status, RunStatus::Running, "left to the peer");
            assert!(after.started_at.is_none(), "never started here");
            assert!(peer.lease_lost("r").await.is_ok_and(|lost| !lost));
        }

        #[cfg(feature = "source-webhook")]
        #[tokio::test]
        async fn a_clustered_shutdown_hands_a_claimed_run_back_as_pending() {
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            let state = sqlite_state_with(dir.path(), cluster).await;
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Pending;
            rec.config_body = Some(waiting_yaml(dir.path()));
            state.history().upsert(&rec).await.unwrap();
            let claimed = state
                .history()
                .claim_pending(1, &crate::serve::pools::default_only())
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1);
            resume_claimed_run(state.clone(), claimed.into_iter().next().unwrap());
            let mut status = RunStatus::Pending;
            for _ in 0..100 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                status = state.history().get("r").await.unwrap().unwrap().status;
                if status == RunStatus::Running {
                    break;
                }
            }
            assert_eq!(status, RunStatus::Running);
            tokio::time::sleep(Duration::from_millis(300)).await;
            state.shutdown_token().cancel();
            for _ in 0..200 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                status = state.history().get("r").await.unwrap().unwrap().status;
                if status == RunStatus::Pending {
                    break;
                }
            }
            assert_eq!(status, RunStatus::Pending, "handed back to the cluster");
        }

        /// A run this instance's own fence cancels goes back to the cluster
        /// as `pending`, not `cancelled`: nobody cancelled it.
        #[cfg(feature = "source-webhook")]
        #[tokio::test]
        async fn a_fenced_run_is_handed_back_not_cancelled() {
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            let state = sqlite_state_with(dir.path(), cluster).await;
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Pending;
            rec.config_body = Some(waiting_yaml(dir.path()));
            state.history().upsert(&rec).await.unwrap();
            let claimed = state
                .history()
                .claim_pending(1, &crate::serve::pools::default_only())
                .await
                .unwrap();
            resume_claimed_run(state.clone(), claimed.into_iter().next().unwrap());
            let mut status = RunStatus::Pending;
            for _ in 0..100 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                status = state.history().get("r").await.unwrap().unwrap().status;
                if status == RunStatus::Running {
                    break;
                }
            }
            assert_eq!(status, RunStatus::Running);
            tokio::time::sleep(Duration::from_millis(300)).await;
            state.cluster().set_fenced(Some(Duration::from_secs(2)));
            assert!(state.cluster().is_fenced());
            assert!(state.registry().cancel_all() > 0);
            for _ in 0..200 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                status = state.history().get("r").await.unwrap().unwrap().status;
                if status != RunStatus::Running {
                    break;
                }
            }
            assert_eq!(status, RunStatus::Pending, "handed back, not cancelled");
            state.cluster().set_fenced(None);
            assert!(!state.cluster().is_fenced());
        }

        /// A shard this instance's own fence cancels goes back as `pending`.
        #[cfg(feature = "source-webhook")]
        #[tokio::test]
        async fn a_fenced_shard_is_handed_back_not_cancelled() {
            use crate::serve::history::ShardInsert;
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            let state = sqlite_state_with(dir.path(), cluster).await;
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Sharded;
            rec.config_body = Some(waiting_yaml(dir.path()));
            state.history().upsert(&rec).await.unwrap();
            let shards = [ShardInsert {
                shard_id: "0".into(),
                descriptor: serde_json::Value::Null,
                size_estimate: None,
            }];
            state.history().insert_shards("r", &shards).await.unwrap();
            let claimed = state
                .history()
                .claim_shards(1, &crate::serve::pools::default_only())
                .await
                .unwrap();
            resume_claimed_shard(state.clone(), claimed.into_iter().next().unwrap(), None);
            tokio::time::sleep(Duration::from_millis(500)).await;
            state.cluster().set_fenced(Some(Duration::from_secs(2)));
            state.registry().cancel_all();
            let mut progress = state.history().shard_progress("r").await.unwrap();
            for _ in 0..200 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                progress = state.history().shard_progress("r").await.unwrap();
                if progress.running == 0 {
                    break;
                }
            }
            assert_eq!(progress.pending, 1, "{progress:?}");
            assert_eq!(progress.cancelled, 0, "{progress:?}");
            let parent = state.history().get("r").await.unwrap().unwrap();
            assert_eq!(parent.status, RunStatus::Sharded, "the parent stays open");
        }

        #[tokio::test]
        async fn resume_claimed_shard_with_no_config_fails_the_shard() {
            // A claimed shard whose parent run has no config_body can't run →
            // the shard is finalized failed and the parent run fails.
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Sharded; // config_body intentionally None
            state.history().upsert(&rec).await.unwrap();
            use crate::serve::history::ShardInsert;
            state
                .history()
                .insert_shards(
                    "r",
                    &[ShardInsert {
                        shard_id: "0".into(),
                        descriptor: serde_json::Value::Null,
                        size_estimate: None,
                    }],
                )
                .await
                .unwrap();
            let claimed = state
                .history()
                .claim_shards(1, &crate::serve::pools::default_only())
                .await
                .unwrap();
            resume_claimed_shard(state.clone(), claimed.into_iter().next().unwrap(), None);

            let mut status = RunStatus::Sharded;
            for _ in 0..100 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                status = state.history().get("r").await.unwrap().unwrap().status;
                if status.is_terminal() {
                    break;
                }
            }
            assert_eq!(status, RunStatus::Failed, "no-config shard → parent failed");
        }

        #[tokio::test]
        async fn coordinate_of_a_run_whose_row_is_gone_is_lost_not_failed() {
            // The split is fenced on the claimed row (#1168, R27): a row that is
            // not stored (or is another's) is `Lost`, never a failed run. (This
            // test used to see an error here only because the coordinator read
            // the run back, and a miss on that read failed a valid run.)
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            // s3 missing the required `file_format` field → build_source errors.
            let l = loaded(
                "version: 1\npipeline:\n  \
                 source: { type: s3, config: { bucket: b } }\n  \
                 sink: { type: stdout, config: {} }\n",
            )
            .await;
            assert_eq!(
                coordinate_sharded_run(
                    &state,
                    &stored(&state, "r").await,
                    &l,
                    4,
                    &CancellationToken::new()
                )
                .await
                .unwrap(),
                Coordinated::Lost
            );
        }

        #[tokio::test]
        async fn execute_shard_returns_false_on_malformed_resilience() {
            // A resilience block that parses but fails to compile makes
            // execute_shard fail fast (false) before running the pipeline.
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            let input = dir.path().join("in.csv");
            std::fs::write(&input, "id\n1\n").unwrap();
            let yaml = format!(
                "version: 1\nresilience:\n  retry:\n    max_attempts: 0\npipeline:\n  \
                 source: {{ type: csv, config: {{ path: \"{}\" }} }}\n  \
                 sink: {{ type: stdout, config: {{}} }}\n",
                input.display()
            );
            let l = loaded(&yaml).await;
            let ok = execute_shard(
                &state,
                &crate::runtime::Principal::local(),
                l,
                "r",
                "0",
                ShardSpec::whole(),
                CancellationToken::new(),
                None,
                None,
                None,
                Utc::now(),
                None,
            )
            .await
            .0
            .outcome;
            assert_eq!(
                ok,
                ShardOutcome::Failed,
                "malformed resilience → shard fails fast"
            );
        }

        #[tokio::test]
        async fn resume_claimed_shard_with_unloadable_config_fails_the_shard() {
            // A claimed shard whose run config fails to re-load (malformed body)
            // exercises resume_claimed_shard's load-error branch → shard failed.
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Sharded;
            rec.config_body = Some("this: is: not: valid: yaml: [".into());
            state.history().upsert(&rec).await.unwrap();
            use crate::serve::history::ShardInsert;
            state
                .history()
                .insert_shards(
                    "r",
                    &[ShardInsert {
                        shard_id: "0".into(),
                        descriptor: serde_json::Value::Null,
                        size_estimate: None,
                    }],
                )
                .await
                .unwrap();
            let claimed = state
                .history()
                .claim_shards(1, &crate::serve::pools::default_only())
                .await
                .unwrap();
            resume_claimed_shard(state.clone(), claimed.into_iter().next().unwrap(), None);

            let mut status = RunStatus::Sharded;
            for _ in 0..100 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                status = state.history().get("r").await.unwrap().unwrap().status;
                if status.is_terminal() {
                    break;
                }
            }
            assert_eq!(
                status,
                RunStatus::Failed,
                "unloadable config → parent failed"
            );
        }

        // ── F10: cross-instance cancel of a Sharded run ──────────────────────

        #[tokio::test]
        async fn request_cancel_flags_a_sharded_parent() {
            // F10: a Sharded parent (status 'sharded') must accept request_cancel
            // (the guard was broadened from 'running' to ('running','sharded')).
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            seed_run(&state, "r", RunStatus::Sharded).await;
            // Insert + claim a shard so this instance owns a running shard under r,
            // then flag the parent (a cancel-requested parent's shards are never
            // claimed, so the claim has to come first).
            use crate::serve::history::ShardInsert;
            state
                .history()
                .insert_shards(
                    "r",
                    &[ShardInsert {
                        shard_id: "0".into(),
                        descriptor: serde_json::Value::Null,
                        size_estimate: None,
                    }],
                )
                .await
                .unwrap();
            let claimed = state
                .history()
                .claim_shards(1, &crate::serve::pools::default_only())
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1, "shard claimed (running, owned)");
            state.history().request_cancel("r").await.unwrap();

            let flagged = state.history().pending_shard_cancellations().await.unwrap();
            assert_eq!(
                flagged,
                vec!["r".to_string()],
                "the flagged sharded parent's run id is returned for its running shard"
            );
        }

        #[tokio::test]
        async fn pending_shard_cancellations_filters_unflagged_and_pending_shards() {
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            use crate::serve::history::ShardInsert;
            let one = |id: &str| {
                vec![ShardInsert {
                    shard_id: id.into(),
                    descriptor: serde_json::Value::Null,
                    size_estimate: None,
                }]
            };

            // Runs A (flagged) and C (NOT flagged) each get one shard; claim both
            // so they are running+owned here.
            seed_run(&state, "A", RunStatus::Sharded).await;
            state.history().insert_shards("A", &one("0")).await.unwrap();
            seed_run(&state, "C", RunStatus::Sharded).await;
            state.history().insert_shards("C", &one("0")).await.unwrap();
            let claimed = state
                .history()
                .claim_shards(8, &crate::serve::pools::default_only())
                .await
                .unwrap();
            assert_eq!(claimed.len(), 2, "A and C shards claimed (running)");
            state.history().request_cancel("A").await.unwrap();

            // Run B: flagged, but its shard stays PENDING (inserted after the
            // claim, never claimed) → must be excluded (the join requires a
            // 'running' shard owned by this instance).
            seed_run(&state, "B", RunStatus::Sharded).await;
            state.history().request_cancel("B").await.unwrap();
            state.history().insert_shards("B", &one("0")).await.unwrap();

            let flagged = state.history().pending_shard_cancellations().await.unwrap();
            assert_eq!(
                flagged,
                vec!["A".to_string()],
                "only A (flagged + a running owned shard); B pending-shard, C unflagged"
            );
        }

        // ── F11: orphaned-Sharded-parent sweep ───────────────────────────────

        #[tokio::test]
        async fn finalize_sweep_completes_an_all_success_sharded_parent() {
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            seed_sharded_with_shards(&state, "r", 3).await;
            for i in 0..3 {
                state
                    .history()
                    .finalize_shard(
                        "r",
                        &i.to_string(),
                        crate::serve::history::ShardOutcome::Completed,
                        Fence::Claimed(&claim_of(&state, "r", &i.to_string()).await),
                    )
                    .await
                    .unwrap();
            }
            // No inline maybe_finalize_parent — the sweep must finalize it.
            let n = state
                .history()
                .finalize_completed_sharded_parents()
                .await
                .unwrap();
            assert_eq!(n, 1, "one sharded parent finalized");
            let rec = state.history().get("r").await.unwrap().unwrap();
            assert_eq!(rec.status, RunStatus::Completed);
            assert!(rec.finished_at.is_some());
            assert!(rec.error.is_none());

            // Idempotent: a second sweep finalizes nothing.
            assert_eq!(
                state
                    .history()
                    .finalize_completed_sharded_parents()
                    .await
                    .unwrap(),
                0,
                "already-terminal parent is not re-finalized"
            );
        }

        /// A cluster state on SQLite whose only live member advertises `caps`.
        async fn member_with(state: &ServerState, caps: Vec<String>) {
            state
                .history()
                .heartbeat_instance(&crate::serve::history::InstanceHeartbeat {
                    started_at: Utc::now(),
                    listen: None,
                    max_concurrent: 4,
                    in_flight: 0,
                    state_format: faucet_core::state_version::STATE_FORMAT,
                    pools: crate::serve::pools::default_only(),
                    capabilities: caps,
                    clock_offset_ms: None,
                })
                .await
                .unwrap();
            state.cluster().set_live_members(
                state
                    .history()
                    .live_instances(state.cluster().member_ttl())
                    .await
                    .unwrap(),
            );
        }

        fn keyed_request(
            key: &str,
            callback: Option<&str>,
            config: &str,
            doctor_first: bool,
        ) -> SubmitRequest {
            let mut body = serde_json::json!({
                "config": config,
                "idempotency_key": key,
                "doctor_first": doctor_first,
            });
            if let Some(url) = callback {
                body["callback"] = serde_json::json!({ "url": url });
            }
            let mut req: SubmitRequest = serde_json::from_value(body).unwrap();
            req.trusted_config = true;
            req
        }

        const CSV_TO_JSONL: &str = "version: 1\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n";

        /// PR #1194 review (D-9, SERVE-CORE-L9 upgrade directions): while a
        /// live member lacks `idem_callback` the callback is not folded (an
        /// old replica could not reproduce it); a claim stored that way still
        /// replays after every member upgraded, and claims made after the
        /// upgrade are folded, so a changed callback is a conflict.
        #[tokio::test]
        async fn claims_made_before_the_callback_fold_keep_replaying_after_the_upgrade() {
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            let state = sqlite_state_with(dir.path(), cluster).await;
            let actor = || AuthContext::system("t");

            // A member without the capability: claims are stored unfolded.
            member_with(&state, Vec::new()).await;
            let a = submit(
                state.clone(),
                keyed_request("old", Some("http://localhost:9/a"), CSV_TO_JSONL, false),
                actor(),
            )
            .await
            .unwrap();
            let other = submit(
                state.clone(),
                keyed_request("old", Some("http://localhost:9/b"), CSV_TO_JSONL, false),
                actor(),
            )
            .await
            .unwrap();
            assert_eq!(
                other.run_id, a.run_id,
                "unfolded: the callback is not part of the claim yet"
            );

            // Every member upgraded.
            member_with(
                &state,
                crate::serve::history::INSTANCE_CAPABILITIES
                    .iter()
                    .map(|c| c.to_string())
                    .collect(),
            )
            .await;
            let again = submit(
                state.clone(),
                keyed_request("old", Some("http://localhost:9/a"), CSV_TO_JSONL, false),
                actor(),
            )
            .await
            .unwrap();
            assert_eq!(again.run_id, a.run_id, "the unfolded claim still replays");

            // A claim made now is folded: another callback is a conflict,
            // the same one (and none at all, for a key without one) replays.
            let fresh = submit(
                state.clone(),
                keyed_request("new", Some("http://localhost:9/a"), CSV_TO_JSONL, false),
                actor(),
            )
            .await
            .unwrap();
            let changed = submit(
                state.clone(),
                keyed_request("new", Some("http://localhost:9/b"), CSV_TO_JSONL, false),
                actor(),
            )
            .await
            .unwrap_err();
            assert!(matches!(changed, ServeError::Conflict(_)), "{changed:?}");
            let same = submit(
                state.clone(),
                keyed_request("new", Some("http://localhost:9/a"), CSV_TO_JSONL, false),
                actor(),
            )
            .await
            .unwrap();
            assert_eq!(same.run_id, fresh.run_id);
        }

        /// PR #1194 review (D-10, SERVE-CORE-L13): a replay never probes, and a
        /// failed probe releases the claim so the same key probes again once
        /// the config is fixed.
        #[cfg(feature = "source-rest")]
        #[tokio::test]
        async fn a_replay_does_not_probe_and_a_failed_probe_releases_its_claim() {
            use wiremock::matchers::method;
            use wiremock::{Mock, MockServer, ResponseTemplate};
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
                .mount(&server)
                .await;
            let yaml = format!(
                "version: 1\npipeline:\n  source: {{ type: rest, config: {{ base_url: \"{}\", path: /rows }} }}\n  sink: {{ type: jsonl, config: {{ path: out.jsonl }} }}\n",
                server.uri()
            );
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            let state = sqlite_state_with(dir.path(), cluster).await;
            let actor = || AuthContext::system("t");
            let probes = || async { server.received_requests().await.unwrap().len() };

            let first = submit(
                state.clone(),
                keyed_request("k", None, &yaml, true),
                actor(),
            )
            .await
            .unwrap();
            let after_first = probes().await;
            assert!(after_first >= 1, "the fresh request probed");
            let replay = submit(
                state.clone(),
                keyed_request("k", None, &yaml, true),
                actor(),
            )
            .await
            .unwrap();
            assert_eq!(replay.run_id, first.run_id);
            assert_eq!(probes().await, after_first, "a replay never probes");

            // A failing probe is a 422 that gives the key back.
            server.reset().await;
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(500))
                .mount(&server)
                .await;
            let refused = submit(
                state.clone(),
                keyed_request("k2", None, &yaml, true),
                actor(),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(refused, ServeError::Unprocessable { .. }),
                "{refused:?}"
            );
            server.reset().await;
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
                .mount(&server)
                .await;
            let retried = submit(
                state.clone(),
                keyed_request("k2", None, &yaml, true),
                actor(),
            )
            .await
            .expect("the released key probes again and is accepted");
            assert_ne!(retried.run_id, first.run_id);
            assert!(probes().await >= 1, "the retry probed again");
        }

        #[tokio::test]
        async fn the_sweep_queues_the_parents_completion_callback() {
            use wiremock::matchers::method;
            use wiremock::{Mock, MockServer, ResponseTemplate};
            let server = MockServer::start().await;
            Mock::given(method("POST"))
                .respond_with(ResponseTemplate::new(200))
                .expect(1)
                .mount(&server)
                .await;
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            seed_sharded_with_shards(&state, "r", 2).await;
            let mut rec = state.history().get("r").await.unwrap().unwrap();
            rec.callback = Some(
                serde_json::from_value(
                    serde_json::json!({ "url": format!("{}/done", server.uri()) }),
                )
                .unwrap(),
            );
            state.history().upsert(&rec).await.unwrap();
            for i in 0..2 {
                state
                    .history()
                    .finalize_shard(
                        "r",
                        &i.to_string(),
                        crate::serve::history::ShardOutcome::Completed,
                        Fence::Claimed(&claim_of(&state, "r", &i.to_string()).await),
                    )
                    .await
                    .unwrap();
            }
            assert_eq!(sweep_sharded_parents(&state).await.unwrap(), 1);
            assert_eq!(sweep_sharded_parents(&state).await.unwrap(), 0);
            let history = state.history();
            let queued = history
                .completion_callback_status("r")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(queued.state, "pending");
            assert!(server.received_requests().await.unwrap().is_empty());
            assert!(crate::serve::callback::deliver_next(&state, history.as_ref()).await);
            assert!(!crate::serve::callback::deliver_next(&state, history.as_ref()).await);
            server.verify().await;
        }

        #[tokio::test]
        async fn finalize_sweep_fails_a_parent_with_a_failed_shard() {
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            seed_sharded_with_shards(&state, "r", 3).await;
            state
                .history()
                .finalize_shard(
                    "r",
                    "0",
                    crate::serve::history::ShardOutcome::Completed,
                    Fence::Claimed(&claim_of(&state, "r", "0").await),
                )
                .await
                .unwrap();
            state
                .history()
                .finalize_shard(
                    "r",
                    "1",
                    crate::serve::history::ShardOutcome::Failed,
                    Fence::Claimed(&claim_of(&state, "r", "1").await),
                )
                .await
                .unwrap();
            state
                .history()
                .finalize_shard(
                    "r",
                    "2",
                    crate::serve::history::ShardOutcome::Completed,
                    Fence::Claimed(&claim_of(&state, "r", "2").await),
                )
                .await
                .unwrap();
            let n = state
                .history()
                .finalize_completed_sharded_parents()
                .await
                .unwrap();
            assert_eq!(n, 1);
            let rec = state.history().get("r").await.unwrap().unwrap();
            assert_eq!(rec.status, RunStatus::Failed);
            assert!(rec.finished_at.is_some());
            assert_eq!(rec.error.as_deref(), Some("1/3 shard(s) failed"));
        }

        #[tokio::test]
        async fn finalize_sweep_leaves_a_not_all_terminal_parent_sharded() {
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            seed_sharded_with_shards(&state, "r", 2).await;
            // Only one shard terminal → the parent stays sharded.
            state
                .history()
                .finalize_shard(
                    "r",
                    "0",
                    crate::serve::history::ShardOutcome::Completed,
                    Fence::Claimed(&claim_of(&state, "r", "0").await),
                )
                .await
                .unwrap();
            let n = state
                .history()
                .finalize_completed_sharded_parents()
                .await
                .unwrap();
            assert_eq!(n, 0, "parent with a still-running shard is not finalized");
            assert_eq!(
                state.history().get("r").await.unwrap().unwrap().status,
                RunStatus::Sharded
            );
        }

        /// A config whose `${file:}` reference cannot be read yet: its load
        /// fails with a retriable 503 every time.
        const UNREADABLE: &str = "version: 1\npipeline:\n  \
             source: { type: csv, config: { path: \"${file:/nonexistent/faucet-1051/missing}\" } }\n  \
             sink: { type: stdout, config: {} }\n";

        #[allow(clippy::disallowed_methods)] // polls a spawned task's effect
        async fn eventually(mut done: impl AsyncFnMut() -> bool) {
            for _ in 0..500 {
                if done().await {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("condition never held");
        }

        async fn status_of(state: &ServerState, id: &str) -> Option<RunStatus> {
            state.history().get(id).await.unwrap().map(|r| r.status)
        }

        /// A reload that fails for now is retried with backoff until the
        /// run's own timeout ends it.
        #[tokio::test(start_paused = true)]
        async fn an_unavailable_reload_is_retried_until_the_runs_timeout() {
            let _log = super::log_everything();
            let state = crate::serve::test_support::test_state();
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.timeout_secs = Some(12);
            let started = tokio::time::Instant::now();
            let r = reload_with_retry(
                &state,
                &rec,
                UNREADABLE,
                &CancellationToken::new(),
                retry_deadline(&rec),
                tokio::time::Instant::now() + Duration::from_secs(3600),
            )
            .await;
            assert!(matches!(r, Err(Terminal::Timeout { secs: 12, .. })));
            assert!(
                started.elapsed() >= Duration::from_secs(12),
                "it waited (5 s, then up to the deadline) between attempts"
            );
        }

        /// A claimed run whose config cannot load yet is cancelled while it
        /// waits, without ever running.
        #[tokio::test]
        async fn a_claimed_run_waiting_on_its_config_is_cancelled() {
            let state = crate::serve::test_support::test_state();
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Running;
            rec.config_body = Some(UNREADABLE.into());
            rec.claim = Some(ClaimToken::mint());
            state.history().upsert(&rec).await.unwrap();
            resume_claimed_run(state.clone(), rec);
            eventually(async || state.registry().is_registered("r")).await;
            assert!(state.registry().cancel("r"));
            eventually(async || status_of(&state, "r").await == Some(RunStatus::Cancelled)).await;
        }

        /// On shutdown a clustered run still waiting on its config is handed
        /// back to the cluster as pending, not failed.
        #[tokio::test]
        async fn a_claimed_run_waiting_on_its_config_is_handed_back_on_shutdown() {
            let dir = tempfile::tempdir().unwrap();
            let mut cluster = crate::serve::cluster::ClusterConfig::disabled();
            cluster.enabled = true;
            let state = sqlite_state_with(dir.path(), cluster).await;
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Pending;
            rec.config_body = Some(UNREADABLE.into());
            state.history().upsert(&rec).await.unwrap();
            let claimed = state
                .history()
                .claim_pending(1, &crate::serve::pools::default_only())
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1);
            resume_claimed_run(state.clone(), claimed.into_iter().next().unwrap());
            eventually(async || state.registry().is_registered("r")).await;
            state.shutdown_token().cancel();
            eventually(async || status_of(&state, "r").await == Some(RunStatus::Pending)).await;
        }

        /// A run that ends before it executed is finalized with its
        /// terminal state; outside a cluster a shutdown is not handed back.
        #[tokio::test]
        async fn a_run_stopped_before_it_executed_is_finalized() {
            let state = crate::serve::test_support::test_state();
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Running;
            state.history().upsert(&rec).await.unwrap();
            stop_claimed(&state, &rec, Terminal::shutdown_failed()).await;
            let stored = state.history().get("r").await.unwrap().unwrap();
            assert_eq!(stored.status, RunStatus::Failed);
            assert!(
                stored.error.as_deref().unwrap_or("").contains("shutdown"),
                "{:?}",
                stored.error
            );
        }

        fn s3_config() -> &'static str {
            "version: 1\npipeline:\n  \
             source: { type: s3, config: { bucket: my-bucket, prefix: null, \
             region: null, endpoint_url: null, file_format: json_lines, \
             max_objects: null, concurrency: 10 } }\n  \
             sink: { type: stdout, config: {} }\n"
        }

        /// Sharding fails the run on an error that will not pass (its record
        /// is gone), and waits out one that does.
        #[tokio::test(start_paused = true)]
        async fn sharding_fails_on_a_lasting_error_and_resumes_after_an_outage() {
            let l = loaded(s3_config()).await;
            let gone = crate::serve::test_support::test_state();
            let rec = RunRecord::queued("ghost".into(), None, BTreeMap::new(), None, Utc::now());
            let r = shard_with_retry(
                &gone,
                &rec,
                &l,
                4,
                &CancellationToken::new(),
                None,
                tokio::time::Instant::now() + Duration::from_secs(3600),
            )
            .await;
            // A run whose record is gone is no failure (#1168, R27): the split
            // is fenced on the claimed row, and a lost row is not this
            // instance's to fail.
            assert!(matches!(r, Ok(true)));

            let down = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let flaky = Arc::new(crate::serve::test_support::Flaky {
                inner: Arc::new(crate::serve::history::memory::MemoryHistory::new(
                    Duration::from_secs(60),
                )),
                down: down.clone(),
                writes_down: Default::default(),
            });
            let state = ServerState::new(
                &crate::serve::test_support::test_config(),
                None,
                CancellationToken::new(),
                flaky,
                crate::serve::logs::LogHub::new(),
                None,
                #[cfg(feature = "triggers")]
                crate::serve::triggers::health::TriggersHandle::empty(),
            );
            let mut rec = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            rec.status = RunStatus::Running;
            state.history().upsert(&rec).await.unwrap();
            down.store(true, std::sync::atomic::Ordering::Release);
            let back = down.clone();
            #[allow(clippy::disallowed_methods)] // the outage ends on the paused clock
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                back.store(false, std::sync::atomic::Ordering::Release);
            });
            let r = shard_with_retry(
                &state,
                &rec,
                &l,
                4,
                &CancellationToken::new(),
                None,
                tokio::time::Instant::now() + Duration::from_secs(3600),
            )
            .await;
            assert!(matches!(r, Ok(true)));
            assert_eq!(status_of(&state, "r").await, Some(RunStatus::Sharded));
        }

        #[test]
        fn only_a_passing_history_error_is_waited_out_while_coordinating() {
            use crate::error::CliError;
            use crate::serve::history::HistoryError;
            assert!(matches!(
                history_cli_error(HistoryError::Unreachable("refused".into())),
                CliError::HistoryUnavailable(_)
            ));
            assert!(matches!(
                history_cli_error(HistoryError::Backend("corrupt".into())),
                CliError::Internal(m) if m.contains("corrupt")
            ));
        }

        /// A claimed shard whose config cannot load is failed at its run's
        /// timeout, cancelled with its run, and handed back on shutdown.
        #[tokio::test]
        async fn a_claimed_shard_that_cannot_reload_is_failed_cancelled_or_handed_back() {
            let _log = super::log_everything();
            let dir = tempfile::tempdir().unwrap();
            let state = sqlite_state(dir.path()).await;
            seed_sharded_with_shards(&state, "r", 3).await;
            let mut run = RunRecord::queued("r".into(), None, BTreeMap::new(), None, Utc::now());
            run.config_body = Some(UNREADABLE.into());
            let mut tokens = std::collections::BTreeMap::new();
            for shard in ["0", "1", "2"] {
                tokens.insert(shard, claim_of(&state, "r", shard).await);
            }
            let claim = |shard: &str, run: &RunRecord| ClaimedShard {
                run_id: "r".into(),
                shard_id: shard.into(),
                descriptor: serde_json::json!({}),
                run: run.clone(),
                claim: tokens[shard].clone(),
            };
            let progress = async || state.history().shard_progress("r").await.unwrap();

            let mut timed = run.clone();
            timed.timeout_secs = Some(0);
            resume_claimed_shard(state.clone(), claim("0", &timed), None);
            eventually(async || progress().await.failed == 1).await;
            // The shard's guard drops its registry entry just after the write.
            eventually(async || !state.registry().has_run_shards("r")).await;

            resume_claimed_shard(state.clone(), claim("1", &run), None);
            eventually(async || state.registry().has_run_shards("r")).await;
            assert_eq!(state.registry().cancel_run_shards("r"), 1);
            eventually(async || progress().await.cancelled == 1).await;

            resume_claimed_shard(state.clone(), claim("2", &run), None);
            eventually(async || state.registry().has_run_shards("r")).await;
            state.shutdown_token().cancel();
            eventually(async || progress().await.pending == 1).await;
            let p = progress().await;
            assert_eq!((p.failed, p.cancelled, p.running), (1, 1, 0), "{p:?}");
        }

        /// A runtime policy refusal is audited with what the typed error
        /// says it was decided on; a static refusal count names no rule.
        #[cfg(feature = "policy")]
        #[tokio::test]
        async fn runtime_policy_refusals_are_audited_with_their_facts() {
            use crate::serve::history::AuditFilter;
            let state = crate::serve::test_support::test_state();
            let violation = Err(crate::error::CliError::Faucet(
                faucet_core::FaucetError::PolicyViolation {
                    rule: "pii-eu".into(),
                    column: "email".into(),
                    message: "denied".into(),
                    facts: Some(Box::new(faucet_core::ViolationFacts {
                        label: Some("pii.email".into()),
                        sink: Some("out".into()),
                        sink_kind: Some("jsonl".into()),
                    })),
                },
            ));
            audit_runtime_policy_denials(&state, "r1", None, &violation).await;
            let counted = Err(crate::error::CliError::PolicyViolations { violations: 2 });
            audit_runtime_policy_denials(&state, "r2", None, &counted).await;
            audit_runtime_policy_denials(
                &state,
                "r3",
                None,
                &Err(crate::error::CliError::Internal("x".into())),
            )
            .await;
            let entries = state
                .history()
                .list_audit(&AuditFilter {
                    action: Some("policy.denied".into()),
                    limit: 10,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert_eq!(entries.len(), 2, "{entries:?}");
            let by = |run: &str| {
                let e = entries
                    .iter()
                    .find(|e| e.run_id.as_deref() == Some(run))
                    .unwrap();
                serde_json::from_str::<serde_json::Value>(e.detail.as_deref().unwrap()).unwrap()
            };
            let d = by("r1");
            assert_eq!(d["rule"], "pii-eu");
            assert_eq!(d["column"], "email");
            assert_eq!(d["label"], "pii.email");
            assert_eq!(d["sink"], "out");
            assert_eq!(d["sink_kind"], "jsonl");
            let d = by("r2");
            assert_eq!(d["phase"], "runtime");
            assert!(d.get("rule").is_none());
        }
    }

    #[test]
    fn request_budgets_fold_into_the_config() {
        let req = |config: &str, fmt: &str, budget: serde_json::Value| -> SubmitRequest {
            serde_json::from_value(serde_json::json!({
                "config": config, "config_format": fmt, "budget": budget
            }))
            .unwrap()
        };
        let none: SubmitRequest =
            serde_json::from_value(serde_json::json!({"config": "a: 1"})).unwrap();
        assert_eq!(apply_request_budget(none).unwrap().config, "a: 1");

        let out = apply_request_budget(req(
            "budget:\n  max_records: 5\n",
            "yaml",
            serde_json::json!({"max_records": 50, "max_bytes": 10}),
        ))
        .unwrap();
        let doc: serde_json::Value = serde_json::from_str(&out.config).unwrap();
        assert_eq!(doc["budget"]["max_records"], 5);
        assert_eq!(doc["budget"]["max_bytes"], 10);

        let out =
            apply_request_budget(req("{}", "json", serde_json::json!({"max_records": 3}))).unwrap();
        assert!(out.config.contains("\"max_records\":3"));

        for (config, fmt, budget, needle) in [
            (
                "{",
                "yaml",
                serde_json::json!({"max_records": 1}),
                "invalid YAML",
            ),
            (
                "{",
                "json",
                serde_json::json!({"max_records": 1}),
                "invalid JSON",
            ),
            (
                "[1]",
                "json",
                serde_json::json!({"max_records": 1}),
                "mapping",
            ),
            (
                "budget: 7",
                "yaml",
                serde_json::json!({"max_records": 1}),
                "budget",
            ),
            ("{}", "json", serde_json::json!({"max_records": 0}), ""),
        ] {
            let e = apply_request_budget(req(config, fmt, budget)).unwrap_err();
            assert!(
                matches!(&e, ServeError::BadConfig(m) if m.contains(needle)),
                "{e:?}"
            );
        }
    }

    #[test]
    fn a_sealed_body_carries_the_request_budget() {
        let plain = r#"{"pipeline":{"tok":"s3cr3t-value"}}"#;
        let sealed = crate::serve::sealed::tokenize(plain, &["s3cr3t-value".to_string()]).unwrap();
        let mut req: SubmitRequest = serde_json::from_value(serde_json::json!({
            "config": plain, "config_format": "json", "budget": {"max_records": 1}
        }))
        .unwrap();
        req.sealed_params = sealed;
        let out = apply_request_budget(req).unwrap();
        let sp = out.sealed_params.expect("still sealed");
        let body: serde_json::Value = serde_json::from_str(sp.body()).unwrap();
        assert_eq!(body["budget"]["max_records"], 1);
        assert_eq!(body["pipeline"]["tok"], "${sealed:0}");
        assert!(!sp.body().contains("s3cr3t-value"));
        assert_eq!(
            crate::serve::sealed::restore(sp.body(), sp.values()).unwrap(),
            out.config
        );
    }

    #[test]
    fn a_handed_back_run_reports_a_claim_reload_timeout() {
        let t = Terminal::hand_back("reload took too long".into());
        let (status, reason, records, invs, err) = t.into_parts();
        assert_eq!(status, RunStatus::Failed);
        assert_eq!(reason, "claim_reload_timeout");
        assert_eq!(records, 0);
        assert!(invs.is_empty());
        assert_eq!(err.as_deref(), Some("reload took too long"));
        // A hand-back keeps nothing from a partial stop.
        assert!(matches!(
            Terminal::hand_back("x".into()).with_partial(5, Vec::new()),
            Terminal::HandBack { .. }
        ));
    }

    #[test]
    fn a_lost_idempotency_claim_answers_in_doubt() {
        match claim_lost() {
            ServeError::IdempotencyInDoubt { retry_after_secs } => {
                assert_eq!(retry_after_secs, IDEM_RETRY_AFTER_SECS)
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    /// A release the history refuses for now is queued, and a queued release
    /// keeps the claim's lease alive.
    #[tokio::test]
    async fn a_refused_release_is_queued_and_keeps_its_lease() {
        let (state, history) = flaky_state(true);
        let mut rec = RunRecord::queued("r1".into(), None, BTreeMap::new(), None, Utc::now());
        rec.status = RunStatus::Running;
        rec.claim = Some(ClaimToken::mint());
        state.history().upsert(&rec).await.unwrap();
        assert!(
            release_for_peer(&state, &rec).await,
            "queued counts as handled"
        );
        let pending = PendingFinalize::ReleaseRun {
            rec: Box::new(rec.clone()),
        };
        let key = pending
            .lease_key()
            .expect("a claimed release holds its lease");
        assert_eq!(key.key, "r1");
        assert_eq!(key.claim, rec.claim);
        history
            .down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(retry_pending_finalize(&state).await, 1);
        let now = state.history().get("r1").await.unwrap().unwrap();
        assert_eq!(now.status, RunStatus::Pending);
        // An unstored run is not this instance's to release.
        let mut gone = rec.clone();
        gone.run_id = "gone".into();
        assert!(!release_for_peer(&state, &gone).await);
    }

    // ---- Round 3: failure paths of the claim, admission and finalize code ----

    type Hist = crate::serve::history::HistoryError;

    /// A memory-backed history whose claim, admission, start and finalize
    /// answers are scripted per test.
    #[derive(Default)]
    struct Scripted {
        inner: Option<crate::serve::history::memory::MemoryHistory>,
        claim: Option<fn() -> Claim>,
        admit: Option<fn() -> Result<crate::serve::history::AdmitOutcome, Hist>>,
        start_owned: Option<fn() -> Result<bool, Hist>>,
        start_shard: Option<fn() -> Result<bool, Hist>>,
        stale_finalize: bool,
        released_runs: std::sync::atomic::AtomicUsize,
        released_shards: std::sync::atomic::AtomicUsize,
        shard_outcomes: std::sync::Mutex<Vec<ShardOutcome>>,
    }

    impl Scripted {
        fn new() -> Self {
            Scripted {
                inner: Some(crate::serve::history::memory::MemoryHistory::new(
                    Duration::from_secs(60),
                )),
                ..Default::default()
            }
        }
        fn mem(&self) -> &crate::serve::history::memory::MemoryHistory {
            self.inner.as_ref().unwrap()
        }
    }

    #[async_trait::async_trait]
    impl crate::serve::history::RunHistory for Scripted {
        async fn claim_idempotency(
            &self,
            key: &str,
            fingerprint: &str,
            run_id: &str,
            window: Duration,
        ) -> Result<Claim, Hist> {
            self.mem()
                .claim_idempotency(key, fingerprint, run_id, window)
                .await
        }
        async fn claim_idempotency_confirmed(
            &self,
            key: &str,
            fingerprint: &str,
            run_id: &str,
            window: Duration,
            policy: crate::serve::history::InDoubtPolicy,
        ) -> Result<Claim, Hist> {
            match self.claim {
                Some(f) => Ok(f()),
                None => {
                    self.mem()
                        .claim_idempotency_confirmed(key, fingerprint, run_id, window, policy)
                        .await
                }
            }
        }
        async fn insert_new_confirming(
            &self,
            rec: &RunRecord,
            idem_key: Option<&str>,
        ) -> Result<crate::serve::history::AdmitOutcome, Hist> {
            match self.admit {
                Some(f) => f(),
                None => self.mem().insert_new_confirming(rec, idem_key).await,
            }
        }
        async fn upsert(&self, rec: &RunRecord) -> Result<(), Hist> {
            self.mem().upsert(rec).await
        }
        async fn get(&self, id: &str) -> Result<Option<RunRecord>, Hist> {
            self.mem().get(id).await
        }
        async fn list(
            &self,
            f: &crate::serve::history::ListFilter,
        ) -> Result<crate::serve::history::ListPage, Hist> {
            self.mem().list(f).await
        }
        async fn delete(&self, id: &str) -> Result<crate::serve::history::DeleteOutcome, Hist> {
            self.mem().delete(id).await
        }
        async fn purge_expired(&self, retain_for: Duration) -> Result<usize, Hist> {
            self.mem().purge_expired(retain_for).await
        }
        async fn recover_orphans(&self) -> Result<usize, Hist> {
            self.mem().recover_orphans().await
        }
        fn degraded(&self) -> bool {
            false
        }
        async fn start_owned(&self, rec: &RunRecord) -> Result<bool, Hist> {
            match self.start_owned {
                Some(f) => f(),
                None => self.mem().upsert(rec).await.map(|_| true),
            }
        }
        async fn start_shard(
            &self,
            _run_id: &str,
            _shard_id: &str,
            _fence: Fence<'_>,
        ) -> Result<bool, Hist> {
            match self.start_shard {
                Some(f) => f(),
                None => Ok(true),
            }
        }
        async fn finalize_owned(&self, rec: &RunRecord) -> Result<bool, Hist> {
            if self.stale_finalize {
                return Ok(false);
            }
            self.mem().upsert(rec).await.map(|_| true)
        }
        async fn finalize_shard(
            &self,
            _run_id: &str,
            _shard_id: &str,
            outcome: ShardOutcome,
            _fence: Fence<'_>,
        ) -> Result<bool, Hist> {
            if self.stale_finalize {
                return Ok(false);
            }
            self.shard_outcomes.lock().unwrap().push(outcome);
            Ok(true)
        }
        async fn release_owned(&self, rec: &RunRecord) -> Result<bool, Hist> {
            self.released_runs
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut rec = rec.clone();
            rec.status = RunStatus::Pending;
            self.mem().upsert(&rec).await.map(|_| true)
        }
        async fn release_shard(
            &self,
            _run_id: &str,
            _shard_id: &str,
            _fence: Fence<'_>,
        ) -> Result<bool, Hist> {
            self.released_shards
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(true)
        }
    }

    fn scripted_state(clustered: bool, h: Scripted) -> (ServerState, std::sync::Arc<Scripted>) {
        let mut config = crate::serve::test_support::test_config();
        config.cluster.enabled = clustered;
        let history = std::sync::Arc::new(h);
        let state = ServerState::new(
            &config,
            None,
            CancellationToken::new(),
            history.clone(),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        (state, history)
    }

    const CSV_YAML: &str = "version: 1\npipeline:\n  source: { type: csv, config: { path: x.csv } }\n  sink: { type: jsonl, config: { path: out.jsonl } }\n";

    fn submit_request(key: Option<&str>) -> SubmitRequest {
        serde_json::from_value(serde_json::json!({
            "config": CSV_YAML,
            "idempotency_key": key,
        }))
        .unwrap()
    }

    fn running_rec(id: &str) -> RunRecord {
        let mut rec = RunRecord::queued(id.into(), None, BTreeMap::new(), None, Utc::now());
        rec.status = RunStatus::Running;
        rec.claim = Some(ClaimToken::mint());
        rec
    }

    #[test]
    fn every_pending_write_names_its_lease() {
        let rec = running_rec("r1");
        let claim = rec.claim.clone();
        let run = PendingFinalize::Run {
            rec: Box::new(rec.clone()),
            reason: "x",
            failures: 0,
        };
        let k = run.lease_key().unwrap();
        assert_eq!((k.key.as_str(), k.claim.clone()), ("r1", claim.clone()));
        let status = PendingFinalize::Status {
            run_id: "r2".into(),
            status: RunStatus::Failed,
            finished_at: Utc::now(),
            error: None,
            reason: "x",
            refusals: 0,
            retry_at: None,
            claim: claim.clone(),
            datasets: Vec::new(),
        };
        let k = status.lease_key().unwrap();
        assert_eq!((k.key.as_str(), k.claim.clone()), ("r2", claim.clone()));
        let unclaimed = PendingFinalize::Status {
            run_id: "r2".into(),
            status: RunStatus::Failed,
            finished_at: Utc::now(),
            error: None,
            reason: "x",
            refusals: 0,
            retry_at: None,
            claim: None,
            datasets: Vec::new(),
        };
        assert!(unclaimed.lease_key().is_none());
        let mut bare = rec.clone();
        bare.claim = None;
        assert!(
            PendingFinalize::ReleaseRun {
                rec: Box::new(bare.clone())
            }
            .lease_key()
            .is_none()
        );
        assert!(
            PendingFinalize::Run {
                rec: Box::new(bare),
                reason: "x",
                failures: 0
            }
            .lease_key()
            .is_none()
        );
        let tok = ClaimToken::mint();
        let shard_key = crate::serve::registry::shard_key("r3", "4");
        for p in [
            PendingFinalize::Shard {
                run_id: "r3".into(),
                shard_id: "4".into(),
                outcome: ShardOutcome::Failed,
                claim: tok.clone(),
                datasets: Vec::new(),
            },
            PendingFinalize::ReleaseShard {
                run_id: "r3".into(),
                shard_id: "4".into(),
                claim: tok.clone(),
            },
        ] {
            let k = p.lease_key().unwrap();
            assert_eq!(k.key, shard_key);
            assert_eq!(k.claim, Some(tok.clone()));
        }
    }

    #[tokio::test]
    async fn a_refused_start_is_logged_with_its_fence_state() {
        let _log = log_everything();
        let state = crate::serve::test_support::test_state();
        let r = start_claimed(&state, &CancellationToken::new(), "run", || async {
            Err(Hist::Backend("corrupt".into()))
        })
        .await;
        assert!(matches!(r, StartOutcome::Refused));
    }

    #[tokio::test]
    async fn a_claimed_row_without_a_claim_token_is_not_run() {
        let _log = log_everything();
        let (state, history) = scripted_state(true, Scripted::new());
        let mut rec = running_rec("nc");
        rec.claim = None;
        state.history().upsert(&rec).await.unwrap();
        resume_claimed(state.clone(), rec, None);
        assert_eq!(state.registry().in_flight(), 0, "never marked running");
        let now = state.history().get("nc").await.unwrap().unwrap();
        assert_eq!(now.status, RunStatus::Running, "left untouched");
        assert_eq!(
            history
                .released_runs
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_pause_ends_at_the_run_timeout_or_the_reload_bound() {
        let (state, _h) = scripted_state(true, Scripted::new());
        let mut rec = running_rec("p1");
        rec.timeout_secs = Some(7);
        let cancel = CancellationToken::new();
        let now = tokio::time::Instant::now();
        let r = retry_pause(
            &state,
            &rec,
            &cancel,
            Some(now),
            now + Duration::from_secs(100),
            Duration::from_secs(10),
        )
        .await;
        assert!(matches!(r, Err(Terminal::Timeout { secs: 7, .. })));
        let r = retry_pause(
            &state,
            &rec,
            &cancel,
            None,
            now + Duration::from_secs(1),
            Duration::from_secs(10),
        )
        .await;
        match r {
            Err(Terminal::HandBack { reason }) => assert!(reason.contains("handed back")),
            other => panic!("unexpected {:?}", other.err().map(|_| ())),
        }
    }

    /// A clustered replica whose default config is not the run's hands the
    /// run back instead of waiting in place.
    #[tokio::test]
    async fn a_default_config_mismatch_hands_a_claimed_run_back() {
        let (state, _h) = scripted_state(true, Scripted::new());
        let mut rec = running_rec("dc");
        rec.default_base_digest = Some("feedfacefeedface".into());
        let bound = tokio::time::Instant::now() + Duration::from_secs(600);
        let r = reload_with_retry(
            &state,
            &rec,
            CSV_YAML,
            &CancellationToken::new(),
            None,
            bound,
        )
        .await;
        match r {
            Err(Terminal::HandBack { reason }) => {
                assert!(reason.contains("default config does not match"), "{reason}");
                assert!(reason.contains(crate::runtime::server::DEFAULT_CONFIG_CHANGED));
            }
            other => panic!("unexpected {:?}", other.err().map(|_| ())),
        }
    }

    #[tokio::test]
    async fn a_stopped_claimed_run_is_handed_back_or_finalized() {
        let (state, history) = scripted_state(true, Scripted::new());
        let rec = running_rec("sc");
        state.history().upsert(&rec).await.unwrap();
        stop_claimed(&state, &rec, Terminal::hand_back("late".into())).await;
        assert_eq!(
            history
                .released_runs
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        let now = state.history().get("sc").await.unwrap().unwrap();
        assert_eq!(now.status, RunStatus::Pending);
        // Any other stop ends the run instead.
        stop_claimed(&state, &rec, Terminal::cancelled()).await;
        let now = state.history().get("sc").await.unwrap().unwrap();
        assert_eq!(now.status, RunStatus::Cancelled);
        assert_eq!(
            history
                .released_runs
                .load(std::sync::atomic::Ordering::SeqCst),
            1,
            "a cancel is not released"
        );
    }

    #[tokio::test]
    async fn a_finalize_a_peer_already_made_is_discarded() {
        let mut s = Scripted::new();
        s.stale_finalize = true;
        let (state, history) = scripted_state(true, s);
        let mut rec = running_rec("fs");
        state.history().upsert(&rec).await.unwrap();
        rec.status = RunStatus::Completed;
        finalize_owned(&state, &rec, "done").await.unwrap();
        let stored = state.history().get("fs").await.unwrap().unwrap();
        assert_eq!(
            stored.status,
            RunStatus::Running,
            "the stale write was dropped"
        );
        write_pending(
            &state,
            &PendingFinalize::Shard {
                run_id: "fs".into(),
                shard_id: "0".into(),
                outcome: ShardOutcome::Failed,
                claim: ClaimToken::mint(),
                datasets: Vec::new(),
            },
        )
        .await
        .unwrap();
        assert!(history.shard_outcomes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_admission_the_history_answers_oddly_is_refused() {
        use crate::serve::history::AdmitOutcome;
        for clustered in [false, true] {
            let mut s = Scripted::new();
            s.admit = Some(|| Ok(AdmitOutcome::Exists));
            let (state, _h) = scripted_state(clustered, s);
            let err = submit(state.clone(), submit_request(None), admin_actor())
                .await
                .unwrap_err();
            assert!(
                matches!(&err, ServeError::Internal(m) if m.contains("already recorded")),
                "{clustered}: {err:?}"
            );

            let mut s = Scripted::new();
            s.admit = Some(|| Ok(AdmitOutcome::ClaimLost));
            let (state, _h) = scripted_state(clustered, s);
            let err = submit(state.clone(), submit_request(None), admin_actor())
                .await
                .unwrap_err();
            assert!(
                matches!(err, ServeError::IdempotencyInDoubt { .. }),
                "{clustered}: {err:?}"
            );

            let mut s = Scripted::new();
            s.admit = Some(|| Err(Hist::Backend("write refused".into())));
            let (state, _h) = scripted_state(clustered, s);
            let err = submit(state.clone(), submit_request(None), admin_actor())
                .await
                .unwrap_err();
            assert!(
                !matches!(err, ServeError::Internal(ref m) if m.contains("already recorded")),
                "{clustered}: {err:?}"
            );
            assert_eq!(state.registry().queued(), 0, "the reservation is released");
        }
    }

    #[tokio::test]
    async fn an_idempotency_claim_in_doubt_or_removed_is_answered_not_run() {
        let mut s = Scripted::new();
        s.claim = Some(|| Claim::InDoubt("other".into()));
        let (state, _h) = scripted_state(false, s);
        let err = submit(state.clone(), submit_request(Some("k")), admin_actor())
            .await
            .unwrap_err();
        match err {
            ServeError::IdempotencyInDoubt { retry_after_secs } => {
                assert_eq!(retry_after_secs, IDEM_RETRY_AFTER_SECS)
            }
            other => panic!("unexpected {other:?}"),
        }
        let mut s = Scripted::new();
        s.claim = Some(|| Claim::RunRemoved("other".into()));
        let (state, _h) = scripted_state(false, s);
        let err = submit(state.clone(), submit_request(Some("k")), admin_actor())
            .await
            .unwrap_err();
        assert!(
            matches!(&err, ServeError::NotFoundBecause(m) if m.contains("removed by retention")),
            "{err:?}"
        );
        assert_eq!(state.registry().queued(), 0);
    }

    async fn eventually_async<F: std::future::Future<Output = bool>>(mut f: impl FnMut() -> F) {
        for _ in 0..200 {
            if f().await {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("condition never held");
    }

    fn claimed_shard(run: &RunRecord) -> ClaimedShard {
        ClaimedShard {
            run_id: run.run_id.clone(),
            shard_id: "0".into(),
            descriptor: serde_json::json!({}),
            run: run.clone(),
            claim: ClaimToken::mint(),
        }
    }

    #[tokio::test]
    async fn a_shard_that_cannot_be_reloaded_here_is_handed_back() {
        let (state, history) = scripted_state(true, Scripted::new());
        let mut run = running_rec("sh");
        run.config_body = Some(CSV_YAML.into());
        run.default_base_digest = Some("feedfacefeedface".into());
        resume_claimed_shard(state.clone(), claimed_shard(&run), None);
        eventually_async(|| async {
            history
                .released_shards
                .load(std::sync::atomic::Ordering::SeqCst)
                == 1
        })
        .await;
        assert!(history.shard_outcomes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_shard_cancelled_while_it_reloads_is_finalized_cancelled() {
        let (state, history) = scripted_state(true, Scripted::new());
        let mut run = running_rec("sx");
        run.config_body = Some(CSV_YAML.into());
        resume_claimed_shard(state.clone(), claimed_shard(&run), None);
        // The task has not run yet: the cancel lands before its reload ends.
        assert_eq!(state.registry().cancel_run_shards("sx"), 1);
        eventually_async(|| async { history.shard_outcomes.lock().unwrap().len() == 1 }).await;
        assert!(matches!(
            history.shard_outcomes.lock().unwrap()[0],
            ShardOutcome::Cancelled
        ));
    }

    #[tokio::test]
    async fn a_shard_cancelled_while_it_waits_for_a_permit_is_finalized_cancelled() {
        let (state, history) = scripted_state(true, Scripted::new());
        let mut run = running_rec("sp");
        run.config_body = Some(CSV_YAML.into());
        let slots = crate::serve::test_support::test_config().max_concurrent_runs as u32;
        let held = state
            .semaphore()
            .clone()
            .acquire_many_owned(slots)
            .await
            .unwrap();
        resume_claimed_shard(state.clone(), claimed_shard(&run), None);
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert_eq!(state.registry().cancel_run_shards("sp"), 1);
        drop(held);
        eventually_async(|| async { history.shard_outcomes.lock().unwrap().len() == 1 }).await;
        assert!(matches!(
            history.shard_outcomes.lock().unwrap()[0],
            ShardOutcome::Cancelled
        ));
    }

    #[tokio::test]
    async fn a_shard_start_that_is_lost_or_refused_never_runs() {
        // Lost: a peer holds the row, nothing is written here.
        let mut s = Scripted::new();
        s.start_shard = Some(|| Ok(false));
        let (state, history) = scripted_state(true, s);
        let mut run = running_rec("sl");
        run.config_body = Some(CSV_YAML.into());
        resume_claimed_shard(state.clone(), claimed_shard(&run), None);
        eventually_async(|| async { state.registry().in_flight() == 0 }).await;
        assert_eq!(
            history
                .released_shards
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
        assert!(history.shard_outcomes.lock().unwrap().is_empty());
        // Refused: the claim is handed back.
        let mut s = Scripted::new();
        s.start_shard = Some(|| Err(Hist::Backend("corrupt".into())));
        let (state, history) = scripted_state(true, s);
        resume_claimed_shard(state.clone(), claimed_shard(&run), None);
        eventually_async(|| async {
            history
                .released_shards
                .load(std::sync::atomic::Ordering::SeqCst)
                == 1
        })
        .await;
        assert!(history.shard_outcomes.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_run_whose_start_is_refused_is_handed_back_not_executed() {
        let mut s = Scripted::new();
        s.start_owned = Some(|| Err(Hist::Backend("corrupt".into())));
        let (state, history) = scripted_state(true, s);
        let mut rec = running_rec("ro");
        rec.status = RunStatus::Pending;
        rec.config_body = Some(CSV_YAML.into());
        state.history().upsert(&rec).await.unwrap();
        resume_claimed_run(state.clone(), rec);
        eventually_async(|| async {
            history
                .released_runs
                .load(std::sync::atomic::Ordering::SeqCst)
                == 1
        })
        .await;
        let now = state.history().get("ro").await.unwrap().unwrap();
        assert_eq!(now.status, RunStatus::Pending);
        eventually_async(|| async { state.registry().in_flight() == 0 }).await;
    }
}

#[cfg(test)]
mod batch_a2_timeout_tests {
    use super::*;

    #[test]
    fn a_run_timeout_is_bounded_to_thirty_days() {
        assert!(check_run_timeout(None).is_ok());
        assert!(check_run_timeout(Some(1)).is_ok());
        assert!(check_run_timeout(Some(MAX_RUN_TIMEOUT_SECS)).is_ok());
        for bad in [0, MAX_RUN_TIMEOUT_SECS + 1, u64::MAX] {
            let e = check_run_timeout(Some(bad)).unwrap_err();
            assert!(e.contains("between 1 and 2592000"), "{e}");
        }
    }

    #[test]
    fn a_stored_timeout_of_any_size_never_panics_the_claim() {
        let mut rec = RunRecord::queued(
            "t".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        rec.timeout_secs = Some(u64::MAX);
        assert!(retry_deadline(&rec).is_none(), "no practical deadline");
        rec.timeout_secs = Some(30);
        assert!(retry_deadline(&rec).is_some());
        rec.timeout_secs = None;
        assert!(retry_deadline(&rec).is_none());
    }

    #[test]
    fn a_shard_timeout_is_what_is_left_of_the_runs_clock() {
        let now = Utc::now();
        let secs = |s: i64| chrono::TimeDelta::try_seconds(s).unwrap();
        assert_eq!(shard_timeout(None, Some(now), now), None);
        // No stamped start: the per-shard timer of an older coordinator.
        assert_eq!(
            shard_timeout(Some(60), None, now),
            Some(Duration::from_secs(60))
        );
        // Stamped: one wall-clock across every wave.
        assert_eq!(
            shard_timeout(Some(60), Some(now - secs(45)), now),
            Some(Duration::from_secs(15))
        );
        assert_eq!(
            shard_timeout(Some(60), Some(now - secs(600)), now),
            Some(Duration::ZERO),
            "an elapsed deadline ends the shard at once"
        );
        // A start in the future (clock step) is not negative time.
        assert_eq!(
            shard_timeout(Some(60), Some(now + secs(30)), now),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            shard_timeout(Some(u64::MAX), Some(now), now),
            Some(Duration::from_secs(u64::MAX))
        );
    }
}

#[cfg(test)]
mod batch_a2_bounds_tests {
    use super::*;

    #[test]
    fn request_text_is_bounded() {
        assert!(check_request_text(None, Some("k"), Some("n"), Some("r")).is_ok());
        let long = "k".repeat(MAX_IDEMPOTENCY_KEY_BYTES);
        assert!(check_request_text(None, Some(&long), None, None).is_ok());
        // A tenant's scope counts toward the cap.
        assert!(check_request_text(Some("acme"), Some(&long), None, None).is_err());
        assert!(
            check_request_text(None, Some(&format!("{long}x")), None, None)
                .unwrap_err()
                .contains("too long")
        );
        assert!(
            check_request_text(None, Some("a\0b"), None, None)
                .unwrap_err()
                .contains("NUL")
        );
        assert!(check_request_text(None, None, Some(&"n".repeat(257)), None).is_err());
        assert!(check_request_text(None, None, Some(&"n".repeat(256)), None).is_ok());
        assert!(check_request_text(None, None, None, Some(&"r".repeat(1025))).is_err());
    }
}
