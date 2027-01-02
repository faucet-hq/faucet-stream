//! The runtime operations of `faucet serve` (#887). The HTTP handlers, the
//! MCP tools, the triggers and change-request execution call these and
//! nothing below them: a config is loaded, trusted, gated, budgeted and
//! admitted here, in [`Stage`](super::Stage) order, and executed through
//! [`super::run`].

use super::{Origin, Principal};
use crate::config::PipelineConfig;
use crate::serve::error::ServeError;
use crate::serve::load::{ConfigFormat, LoadedSubmission};
use crate::serve::rbac::AuthContext;
use crate::serve::runner::{self, SubmitOutcome, SubmitRequest, SubmitResponse};
use crate::serve::state::ServerState;
use serde_json::Value;

// ── Stages ───────────────────────────────────────────────────────────────────

/// The config an operation loads.
#[derive(Debug, Clone, Copy)]
pub struct Submission<'a> {
    pub body: &'a str,
    pub format: ConfigFormat,
    /// Run only some of the config's rows (#741).
    pub selection: Option<&'a crate::select::SelectionRequest>,
    /// Apply run selection defaults to a matrix when no selector was supplied.
    pub apply_default_selection: bool,
    /// Where a trusted template body holds values a caller supplied for its
    /// params (#989): held to the caller reference policy.
    pub caller_fields: Option<&'a crate::params::CallerFields>,
    /// The stored data-flow policy versions to load under (#1043): a stored
    /// run keeps the versions it was admitted with. `None` = the newest.
    pub policy_pin: Option<&'a crate::serve::history::policies::PolicyPin>,
    /// Appended to the config's pipeline name once it is parsed (#1034): a
    /// delivery run's `<name>.<delivery short id>`.
    pub name_suffix: Option<&'a str>,
    /// The run is (or was) a feed delivery bound to a claimed range, so a
    /// `feed` source in its config is expected whoever passes the config.
    pub feed_bound: bool,
    /// The operation never reads the config's source (a plan, a DLQ replay,
    /// which swaps it), so an unbound `feed` source in it is harmless.
    pub source_unread: bool,
}

impl<'a> Submission<'a> {
    /// The whole config `body`.
    pub fn new(body: &'a str, format: ConfigFormat) -> Self {
        Self {
            body,
            format,
            selection: None,
            apply_default_selection: false,
            caller_fields: None,
            policy_pin: None,
            name_suffix: None,
            feed_bound: false,
            source_unread: false,
        }
    }

    /// For an operation that never reads the config's source.
    pub fn without_reading_source(mut self) -> Self {
        self.source_unread = true;
        self
    }

    /// As the feed delivery a run record or request describes (#1034): its
    /// pipeline name suffix, and whether it is bound to a feed range.
    pub fn delivering(mut self, name_suffix: Option<&'a str>, feed_bound: bool) -> Self {
        self.name_suffix = name_suffix;
        self.feed_bound = feed_bound;
        self
    }

    /// Under the policy versions a stored run was admitted with (#1043).
    /// `None` = not recorded: the newest versions apply.
    pub fn pinned(mut self, pin: Option<&'a crate::serve::history::policies::PolicyPin>) -> Self {
        self.policy_pin = pin;
        self
    }

    /// Narrowed to `selection`'s rows.
    pub fn selected(mut self, selection: Option<&'a crate::select::SelectionRequest>) -> Self {
        self.selection = selection;
        self
    }

    pub(crate) fn for_run(mut self) -> Self {
        self.apply_default_selection = true;
        self
    }

    /// With the values a caller supplied for the template's params (#989).
    pub fn with_caller_fields(mut self, fields: &'a crate::params::CallerFields) -> Self {
        self.caller_fields = (!fields.is_empty()).then_some(fields);
        self
    }
}

/// Which gates an operation passes after its config is loaded and trusted.
#[derive(Debug, Default, Clone)]
pub struct Gates {
    /// Refuse a config whose data-flow policy is violated (#702). Every
    /// operation that writes sets it.
    pub policy: bool,
    /// The caller's ceilings, merged into the config's own `budget:` (#703).
    pub budget: Option<faucet_core::BudgetSpec>,
    /// Admit the operation against its tenant's limits (#709); a no-op for
    /// a principal without a tenant.
    pub admit: bool,
}

impl Gates {
    /// The gates of an operation that writes: policy and tenant admission.
    pub fn writing() -> Self {
        Self {
            policy: true,
            budget: None,
            admit: true,
        }
    }
}

/// A tenant's admission guard: held until the operation is recorded.
#[cfg(feature = "tenants")]
pub type Admission = crate::serve::tenants::Admission;
/// No tenants in this build.
#[cfg(not(feature = "tenants"))]
pub type Admission = ();

/// A config past every gate.
pub struct Admitted {
    pub loaded: LoadedSubmission,
    /// The tenant's admission, while the caller records the operation.
    pub admission: Option<Admission>,
    /// The caller's and the tenant's ceilings (already merged into
    /// `loaded.cfg.budget`), for a body the caller stores.
    pub budget: Option<faucet_core::BudgetSpec>,
}

impl std::fmt::Debug for Admitted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Admitted")
            .field("rows", &self.loaded.nodes.len())
            .field("admitted", &self.admission.is_some())
            .field("budget", &self.budget)
            .finish()
    }
}

/// Load and trust a config for `principal`: parse it under the server's
/// default base and data-flow policy, screen it for the principal's origin,
/// bind its tenant scope and check its references (#881). No gate runs —
/// for a read (a plan, a status, a notification) only.
pub async fn load(
    state: &ServerState,
    principal: &Principal,
    sub: Submission<'_>,
) -> Result<LoadedSubmission, ServeError> {
    if sub.selection.is_some() && is_topology_body(sub.body, sub.format) {
        return Err(ServeError::BadConfig(
            crate::select::TOPOLOGY_REFUSAL.to_string(),
        ));
    }
    let scope = match principal.tenant() {
        None => None,
        Some(t) => Some(tenant_scope(state, t).await?),
    };
    // A triggers-file body is the operator's; `caller_fields` holds the sender's values.
    let caller = sub
        .caller_fields
        .map(|fields| crate::serve::load::CallerParams {
            fields,
            origin: state.caller_origin(),
        });
    // The server's policy, the tenant's on top, at the versions a stored run
    // was admitted with (#1043).
    #[cfg(feature = "policy")]
    let (policy, policy_pin) = {
        let (spec, pin) =
            crate::serve::policies::effective(state, principal.tenant(), sub.policy_pin).await?;
        (spec, Some(pin))
    };
    #[cfg(not(feature = "policy"))]
    let (policy, policy_pin): (
        Option<()>,
        Option<crate::serve::history::policies::PolicyPin>,
    ) = (None, None);
    let (default_base, default_base_digest) = state.default_base_snapshot();
    let references = state.references();
    let loading = crate::serve::load::load_submission_inputs(
        sub.body,
        sub.format,
        default_base.as_deref(),
        policy.as_ref(),
        principal.body_origin(),
        scope,
        &references,
        caller,
    );
    // Values a caller's config registers for redaction go to the caller set.
    let loaded = if principal.caller_body() {
        crate::secrets::registry::as_caller(loading).await
    } else {
        loading.await
    };
    let mut loaded = match loaded {
        Err(ServeError::Forbidden(m))
            if caller.is_some() && crate::serve::load::caller_refusal_target(&m).is_some() =>
        {
            let target = crate::serve::load::caller_refusal_target(&m).unwrap_or_default();
            crate::serve::audit::write_target_detail(
                state,
                &principal.actor(),
                "policy.denied",
                target.into(),
                crate::secrets::registry::redact_message(&m),
                "denied",
            )
            .await;
            return Err(ServeError::Forbidden(m));
        }
        other => other?,
    };
    loaded.policy_pin = policy_pin;
    loaded.default_base = default_base;
    loaded.default_base_digest = default_base_digest;
    if let Some(suffix) = sub.name_suffix {
        loaded.cfg.name = Some(delivery_pipeline_name(loaded.cfg.name.as_deref(), suffix));
    }
    if principal.caller_body() && !sub.feed_bound {
        let feeds = || loaded.nodes.iter().filter(|n| n.source.kind == FEED_KIND);
        let names_a_store = |n: &crate::expand::ExpandedNode| {
            FEED_PLACE_FIELDS
                .iter()
                .any(|f| n.source.config.get(f).is_some_and(|v| !v.is_null()))
        };
        let message = if !sub.source_unread && feeds().next().is_some() {
            Some(FEED_SOURCE_REFUSAL)
        } else if feeds().any(names_a_store) {
            Some(FEED_PLACE_REFUSAL)
        } else {
            None
        };
        if let Some(message) = message {
            return Err(ServeError::Unprocessable {
                message: message.to_string(),
                details: None,
            });
        }
    }
    if principal.caller_body() {
        let policy =
            crate::serve::host_identity::caller_policy(&state.references(), principal.tenant());
        if let Err(e) = crate::serve::host_identity::refuse(&loaded.cfg, &loaded.nodes, &policy) {
            crate::serve::audit::write_target_detail(
                state,
                &principal.actor(),
                "policy.denied",
                "host credentials".into(),
                e.to_string(),
                "denied",
            )
            .await;
            return Err(e);
        }
    }
    let default_selection = crate::select::SelectionRequest::default();
    let selection = sub.selection.or_else(|| {
        (sub.apply_default_selection && !loaded.is_topology()).then_some(&default_selection)
    });
    if let Some(sel) = selection {
        let nodes = std::mem::take(&mut loaded.nodes);
        let bad = |e: crate::error::CliError| {
            ServeError::BadConfig(crate::secrets::registry::redact(&e.to_string()).into_owned())
        };
        let auth = loaded.auth_catalog().map_err(bad)?;
        // Resolving the selection may call the source (discovery): under the
        // body's reference policy, like the load and the run.
        let refs = std::sync::Arc::new(
            state
                .references()
                .for_origin(principal.body_origin(), principal.tenant()),
        );
        loaded.nodes = faucet_core::http::with_reference_policy(
            refs,
            sel.apply_resolved(&loaded.cfg, nodes, &auth),
        )
        .await
        .map_err(bad)?;
    }
    Ok(loaded)
}

/// The connector kind of the `feed` source.
pub use crate::executor::FEED_KIND;

/// The `feed` source's fields that say where to read; only `faucet run` sets them.
const FEED_PLACE_FIELDS: &[&str] = &["store", "feed", "delivery"];

/// The refusal of a submitted config whose `feed` source names its own store.
pub const FEED_PLACE_REFUSAL: &str = "a `feed` source in a config sent to the server may not set \
     `store`, `feed` or `delivery`: the server binds a delivery to its feed";

/// The refusal of a submitted config that reads a feed (#1034).
pub const FEED_SOURCE_REFUSAL: &str = "a `feed` source runs only as a delivery of a feed: the      server binds it to a claimed range of events. Add this pipeline as a delivery of the feed      (a registered template), or run it with `faucet run` against the feed's store";

/// A delivery run's pipeline name: `<config name>.<suffix>`, `serve.<suffix>`
/// for a config with no name.
pub fn delivery_pipeline_name(name: Option<&str>, suffix: &str) -> String {
    format!("{}.{suffix}", name.unwrap_or("serve"))
}

/// Every stage up to execution: [`load`] (load + trust), then the policy
/// gate, the budget merge and tenant admission that `gates` names.
pub async fn admit(
    state: &ServerState,
    principal: &Principal,
    sub: Submission<'_>,
    gates: Gates,
) -> Result<Admitted, ServeError> {
    if gates.policy {
        refuse_while_unavailable(state)?;
    }
    let loaded = load(state, principal, sub).await?;
    admit_loaded(state, principal, loaded, gates).await
}

async fn admit_loaded(
    state: &ServerState,
    principal: &Principal,
    mut loaded: LoadedSubmission,
    gates: Gates,
) -> Result<Admitted, ServeError> {
    if gates.policy {
        // A refusal is the run's tenant's, whoever submitted it.
        let mut actor = principal.actor();
        if actor.tenant.is_none() {
            actor.tenant = principal.tenant().map(str::to_string);
        }
        policy_gate(state, &actor, &loaded).await?;
    }
    let mut budget = gates.budget;
    if let Some(b) = &budget {
        b.validate().map_err(ServeError::BadConfig)?;
    }
    let admission = match principal.tenant().filter(|_| gates.admit) {
        Some(t) => {
            let (admission, ceilings) = admit_tenant(state, t).await?;
            budget = match (budget, ceilings) {
                (Some(own), Some(t)) => Some(own.merge(&t)),
                (a, b) => a.or(b),
            };
            Some(admission)
        }
        None => None,
    };
    if let Some(extra) = &budget {
        merge_budget(&mut loaded.cfg, extra);
    }
    Ok(Admitted {
        loaded,
        admission,
        budget,
    })
}

/// The refusal of new work while the run history is unreachable (#1050).
pub const HISTORY_UNAVAILABLE: &str = "history unavailable: the run history is unreachable, so \
     this server admits no new work until it recovers; retry later";

/// Refuse a catalog or usage read while the run history is unreachable: the
/// in-memory fallback it would be served from is empty, and an empty answer is
/// not "nothing recorded" (#1168 R193, the same rule the CLI readers follow).
pub fn refuse_degraded_read(state: &ServerState) -> Result<(), ServeError> {
    if state.history().degraded() {
        return Err(ServeError::Unavailable(
            "history unavailable: the catalog store is unreachable, so this read would show the \
             empty in-memory fallback; retry later"
                .into(),
        ));
    }
    Ok(())
}

/// Refuse new work that writes while the run history is unreachable, or
/// before the `--policy` file has seeded the policy store (#1050): nothing is
/// admitted that the server could not record or check.
pub fn refuse_while_unavailable(state: &ServerState) -> Result<(), ServeError> {
    if state.history().degraded() {
        return Err(ServeError::Unavailable(HISTORY_UNAVAILABLE.into()));
    }
    #[cfg(feature = "policy")]
    if state.policy_seed_pending() {
        return Err(ServeError::Unavailable(
            "policy unavailable: the --policy file is not in the policy store yet (the run \
             history was unreachable at startup); retry later"
                .into(),
        ));
    }
    Ok(())
}

/// The stricter of the config's `budget:` and `extra`.
fn merge_budget(cfg: &mut PipelineConfig, extra: &faucet_core::BudgetSpec) {
    let kinds = crate::budget::sink_template_kinds(cfg);
    cfg.budget = Some(match cfg.budget.take() {
        Some(own) => own.merge_with(extra, &|name: &str| kinds.get(name).cloned()),
        None => extra.clone(),
    });
}

/// Admit work for `tenant`: it exists, is not suspended and is under its
/// concurrency limit; its per-run ceilings are returned.
#[cfg(feature = "tenants")]
pub(crate) async fn admit_tenant(
    state: &ServerState,
    tenant: &str,
) -> Result<(Admission, Option<faucet_core::BudgetSpec>), ServeError> {
    crate::serve::tenants::admit_inline(state, tenant).await
}

#[cfg(not(feature = "tenants"))]
pub(crate) async fn admit_tenant(
    _state: &ServerState,
    tenant: &str,
) -> Result<(Admission, Option<faucet_core::BudgetSpec>), ServeError> {
    Err(ServeError::BadConfig(format!(
        "work for tenant '{tenant}' refused: this server was built without the `tenants` feature"
    )))
}

#[cfg(feature = "tenants")]
async fn tenant_scope(
    state: &ServerState,
    tenant: &str,
) -> Result<std::sync::Arc<crate::serve::load::TenantScope>, ServeError> {
    crate::serve::tenants::scope(state, tenant)
        .await
        .map(std::sync::Arc::new)
}

#[cfg(not(feature = "tenants"))]
async fn tenant_scope(
    _state: &ServerState,
    tenant: &str,
) -> Result<std::sync::Arc<crate::serve::load::TenantScope>, ServeError> {
    Err(ServeError::BadConfig(format!(
        "run for tenant '{tenant}' refused: this server was built without the `tenants` feature"
    )))
}

/// Whether a submitted body is a topology config (`pipeline.nodes`).
fn is_topology_body(body: &str, format: ConfigFormat) -> bool {
    let doc: Option<Value> = match format {
        ConfigFormat::Yaml => crate::yaml::from_str(body).ok(),
        ConfigFormat::Json => serde_json::from_str(body).ok(),
    };
    doc.and_then(|d| d.pointer("/pipeline/nodes").cloned())
        .is_some_and(|n| match n {
            Value::Object(o) => !o.is_empty(),
            Value::Array(a) => !a.is_empty(),
            _ => false,
        })
}

/// Data-flow policy gate (#702): refuse a config that would move a labelled
/// column somewhere its rules forbid, audited as `policy.denied`.
async fn policy_gate(
    state: &ServerState,
    actor: &AuthContext,
    loaded: &LoadedSubmission,
) -> Result<(), ServeError> {
    #[cfg(feature = "policy")]
    if let Some(spec) = loaded.cfg.policy.as_ref() {
        let report = if loaded.is_topology() {
            crate::policy::evaluate_topology(spec, &loaded.cfg)
        } else {
            crate::policy::evaluate_nodes(spec, &loaded.nodes, &Default::default())
        }
        .map_err(|e| ServeError::BadConfig(e.to_string()))?;
        if report.violated() {
            let merged = serde_json::to_value(&loaded.cfg).unwrap_or(Value::Null);
            let fp = crate::serve::idempotency::fingerprint(&merged, loaded.cfg.name.as_deref());
            let pipeline = crate::exec_metrics::pipeline_label(
                loaded.tenant.as_deref().map(|t| t.values.id.as_str()),
                loaded.cfg.name.as_deref().unwrap_or("serve"),
            );
            crate::policy::record_metrics(&pipeline, &report);
            crate::serve::audit::record_detail(
                state,
                actor,
                "policy.denied",
                None,
                Some(fp),
                Some(format!("pipeline:{pipeline}")),
                crate::serve::policies::refusal_detail(
                    "submit",
                    report.all_violations().next(),
                    "refused",
                ),
                "denied",
            )
            .await;
            return Err(ServeError::policy_refusal(
                format!(
                    "{} violation(s) — {}",
                    report.violations,
                    report
                        .all_violations()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join("; ")
                ),
                serde_json::to_value(&report).ok(),
            ));
        }
    }
    #[cfg(not(feature = "policy"))]
    let _ = (state, actor, loaded);
    Ok(())
}

/// The config a stored run re-executes (a cluster claim, a shard): its own
/// body, tenant and selection, trusted, with no gate — it passed them when
/// it was submitted.
pub async fn reload(
    state: &ServerState,
    rec: &crate::serve::history::RunRecord,
    body: &str,
) -> Result<LoadedSubmission, ServeError> {
    check_default_base(state, rec)?;
    let principal = Principal::stored(state, AuthContext::runtime(), rec);
    let opened = crate::serve::sealed::open_body(state, &rec.run_id, body)?;
    let body = crate::serve::sealed::unseal(state, &rec.run_id, &opened).await?;
    // A run stored by an earlier release may carry a `state.config` key the
    // backend ignored; it passed submission then, so the claim warns (E-C-2).
    let loaded = crate::expand::lenient_keys_async(load(
        state,
        &principal,
        Submission::new(&body, rec.config_format.unwrap_or_default())
            .selected(rec.selection.as_ref())
            .for_run()
            .with_caller_fields(&rec.caller_params)
            .pinned(rec.policy_pin.as_ref())
            .delivering(rec.pipeline_name_suffix.as_deref(), rec.feed.is_some()),
    ))
    .await?;
    check_dynamic_rows(state, &loaded, rec.dynamic_rows_digest.as_deref()).await?;
    Ok(loaded)
}

/// How long a claimed run waits for this server's `--default-config` to match
/// the one it was admitted under before it fails. A reload reaches one server
/// at a time, so during a default-config rollout a mismatch is usually this
/// server not having reloaded yet; the claim retries in place meanwhile.
const DEFAULT_BASE_GRACE: std::time::Duration = std::time::Duration::from_secs(300);

/// A stored run executes on whichever replica claims it, but its config was
/// merged with the `--default-config` of the replica that admitted it. A
/// replica whose default config is another document would run the same body
/// against other defaults (another sink, state store, transforms). Within
/// [`DEFAULT_BASE_GRACE`] of the first mismatch the load is retried (an
/// unavailable answer: the claim loop retries it, and this server may reload
/// meanwhile); past it the run fails and must be submitted again (#1168,
/// R300). A record without a digest (a run admitted by an older release, or
/// without a default config) is run as before.
fn check_default_base(
    state: &ServerState,
    rec: &crate::serve::history::RunRecord,
) -> Result<(), ServeError> {
    check_default_base_within(state, rec, DEFAULT_BASE_GRACE)
}

/// When this process first saw each run's default config mismatch.
static FIRST_MISMATCH: std::sync::LazyLock<dashmap::DashMap<String, std::time::Instant>> =
    std::sync::LazyLock::new(dashmap::DashMap::new);

/// Forget a run's mismatch clock (the run ended or was cancelled here).
pub fn forget_default_base_mismatch(run_id: &str) {
    FIRST_MISMATCH.remove(run_id);
}

/// Drop the mismatch clocks that are older than `max_age` and whose run is not
/// live on this instance (#1190, SERVE-CORE-L20). A handed-back run keeps its
/// entry on purpose, so a run nobody matches eventually fails instead of
/// bouncing; pruning only bounds how long the entry of a run that never came
/// back lives. A pruned run that returns starts one fresh grace. Returns how
/// many entries were removed.
pub fn prune_default_base_mismatches(
    max_age: std::time::Duration,
    live: &std::collections::BTreeSet<String>,
) -> usize {
    let before = FIRST_MISMATCH.len();
    FIRST_MISMATCH.retain(|run_id, since| since.elapsed() < max_age || live.contains(run_id));
    before.saturating_sub(FIRST_MISMATCH.len())
}

/// How long a mismatch clock outlives its run: two graces.
pub const DEFAULT_BASE_MISMATCH_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(600);

/// The marker a mismatch answer starts with, so the claim loop can hand the
/// run back to a replica that matches instead of waiting in place.
pub const DEFAULT_CONFIG_CHANGED: &str = "default_config_changed:";

fn check_default_base_within(
    state: &ServerState,
    rec: &crate::serve::history::RunRecord,
    grace: std::time::Duration,
) -> Result<(), ServeError> {
    let Some(admitted) = rec.default_base_digest.as_deref() else {
        return Ok(());
    };
    let current = state.default_base_digest();
    if current.as_deref() == Some(admitted) {
        FIRST_MISMATCH.remove(&rec.run_id);
        return Ok(());
    }
    let short = |d: Option<&str>| d.map_or("none".to_string(), |d| d.chars().take(12).collect());
    let since = *FIRST_MISMATCH
        .entry(rec.run_id.clone())
        .or_insert_with(std::time::Instant::now);
    // A live member that has the run's default config can run it: the claim
    // hands the run back so that member takes it, and the run does not fail
    // while one exists.
    let peer_has_it = state
        .cluster()
        .live_members()
        .iter()
        .any(|m| m.default_base() == Some(admitted));
    if peer_has_it || since.elapsed() < grace {
        return Err(ServeError::Unavailable(format!(
            "{DEFAULT_CONFIG_CHANGED} this server's --default-config is not the one the run was \
             admitted under; {}",
            if peer_has_it {
                "another member has it"
            } else {
                "retrying"
            }
        )));
    }
    FIRST_MISMATCH.remove(&rec.run_id);
    tracing::warn!(
        run_id = %rec.run_id,
        admitted = %short(Some(admitted)),
        current = %short(current.as_deref()),
        "a claimed run was admitted under a different --default-config; failing it"
    );
    Err(ServeError::Unprocessable {
        message: "default_config_changed: the run was admitted under a different \
                  --default-config than this server has; submit it again"
            .into(),
        details: None,
    })
}

fn has_dynamic_rows(loaded: &LoadedSubmission) -> Result<bool, ServeError> {
    crate::dynamic_fanout::find_fanout_source(&loaded.cfg)
        .map(|source| source.is_some())
        .map_err(|error| ServeError::BadConfig(error.to_string()))
}

pub(crate) fn dynamic_rows_digest(loaded: &LoadedSubmission) -> Result<Option<String>, ServeError> {
    if !has_dynamic_rows(loaded)? {
        return Ok(None);
    }
    use sha2::{Digest, Sha256};
    let mut ids: Vec<_> = loaded.nodes.iter().map(|node| node.id.as_str()).collect();
    ids.sort_unstable();
    let material =
        serde_json::to_vec(&ids).map_err(|error| ServeError::Internal(error.to_string()))?;
    Ok(Some(format!("{:x}", Sha256::digest(material))))
}

async fn check_dynamic_rows(
    state: &ServerState,
    loaded: &LoadedSubmission,
    admitted: Option<&str>,
) -> Result<(), ServeError> {
    let current = dynamic_rows_digest(loaded)?;
    // A run recorded without a digest was enqueued by a replica from before the
    // digest existed. That is only possible while such a replica can still be
    // running: once every live member records digests, a missing one is
    // refused rather than trusted.
    let tolerate_missing = admitted.is_none()
        && current.is_some()
        && !members_have(state, crate::serve::history::CAP_DYNAMIC_ROWS_PIN)
            .await
            .map_err(ServeError::from)?;
    if tolerate_missing {
        tracing::warn!(
            "running a stored run that has no generated-row digest (a replica without the digest is still a member)"
        );
    }
    dynamic_rows_verdict(current.as_deref(), admitted, tolerate_missing)
}

fn dynamic_rows_verdict(
    current: Option<&str>,
    admitted: Option<&str>,
    tolerate_missing: bool,
) -> Result<(), ServeError> {
    if admitted.is_none() && (current.is_none() || tolerate_missing) {
        return Ok(());
    }
    if current == admitted {
        return Ok(());
    }
    Err(ServeError::Unprocessable {
        message: "generated row selection differs from the admitted run or was admitted without \
                  one; submit a new run"
            .into(),
        details: None,
    })
}

// ── Governance ───────────────────────────────────────────────────────────────

/// What one execution of an admitted run needs beyond its config.
pub struct GovernedRun {
    pub run_id: String,
    pub auth: crate::auth_catalog::AuthCatalog,
    pub clock: chrono::DateTime<chrono::FixedOffset>,
    pub cancel: tokio_util::sync::CancellationToken,
    pub concurrency: Option<usize>,
    /// One shard of a source-sharded run (#230).
    pub shard: Option<faucet_core::ShardSpec>,
    /// When the run started, for a shard: its budget's records and bytes are
    /// granted from the run's ledger in the history and its deadline is the
    /// run's, so every shard on every replica shares one budget.
    pub run_started: Option<chrono::DateTime<chrono::Utc>>,
    #[cfg(feature = "notify")]
    pub notifier: Option<std::sync::Arc<crate::notify::Notifier>>,
    /// Record the run in the Data Movement Catalog (whole runs only).
    pub catalog: bool,
    /// How a `feed` source of this run reads (#1034): refused, or bound to
    /// the delivery's claimed range.
    pub feed: crate::executor::FeedRun,
}

/// The governed execution options of a server run: its budget (the
/// config's merged with its tenant's limits), state namespace, resilience,
/// lineage, pricing and catalog — the governance stage. Every run and shard
/// the server executes takes its options from here.
pub fn governed_options(
    state: &ServerState,
    cfg: &PipelineConfig,
    tenant: Option<&crate::serve::load::TenantScope>,
    run: GovernedRun,
) -> Result<crate::executor::ExecuteOptions, String> {
    let resilience = match &cfg.resilience {
        Some(spec) => Some(spec.to_policy().map_err(|e| format!("resilience: {e}"))?),
        None => None,
    };
    #[cfg(feature = "lineage")]
    let lineage = crate::lineage_glue::build_emitter(cfg.lineage.as_ref())
        .map_err(|e| format!("lineage: {e}"))?;
    let usage = runner::usage_options(cfg).map_err(|e| format!("usage: {e}"))?;
    #[cfg(not(feature = "catalog"))]
    let _ = run.catalog;
    let budget = run_budget(cfg, tenant);
    let budget_state = match (&budget, run.shard.is_some(), run.run_started) {
        (Some(spec), true, Some(started)) if !spec.is_empty() => {
            Some(crate::serve::budget_ledger::shard_budget_state(
                state.history(),
                &run.run_id,
                spec,
                started,
            ))
        }
        _ => None,
    };
    Ok(crate::executor::ExecuteOptions {
        legacy_state_writes: state.cluster().legacy_state_writes(),
        force_lease: false,
        pipeline_name: cfg.name.clone().unwrap_or_else(|| "serve".to_string()),
        // Correlates notifications to the submitted run (#480).
        run_id: Some(run.run_id.clone()),
        execution: cfg.execution.clone(),
        // A stored run written before the ceiling (or by a peer with a higher
        // one) never exceeds this server's (#1190, SERVE-CORE-L18).
        concurrency: run.concurrency.map(|n| n.min(state.max_run_concurrency())),
        dry_run: false,
        limit: None,
        state_path_override: None,
        state_scope: tenant.map(|t| t.state_scope()).unwrap_or_default(),
        shard: run.shard,
        auth: run.auth,
        clock: run.clock,
        cancel: Some(run.cancel),
        resilience,
        sla: cfg.sla.clone(),
        reconcile: cfg.reconcile.clone(),
        verify: cfg.verify.clone(),
        rollback: cfg.rollback.clone(),
        #[cfg(feature = "lineage")]
        lineage,
        #[cfg(feature = "lineage")]
        lineage_cfg: cfg.lineage.clone(),
        #[cfg(feature = "notify")]
        notifier: run.notifier,
        #[cfg(feature = "catalog")]
        catalog: run.catalog.then(|| crate::catalog::CatalogHandle {
            store: state.history(),
            run_id: Some(run.run_id.clone()),
            sample_records: crate::catalog::DEFAULT_SAMPLE_RECORDS,
            annotations: Vec::new(),
            tenant: tenant.map(|t| t.values.id.clone()),
        }),
        budget_state,
        usage,
        budget,
        feed: run.feed,
    })
}

/// The per-run budget: the config's own `budget:` merged with the tenant's
/// limits (the stricter of each ceiling).
fn run_budget(
    cfg: &PipelineConfig,
    tenant: Option<&crate::serve::load::TenantScope>,
) -> Option<faucet_core::BudgetSpec> {
    match (cfg.budget.clone(), tenant.and_then(|t| t.budget.clone())) {
        (Some(a), Some(b)) => {
            let kinds = crate::budget::sink_template_kinds(cfg);
            Some(a.merge_with(&b, &|name: &str| kinds.get(name).cloned()))
        }
        (a, b) => a.or(b),
    }
}

// ── submit / run / cancel ────────────────────────────────────────────────────

/// How a submission meets `--require-approval run` (#703).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Approval {
    /// The server's requirement and the request's own `require_approval`.
    Required,
    /// A standing approval (a trigger declared in the server's triggers
    /// file): only the request's own `require_approval` asks for one.
    Standing,
}

/// The prefix of a server-generated replay id.
const REPLAY_ID_PREFIX: &str = "dlq-replay-";

/// Refuse a caller-chosen replay id that is not `[A-Za-z0-9._-]{1,128}`, holds
/// `::` (shard entries of the run registry are keyed `run::shard`), or
/// imitates a generated id (`dlq-replay-` followed by anything but a UUID)
/// (#1190, SERVE-CORE-L19).
pub(crate) fn check_replay_id(id: &str) -> Result<(), String> {
    let shape_ok = !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !shape_ok {
        return Err("id must be 1 to 128 characters of letters, digits, '.', '_' and '-'".into());
    }
    if let Some(rest) = id.strip_prefix(REPLAY_ID_PREFIX)
        && uuid::Uuid::parse_str(rest).is_err()
    {
        return Err(format!(
            "id must not start with '{REPLAY_ID_PREFIX}' unless it is a generated replay id"
        ));
    }
    Ok(())
}

/// The run a request with `digest` under `key` replays, when the server can
/// tell without loading the config: every member records and trusts request
/// digests, the key's claim is this request's, and its run is still there
/// and visible to the caller. Any failure falls back to the full path.
async fn replay_by_digest(
    state: &ServerState,
    principal: &Principal,
    key: &str,
    digest: &str,
) -> Option<SubmitResponse> {
    match members_have(state, crate::serve::history::CAP_IDEM_REQUEST_DIGEST).await {
        Ok(true) => {}
        _ => return None,
    }
    let scoped = runner::idempotency_scope(principal.tenant(), key);
    let run_id = match state
        .history()
        .idempotency_by_digest(&scoped, digest, state.idempotency_retention())
        .await
    {
        Ok(found) => found?,
        Err(e) => {
            tracing::debug!(error = %e, "idempotency digest lookup failed; taking the full path");
            return None;
        }
    };
    let replay = runner::replay_response(state, &principal.actor(), &run_id)
        .await
        .ok()?;
    crate::serve::metrics::record_idempotency_hit();
    Some(replay)
}

/// The hosts an operator wrote into the body of `req` when it is a tenant's
/// run of an operator's template; `None` for any other run.
fn operator_hosts_of(principal: &Principal, req: &SubmitRequest) -> Option<Vec<String>> {
    if principal.tenant().is_none()
        || principal.caller_body()
        || !req.trusted_config
        || req.server_file
        || !matches!(principal.origin(), Origin::Trusted)
    {
        return None;
    }
    let doc: serde_json::Value = match ConfigFormat::from(req.config_format) {
        ConfigFormat::Json => serde_json::from_str(&req.config).ok()?,
        ConfigFormat::Yaml => crate::yaml::from_str(&req.config).ok()?,
    };
    Some(crate::serve::load::operator_written_hosts(
        &doc,
        &req.caller_fields,
    ))
}

/// Submit a run: approval first (a change request instead, when one is
/// required), then every stage, then the run is queued — or stored pending
/// for a cluster peer — and executed through [`super::run`].
pub async fn submit(
    state: &ServerState,
    principal: &Principal,
    mut req: SubmitRequest,
    approval: Approval,
) -> Result<SubmitOutcome, ServeError> {
    if !req.server_key {
        crate::serve::runner::refuse_reserved_idempotency_key(req.idempotency_key.as_deref())?;
    }
    // A malformed request field is refused before anything is queued or
    // proposed, so a change request never waits for approval only to fail
    // when it executes.
    crate::serve::runner::resolve_clock(req.clock.as_deref(), chrono::Utc::now())?;
    crate::serve::history::labels::check_submitted(&req.labels, req.trusted_config).map_err(
        |message| ServeError::Unprocessable {
            message,
            details: None,
        },
    )?;
    // `0` is rejected rather than clamped: it would mean "no connections"
    // (#610).
    if req.concurrency == Some(0) {
        return Err(ServeError::Unprocessable {
            message: "concurrency must be greater than 0 — it is a connection/fetch count, not a `0 = unlimited` sentinel"
                .into(),
            details: None,
        });
    }
    let ceiling = state.max_run_concurrency();
    if req.concurrency.is_some_and(|n| n > ceiling) {
        return Err(ServeError::Unprocessable {
            message: format!(
                "concurrency {} is above this server's ceiling of {ceiling} \
                 (--max-run-concurrency)",
                req.concurrency.unwrap_or_default()
            ),
            details: None,
        });
    }
    runner::check_request_text(
        principal.tenant(),
        req.idempotency_key.as_deref(),
        req.name.as_deref(),
        req.reason.as_deref(),
    )
    .map_err(|message| ServeError::Unprocessable {
        message,
        details: None,
    })?;
    if let Some(p) = req.pool.as_deref() {
        crate::serve::pools::resolve(Some(p), None)?;
    }
    // The request's `depends_on` edges (#960) join the config's own before
    // anything reads it: the change-request plan, the load (expansion and
    // the selection check them like declared edges), the stored body a peer
    // re-runs and the idempotency fingerprint.
    apply_request_dependencies(&mut req)?;
    let gated = req.approved_change.is_none()
        && (req.require_approval
            || (approval == Approval::Required
                && state.requires_approval(crate::serve::changes::ChangeKind::Run)));
    if gated {
        if let Some(cb) = req.callback.as_ref() {
            cb.reject_persisted_headers(state.persistent_history())
                .map_err(|message| ServeError::Unprocessable {
                    message,
                    details: None,
                })?;
        }
        let reason = req.reason.clone();
        let budget = req.budget.clone();
        let payload =
            serde_json::to_value(&req).map_err(|e| ServeError::Internal(e.to_string()))?;
        let change = crate::serve::changes::create(
            state,
            &principal.actor(),
            crate::serve::changes::NewChange {
                kind: crate::serve::changes::ChangeKind::Run,
                payload,
                reason,
                budget,
                trusted_config: req.trusted_config,
                caller_params: req.caller_fields.clone(),
            },
        )
        .await?;
        return Ok(SubmitOutcome::PendingApproval(Box::new(change)));
    }
    // A draining server takes no new work (#789 SERVE-25).
    if state.is_draining() {
        return Err(ServeError::Draining);
    }
    // The selection names the run (#741): a label, so part of the
    // idempotency fingerprint.
    if let Some(sel) = &req.selection {
        req.labels
            .entry(crate::select::LABEL_SELECTION.to_string())
            .or_insert_with(|| sel.canonical());
    }
    if let Some(deps) = req.depends_on.as_ref().filter(|d| !d.is_empty()) {
        req.labels.insert(
            crate::run_deps::LABEL_DEPENDS_ON.to_string(),
            crate::serve::history::labels::clamp_value(&deps.canonical()),
        );
    }
    // A tenant's run of the operator's template may reach the hosts the
    // operator wrote into it although they are private; a host a param or a
    // tenant connection supplied stays refused.
    let hosts = operator_hosts_of(principal, &req);
    let hosted;
    let principal = match hosts {
        Some(h) => {
            hosted = principal.clone().with_operator_hosts(h);
            &hosted
        }
        None => principal,
    };
    // A replay of a request the server already accepted is answered from its
    // stored digest, before the config is loaded, its secrets fetched or the
    // tenant's admission counted (#1190, SERVE-CORE-L13). Only an exact digest
    // match for the run that made the claim short-circuits; anything else
    // takes the full path, whose claim decides replay or conflict.
    req.request_digest = runner::request_digest(state, principal, &req);
    if let (Some(digest), Some(key)) = (&req.request_digest, &req.idempotency_key)
        && let Some(replay) = replay_by_digest(state, principal, key, digest).await
    {
        return Ok(SubmitOutcome::Accepted(replay));
    }
    let admitted = admit(
        state,
        principal,
        Submission::new(&req.config, req.config_format.into())
            .selected(req.selection.as_ref())
            .for_run()
            .with_caller_fields(&req.caller_fields)
            .delivering(req.pipeline_name_suffix.as_deref(), req.feed.is_some()),
        Gates {
            policy: true,
            budget: req.budget.take(),
            admit: true,
        },
    )
    .await?;
    if state.cluster().enabled() && has_dynamic_rows(&admitted.loaded)? {
        require_member_capability(
            state,
            crate::serve::history::CAP_DYNAMIC_ROWS_PIN,
            "all cluster members must support pinned dynamic rows before submitting this run",
        )
        .await?;
    }
    // Needs every member to check the server identity at client build.
    if crate::serve::host_identity::members_must_check(
        principal.caller_body(),
        principal.tenant(),
        &state.references(),
        crate::serve::host_identity::checked_at_runtime(
            &admitted.loaded.cfg,
            &admitted.loaded.nodes,
        ),
    ) {
        require_member_capability(
            state,
            crate::serve::history::CAP_HOST_CREDENTIALS,
            crate::serve::host_identity::MEMBER_REFUSAL,
        )
        .await?;
    }
    // A tenant's run of an operator's template is confined at run time by the
    // host list stored with it: a member that does not know the list would
    // run it unconfined, or (reading a missing list as empty) refuse the
    // operator's own hosts.
    if needs_tenant_runtime_policy(principal) {
        require_member_capability(
            state,
            crate::serve::history::CAP_TENANT_RUNTIME_POLICY,
            TENANT_RUNTIME_POLICY_REFUSAL,
        )
        .await?;
    }
    // A caller's listener needs every member to enforce `--allow-listen`.
    if principal.caller_body() {
        let topology = admitted
            .loaded
            .nodes
            .is_empty()
            .then(|| serde_json::to_value(&admitted.loaded.cfg).ok())
            .flatten();
        if crate::serve::listen::opens_listener(topology.as_ref(), &admitted.loaded.nodes) {
            require_member_capability(
                state,
                crate::serve::history::CAP_REFERENCE_KINDS_V2,
                REFERENCE_KINDS_REFUSAL,
            )
            .await?;
        }
        if crate::serve::load::uses_pin_switch(topology.as_ref(), &admitted.loaded.nodes) {
            require_member_capability(
                state,
                crate::serve::history::CAP_REFERENCE_KINDS_V2,
                PIN_SERVERS_REFUSAL,
            )
            .await?;
        }
    }
    // The execution pool (#957): the request's, else the config's, else
    // `default` — refused when no replica would run it.
    let pool =
        crate::serve::pools::resolve(req.pool.as_deref(), admitted.loaded.cfg.pool.as_deref())?;
    crate::serve::pools::admit(state, &pool).await?;
    // A run under a policy waits until every cluster member enforces the
    // versions it is pinned to (#1051).
    if admitted
        .loaded
        .policy_pin
        .as_ref()
        .is_some_and(|p| !p.is_empty())
    {
        require_member_capability(
            state,
            crate::serve::history::CAP_POLICY_PIN,
            POLICY_PIN_REFUSAL,
        )
        .await?;
    }
    // A budgeted sharded run waits until every member counts its shards
    // against one run ledger: an older member would give each shard the
    // whole budget.
    if admitted.budget.as_ref().is_some_and(|b| !b.is_empty())
        && admitted.loaded.cfg.shard.is_some()
    {
        require_member_capability(
            state,
            crate::serve::history::CAP_RUN_BUDGET,
            RUN_BUDGET_REFUSAL,
        )
        .await?;
    }
    req.pool = Some(pool);
    // The stored body (what a cluster peer re-runs) carries the ceilings too.
    req.budget = admitted.budget.clone();
    let req = runner::apply_request_budget(req)?;
    runner::enqueue(state, principal, admitted, req)
        .await
        .map(SubmitOutcome::Accepted)
}

/// The refusal while a cluster member does not hold a caller's listener to
/// `--allow-listen`.
pub const REFERENCE_KINDS_REFUSAL: &str = "listener unavailable: a cluster member does not \
     check where a submitted config may open a listener; finish the rolling upgrade, then retry";

/// The refusal while a cluster member does not keep a submitted config's
/// clients on the servers it names.
pub const PIN_SERVERS_REFUSAL: &str = "server pinning unavailable: a cluster member does not \
     keep a submitted config's clients on the servers it names; finish the rolling upgrade, \
     then retry";

/// The refusal while a cluster member does not count a sharded run's budget
/// against the run's ledger.
pub const RUN_BUDGET_REFUSAL: &str = "run budget unavailable: a cluster member counts a \
     sharded run's budget per shard; finish the rolling upgrade, then retry";

/// The refusal while a cluster member does not enforce policy pins (#1051).
/// The refusal while a cluster member does not confine a tenant's runs.
pub const TENANT_RUNTIME_POLICY_REFUSAL: &str = "tenant runs unavailable: a cluster member does not \
     confine a tenant's run to the hosts its template names; finish the rolling upgrade, then retry";

/// Whether `principal`'s run carries the tenant runtime confinement
/// ([`crate::serve::history::RunRecord::operator_hosts`]): a tenant's run of
/// an operator's body.
fn needs_tenant_runtime_policy(principal: &Principal) -> bool {
    principal.tenant().is_some() && !principal.caller_body() && principal.operator_hosts().is_some()
}

pub const POLICY_PIN_REFUSAL: &str = "policy unavailable: a cluster member does not enforce the \
     policy versions a run is admitted under; finish the rolling upgrade, then retry";

/// Refuse with `refusal` (503) while any live cluster member lacks `cap`. A
/// member that advertises nothing counts as lacking it; the membership is
/// re-read before refusing.
pub async fn require_member_capability(
    state: &ServerState,
    cap: &str,
    refusal: &str,
) -> Result<(), ServeError> {
    if members_have(state, cap).await.map_err(ServeError::from)? {
        return Ok(());
    }
    Err(ServeError::Unavailable(refusal.to_string()))
}

/// Whether every live cluster member advertises `cap` (always, on a single
/// server). The membership is re-read before answering no.
pub async fn members_have(
    state: &ServerState,
    cap: &str,
) -> Result<bool, crate::serve::history::HistoryError> {
    let cluster = state.cluster();
    if !cluster.enabled() || cluster.live_members().iter().all(|m| m.has(cap)) {
        return Ok(true);
    }
    let members = state.history().live_instances(cluster.member_ttl()).await?;
    if members.iter().all(|m| m.has(cap)) {
        cluster.set_live_members(members);
        return Ok(true);
    }
    Ok(false)
}

/// Fold a request's `depends_on` (#960) into its config text. A body that
/// already holds every edge (a materialized template) is left as written.
fn apply_request_dependencies(req: &mut SubmitRequest) -> Result<(), ServeError> {
    let Some(deps) = req.depends_on.as_ref() else {
        return Ok(());
    };
    let json = req.config_format == runner::ConfigFormatWire::Json;
    let rewritten = deps.apply_to_text(&req.config, json).map_err(|e| {
        ServeError::BadConfig(crate::secrets::registry::redact(&e.to_string()).into_owned())
    })?;
    if let Some(text) = rewritten {
        req.config = text;
        req.config_format = runner::ConfigFormatWire::Json;
        // The persisted sealed body is what a peer runs, so it carries the edges too.
        if let Some(sp) = req.sealed_params.take() {
            req.sealed_params = crate::serve::sealed::tokenize(&req.config, sp.values())
                .map_err(ServeError::Internal)?;
        }
    }
    Ok(())
}

impl SubmitOutcome {
    /// The accepted run; an unexpected pending change is an internal error
    /// for a caller that never asks for approval.
    pub fn accepted(self) -> Result<SubmitResponse, ServeError> {
        match self {
            SubmitOutcome::Accepted(r) => Ok(r),
            SubmitOutcome::PendingApproval(c) => Err(ServeError::Internal(format!(
                "submission became change request {} where no approval was asked for",
                c.id
            ))),
        }
    }
}

/// What [`cancel`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelOutcome {
    /// A cancel was requested (or a pending run cancelled outright).
    Requested,
    /// The run had already finished, or is finishing: nothing to do.
    Finished,
}

/// Cancel a run (or a DLQ replay) the principal may see: its local token
/// when this instance runs it, else — in a cluster — the pending run itself
/// or a flag its owner picks up.
pub async fn cancel(
    state: &ServerState,
    principal: &Principal,
    id: &str,
) -> Result<CancelOutcome, ServeError> {
    let actor = principal.actor();
    if actor.tenant.is_some() {
        // A run this instance executes is checked from its own registration,
        // so its tenant can cancel it while the history is unreachable (#1050).
        let tenant = match state.registry().tenant_of(id) {
            Some(t) => t,
            None => {
                state
                    .history()
                    .get(id)
                    .await
                    .map_err(ServeError::from)?
                    .ok_or(ServeError::NotFound)?
                    .tenant
            }
        };
        if !actor.sees_tenant(tenant.as_deref()) {
            return Err(ServeError::NotFound);
        }
    }
    if state.registry().cancel(id) {
        crate::serve::audit::write(
            state,
            &actor,
            "run.cancel",
            Some(id.to_string()),
            None,
            "ok",
        )
        .await;
        if state.cluster().enabled() {
            persist_local_cancel(state, id).await;
        }
        return Ok(CancelOutcome::Requested);
    }
    let rec = state
        .history()
        .get(id)
        .await
        .map_err(ServeError::from)?
        .ok_or(ServeError::NotFound)?;
    if rec.status.is_terminal() {
        return Ok(CancelOutcome::Finished);
    }
    if state.cluster().enabled() {
        if state
            .history()
            .cancel_pending(id)
            .await
            .map_err(ServeError::from)?
        {
            crate::serve::audit::write(
                state,
                &actor,
                "run.cancel",
                Some(id.to_string()),
                None,
                "ok",
            )
            .await;
            if !state.history().durable_completion_callbacks() {
                match state.history().get(id).await {
                    Ok(Some(rec)) => crate::serve::callback::fire(&rec).await,
                    Ok(None) => {}
                    Err(e) => tracing::warn!(
                        run_id = %id,
                        error = %e,
                        "could not read cancelled run for its completion callback"
                    ),
                }
            }
            return Ok(CancelOutcome::Requested);
        }
        // Running on a peer: flag it; the peer cancels on its next tick.
        state
            .history()
            .request_cancel(id)
            .await
            .map_err(ServeError::from)?;
        if rec.status == crate::serve::history::RunStatus::Sharded {
            runner::maybe_finalize_parent(state, id).await;
        }
        crate::serve::audit::write(
            state,
            &actor,
            "run.cancel",
            Some(id.to_string()),
            None,
            "ok",
        )
        .await;
        return Ok(CancelOutcome::Requested);
    }
    // Single instance, no local token: the run is finishing or just finished.
    Ok(CancelOutcome::Finished)
}

/// How long a cancel answered from a local token waits to record the cancel
/// in the history.
const LOCAL_CANCEL_WRITE: std::time::Duration = std::time::Duration::from_secs(5);

/// Record a cancel this instance answered from its own token, so the run's
/// shards on peers, and a split still in progress, stop too. Best effort: the
/// local token already stops this instance's part.
async fn persist_local_cancel(state: &ServerState, id: &str) {
    match tokio::time::timeout(LOCAL_CANCEL_WRITE, state.history().request_cancel(id)).await {
        Ok(Ok(())) => runner::maybe_finalize_parent(state, id).await,
        Ok(Err(e)) => tracing::warn!(
            run_id = %id,
            error = %e,
            "could not record the cancel in the run history; only this replica's part stops now"
        ),
        Err(_) => tracing::warn!(
            run_id = %id,
            "recording the cancel in the run history timed out; only this replica's part stops now"
        ),
    }
}

// ── Read operations ──────────────────────────────────────────────────────────

fn cli_to_serve(e: crate::error::CliError) -> ServeError {
    match e {
        crate::error::CliError::Config(m) => ServeError::BadConfig(m),
        crate::error::CliError::LeaseHeld(m) => ServeError::Conflict(m),
        other => ServeError::Internal(other.to_string()),
    }
}

/// Plan one row of a config (#283 / #707): load and trust it, then plan the
/// row — nothing is written, so no gate runs. Audited as `plan`.
pub async fn plan(
    state: &ServerState,
    principal: &Principal,
    req: crate::serve::handlers::plan::PlanRequest,
) -> Result<Value, ServeError> {
    if req.impact {
        // An empty fallback catalog would answer "no recorded run": a wrong
        // "no impact" in a change-safety call.
        refuse_degraded_read(state)?;
    }
    let loaded = load(
        state,
        principal,
        Submission::new(&req.config, req.config_format.into()).without_reading_source(),
    )
    .await?;
    loaded.require_matrix()?;
    let auth = loaded.auth_catalog().map_err(cli_to_serve)?;
    let node = crate::commands::plan::select_root(&loaded.nodes, req.row.as_deref())
        .map_err(cli_to_serve)?;
    let sample = req.sample.map(|records| {
        let label = format!("request ({} record(s))", records.len());
        (records, label)
    });
    #[cfg(feature = "catalog")]
    let history = state.history();
    #[cfg(feature = "catalog")]
    let impact = req.impact.then(|| crate::commands::plan::ImpactOptions {
        store: history.as_ref(),
        // The name the executor records a serve run's catalog edges under.
        pipeline: loaded
            .cfg
            .name
            .clone()
            .unwrap_or_else(|| "serve".to_string()),
        depth: req.depth.unwrap_or(crate::impact::DEFAULT_DEPTH),
    });
    #[cfg(not(feature = "catalog"))]
    if req.impact {
        return Err(ServeError::Unprocessable {
            message: "impact analysis requires a server built with the `catalog` feature".into(),
            details: None,
        });
    }
    let report = super::local::plan(
        principal,
        &loaded.cfg,
        node,
        &auth,
        crate::commands::plan::PlanOptions {
            sample,
            #[cfg(feature = "catalog")]
            impact,
            #[cfg(not(feature = "catalog"))]
            _marker: std::marker::PhantomData,
        },
    )
    .await
    .map_err(cli_to_serve)?;
    let value = serde_json::to_value(&report).map_err(|e| ServeError::Internal(e.to_string()))?;
    crate::serve::audit::write(state, &principal.actor(), "plan", None, None, "ok").await;
    Ok(value)
}

/// Check a config against the data-flow policy in force for `principal`
/// without running it (#1043): the static pass a submission takes, over every
/// row (or one), optionally with sample records for one row. Returns the
/// policy report; `{ "loaded": false }` when no policy applies.
#[cfg(feature = "policy")]
pub async fn policy_check(
    state: &ServerState,
    principal: &Principal,
    req: crate::serve::handlers::policy::CheckRequest,
) -> Result<Value, ServeError> {
    if req.sample.is_some() {
        let plan_req = crate::serve::handlers::plan::PlanRequest {
            config: req.config,
            config_format: req.config_format,
            row: req.row,
            sample: req.sample,
            impact: false,
            depth: None,
        };
        let report = plan(state, principal, plan_req).await?;
        return Ok(match report.get("policy") {
            Some(p) if !p.is_null() => p.clone(),
            _ => serde_json::json!({ "loaded": false }),
        });
    }
    let loaded = load(
        state,
        principal,
        Submission::new(&req.config, req.config_format.into()),
    )
    .await?;
    let Some(spec) = loaded.cfg.policy.as_ref() else {
        return Ok(serde_json::json!({ "loaded": false }));
    };
    let report = if loaded.is_topology() {
        crate::policy::evaluate_topology(spec, &loaded.cfg)
    } else {
        let nodes: Vec<_> = match req.row.as_deref() {
            Some(row) => loaded
                .nodes
                .iter()
                .filter(|n| n.id == row)
                .cloned()
                .collect(),
            None => loaded.nodes.clone(),
        };
        if nodes.is_empty() {
            return Err(ServeError::Unprocessable {
                message: format!("the config has no row '{}'", req.row.unwrap_or_default()),
                details: None,
            });
        }
        crate::policy::evaluate_nodes(spec, &nodes, &Default::default())
    }
    .map_err(|e| ServeError::BadConfig(e.to_string()))?;
    crate::serve::audit::write(state, &principal.actor(), "policy.check", None, None, "ok").await;
    serde_json::to_value(&report).map_err(|e| ServeError::Internal(e.to_string()))
}

/// Validate and probe a config without running it: 200 with the report when
/// every probe passes, 422 with it as `details` when one fails.
pub async fn doctor(
    state: &ServerState,
    principal: &Principal,
    sub: Submission<'_>,
) -> Result<Value, ServeError> {
    let loaded = load(state, principal, sub).await?;
    super::under(principal, runner::run_doctor_first(state, &loaded)).await
}

// ── Writing operations ───────────────────────────────────────────────────────

/// The datasets a rollback undoes, from the invocations it covers: `None`
/// when no invocation matched (an old record: the whole run's events), else
/// the datasets those invocations wrote, possibly none (nothing is marked).
fn undone_datasets(matching: &[&crate::serve::history::InvocationRecord]) -> Option<Vec<String>> {
    if matching.is_empty() {
        return None;
    }
    Some(
        matching
            .iter()
            .filter_map(|i| i.dataset_write().map(|d| d.dataset_id))
            .collect(),
    )
}

fn original_pipeline_namespace(loaded: &LoadedSubmission) -> String {
    loaded
        .tenant
        .as_ref()
        .map(|t| t.state_scope())
        .unwrap_or_default()
        .prefix(loaded.cfg.name.as_deref().unwrap_or("serve"))
}

/// Verify a config's destination against its source by content (#701); a
/// writing repair passes the writing gates and is audited as `verify`.
pub async fn verify(
    state: &ServerState,
    principal: &Principal,
    req: crate::serve::handlers::verify::VerifyRequest,
) -> Result<Value, ServeError> {
    let requested_write = req.repair && !req.dry_run;
    if requested_write {
        runner::refuse_unapproved_write(state, "verify repair")?;
    }
    let loaded = load(
        state,
        principal,
        Submission::new(&req.config, req.config_format.into()),
    )
    .await?;
    let mut spec = loaded.cfg.verify.clone().unwrap_or_default();
    if let Some(n) = req.max_differences {
        spec.max_differences = n;
    }
    let writes = (req.repair || spec.repair) && !req.dry_run;
    if writes && !requested_write {
        runner::refuse_unapproved_write(state, "verify repair")?;
    }
    let Admitted {
        loaded, admission, ..
    } = admit_loaded(
        state,
        principal,
        loaded,
        if writes {
            Gates::writing()
        } else {
            Gates::default()
        },
    )
    .await?;
    let permit = runner::inline_permit(state)?;
    let auth = loaded.auth_catalog().map_err(cli_to_serve)?;
    let pipeline_name = original_pipeline_namespace(&loaded);
    let (run_as, cfg) = (principal.clone(), loaded.cfg.clone());
    let inputs = crate::verify::VerifyInputs {
        row: req.row,
        repair: req.repair,
        allow_delete: req.allow_delete,
        dry_run: req.dry_run,
        pipeline_name,
        execution: loaded.cfg.execution.clone(),
        auth,
        clock: chrono::Utc::now().fixed_offset(),
    };
    // A repair writes: it finishes even if the client goes away, and its
    // audit record is written with it, whatever the outcome.
    let (audit_state, actor) = (state.clone(), principal.actor());
    let outcome = detached(None, async move {
        let (_permit, _admission) = (permit, admission);
        let outcome = caught("verify", super::local::verify(&run_as, &cfg, &spec, inputs)).await;
        match &outcome {
            Ok(o) => {
                let result = if o.report.equal() {
                    "equal"
                } else {
                    "different"
                };
                crate::serve::audit::write(&audit_state, &actor, "verify", None, None, result)
                    .await;
            }
            Err(e) => {
                crate::serve::audit::write_detail(
                    &audit_state,
                    &actor,
                    "verify",
                    None,
                    crate::secrets::registry::redact_message(&e.to_string()),
                    "error",
                )
                .await;
            }
        }
        outcome
    })
    .await?
    .map_err(cli_to_serve)?;
    Ok(serde_json::to_value(outcome).unwrap_or(Value::Null))
}

/// Roll back one invocation of a finished run (#706), loaded as it was
/// executed (its tenant, its stored config unless the request carries one).
/// A real rollback passes every writing gate. Audited as `run.rollback`.
pub async fn rollback(
    state: &ServerState,
    principal: &Principal,
    id: &str,
    req: crate::serve::handlers::runs::RollbackRequest,
) -> Result<crate::rollback::RollbackReport, ServeError> {
    if !req.dry_run {
        refuse_while_unavailable(state)?;
    }
    let rec = state
        .history()
        .get(id)
        .await
        .map_err(ServeError::from)?
        .ok_or(ServeError::NotFound)?;
    if !rec.status.is_terminal() {
        return Err(ServeError::Conflict(format!(
            "run {id} is {} — a run can only be rolled back once it has finished",
            rec.status.as_str()
        )));
    }
    let known: Vec<String> = rec
        .invocations
        .iter()
        .filter_map(|i| i.run_id.clone())
        .collect();
    let invocation_id = match req.invocation_id {
        Some(inv) => {
            if !known.is_empty() && !known.contains(&inv) {
                return Err(ServeError::BadConfig(format!(
                    "invocation_id {inv} is not one of run {id}'s invocations ({})",
                    known.join(", ")
                )));
            }
            inv
        }
        None if known.len() == 1 => known[0].clone(),
        None if known.is_empty() => {
            return Err(ServeError::Unprocessable {
                message: format!(
                    "run {id} recorded no invocation ids (it predates rollback support, or \
                     no pipeline ran); pass `invocation_id` explicitly"
                ),
                details: None,
            });
        }
        None => {
            return Err(ServeError::BadConfig(format!(
                "run {id} has {} invocations — pass `invocation_id` (one of: {})",
                known.len(),
                known.join(", ")
            )));
        }
    };
    // The caller's config, else the stored one (cluster mode), loaded under
    // the run's tenant (#789 SERVE-27).
    let actor = principal.actor();
    let stored_params = rec.config_body.is_some() && req.config.is_none();
    let opened = match (&req.config, rec.config_body.as_deref()) {
        (None, Some(stored)) => Some(crate::serve::sealed::open_body(state, &rec.run_id, stored)?),
        _ => None,
    };
    let (config, format, run_as) = match (req.config, opened.as_deref()) {
        (Some(c), _) => (
            c,
            req.config_format.into(),
            Principal::caller(state, actor).on_behalf_of(rec.tenant.clone()),
        ),
        (None, Some(stored)) if crate::serve::sealed::is_sealed(stored) => {
            return Err(ServeError::Unprocessable {
                message: format!(
                    "run {id}'s stored config held sealed `secret: true` param values, which are \
                     deleted once a run finishes; pass `config` (the pipeline config the run was \
                     made with) in the request body"
                ),
                details: None,
            });
        }
        (None, Some(stored)) => (
            stored.to_string(),
            rec.config_format.unwrap_or_default(),
            Principal::stored(state, actor, &rec),
        ),
        (None, None) => {
            return Err(ServeError::Unprocessable {
                message: format!(
                    "run {id}'s config is not stored on this server; pass `config` (the \
                     pipeline config the run was made with) in the request body"
                ),
                details: None,
            });
        }
    };
    if !req.dry_run {
        runner::refuse_unapproved_write(state, "run rollback")?;
    }
    // The stored body of a template run keeps its caller's param values
    // under the caller policy (#989).
    let no_params = crate::params::CallerFields::default();
    let admission = admit(
        state,
        &run_as,
        Submission::new(&config, format)
            .with_caller_fields(if stored_params {
                &rec.caller_params
            } else {
                &no_params
            })
            .delivering(rec.pipeline_name_suffix.as_deref(), rec.feed.is_some()),
        if req.dry_run {
            Gates::default()
        } else {
            Gates::writing()
        },
    );
    // A stored body may carry a `state.config` key an earlier release ignored;
    // rolling it back must still work (E-C-2). A caller's config is refused.
    let admitted = if stored_params {
        crate::expand::lenient_keys_async(admission).await?
    } else {
        admission.await?
    };
    let loaded = &admitted.loaded;
    loaded.require_matrix()?;
    let permit = runner::inline_permit(state)?;
    let auth = loaded
        .auth_catalog()
        .map_err(|e| ServeError::BadConfig(e.to_string()))?;
    let pipeline_name = original_pipeline_namespace(loaded);
    let inputs = crate::rollback::RollbackInputs {
        run_id: invocation_id,
        row: req.row,
        dry_run: req.dry_run,
        force: req.force,
        pipeline_name,
        auth,
    };
    let nodes = loaded.nodes.clone();
    let dry_run = req.dry_run;
    // The datasets this rollback undoes: those the matching invocation(s)
    // wrote. A run's other rows keep their events (a trigger on them still
    // fires). An invocation that cannot be found (an old record) falls back
    // to the whole run (#1190, DSTRIG-L2).
    let matching: Vec<&crate::serve::history::InvocationRecord> = rec
        .invocations
        .iter()
        .filter(|i| i.run_id.as_deref() == Some(inputs.run_id.as_str()))
        .filter(|i| inputs.row.as_deref().is_none_or(|r| i.row_id == r))
        .collect();
    let undone_datasets = undone_datasets(&matching);
    // Remember the rollback before it starts, so a restart can find and finish
    // it (#1168 O3). Refused at the cap rather than dropping an older one.
    if !dry_run {
        crate::serve::rollback_intents::record(
            state,
            &crate::serve::rollback_intents::RollbackIntent {
                run_id: id.to_string(),
                invocation_id: inputs.run_id.clone(),
                row: inputs.row.clone(),
                tenant: rec.tenant.clone(),
                requested_by: principal.actor().principal.clone(),
                requested_at: chrono::Utc::now(),
                force: req.force,
            },
        )
        .await?;
    }
    let audit_action = if req.resume {
        "run.rollback.resume"
    } else {
        "run.rollback"
    };
    // A rollback undoes the destination and then rewinds the bookmark: it
    // finishes even if the client goes away, so it never stops between them,
    // and its audit record is written with it, whatever the outcome.
    let (audit_state, actor, run_id) = (state.clone(), principal.actor(), id.to_string());
    let tenant = rec.tenant.clone();
    let requester = actor.principal.clone();
    let report = detached(None, async move {
        let _permit = permit;
        let outcome = caught(
            "rollback",
            crate::rollback::REQUESTER.scope(
                requester,
                super::local::rollback_nodes(&run_as, &nodes, &inputs),
            ),
        )
        .await
        .map_err(cli_to_serve);
        // A rolled-back upstream must not start downstream runs: its dataset
        // events are marked, so a `dataset_updated` trigger skips them, and
        // the runs already started from them are listed in the answer (#1184).
        let outcome = match outcome {
            Ok(mut report) => {
                if !dry_run && report.outcome.applied {
                    let marked = match &undone_datasets {
                        None => audit_state.history().mark_run_rolled_back(&run_id).await,
                        Some(datasets) if datasets.is_empty() => Ok(0),
                        Some(datasets) => {
                            audit_state
                                .history()
                                .mark_run_datasets_rolled_back(&run_id, datasets)
                                .await
                        }
                    };
                    match marked {
                        Ok(n) if n > 0 => tracing::info!(
                            run = %run_id,
                            events = n,
                            "marked the run's dataset events rolled back"
                        ),
                        Ok(_) => {}
                        Err(e) => tracing::error!(
                            run = %run_id,
                            error = %e,
                            "could not mark the run's dataset events rolled back; a dataset_updated \
                             trigger may still fire for them"
                        ),
                    }
                }
                report.downstream_runs =
                    downstream_trigger_runs(&audit_state, &run_id, tenant.as_deref()).await;
                Ok(report)
            }
            Err(e) => Err(e),
        };
        // Whatever the rollback answered, nothing is left in flight unless it
        // failed: a failure may have left its marker, which the intent keeps
        // findable.
        // A failure that left no partly applied undo (an unknown or unreadable
        // marker, a live run holding the lease, a changed sink) also closes
        // it, or stale intents would fill the cap and keep the alert up.
        if !dry_run {
            let settled =
                outcome.is_ok() || !crate::rollback::undo_may_be_partial(&nodes, &inputs).await;
            if settled {
                crate::serve::rollback_intents::clear(&audit_state, &run_id, &inputs.run_id).await;
            }
        }
        match &outcome {
            Ok(report) => {
                let result = if dry_run {
                    "dry_run"
                } else if report.outcome.applied {
                    "ok"
                } else if report.blocked() {
                    "blocked"
                } else {
                    "not_applied"
                };
                if report.downstream_runs.is_empty() {
                    crate::serve::audit::write(
                        &audit_state,
                        &actor,
                        audit_action,
                        Some(run_id),
                        None,
                        result,
                    )
                    .await;
                } else {
                    crate::serve::audit::write_detail(
                        &audit_state,
                        &actor,
                        audit_action,
                        Some(run_id),
                        format!(
                            "downstream runs started by dataset_updated triggers from this run: {}",
                            report.downstream_runs.join(", ")
                        ),
                        result,
                    )
                    .await;
                }
            }
            Err(e) => {
                crate::serve::audit::write_detail(
                    &audit_state,
                    &actor,
                    audit_action,
                    Some(run_id),
                    crate::secrets::registry::redact_message(&e.to_string()),
                    "error",
                )
                .await;
            }
        }
        outcome
    })
    .await??;
    // A rollback leaves the feed's position alone and pauses the delivery (#1034).
    #[cfg(feature = "feeds")]
    let report = {
        let mut report = report;
        if let Some(binding) = rec
            .feed
            .as_ref()
            .filter(|_| !dry_run && report.outcome.applied)
            && let Some(note) = crate::serve::feeds::service::pause_for_rollback(
                state,
                &principal.actor(),
                id,
                binding,
            )
            .await
        {
            report.outcome.note = Some(match report.outcome.note.take() {
                Some(own) => format!("{own}. {note}"),
                None => note,
            });
        }
        report
    };
    Ok(report)
}

/// The runs a `dataset_updated` trigger started from `run_id`'s dataset
/// updates: runs of the same tenant whose `upstream_runs` list this id. Best effort and bounded (the newest 500 such
/// runs); an unreadable history lists none (#1184).
async fn downstream_trigger_runs(
    state: &ServerState,
    run_id: &str,
    tenant: Option<&str>,
) -> Vec<String> {
    let filter = crate::serve::history::ListFilter {
        limit: 500,
        tenant: tenant.map(str::to_string),
        upstream_run: Some(run_id.to_string()),
        ..Default::default()
    };
    match state.history().list(&filter).await {
        Ok(page) => page
            .runs
            .into_iter()
            .filter(|r| r.tenant.as_deref() == tenant)
            .map(|r| r.run_id)
            .collect(),
        Err(e) => {
            tracing::warn!(run = %run_id, error = %e, "could not list the downstream trigger runs");
            Vec::new()
        }
    }
}

/// Replay DLQ records through a config's sink (#281). A real replay passes
/// every writing gate, runs under its tenant's ceilings, is recorded as a
/// run while it runs (so it holds a tenant slot and can be cancelled) and
/// is audited as `dlq.replay`. `tenant` is the request's on-behalf-of
/// tenant; a scoped principal may only name its own.
pub async fn replay_dlq(
    state: &ServerState,
    principal: &Principal,
    req: crate::serve::handlers::dlq::DlqReplayRequest,
) -> Result<Value, ServeError> {
    use crate::dlq_replay::reader::DlqDecryptor;
    use crate::serve::load::refuse_request_path;
    if let Some(id) = req.id.as_deref() {
        check_replay_id(id).map_err(|message| ServeError::Unprocessable {
            message,
            details: None,
        })?;
    }
    let principal = match (principal.actor().tenant, &req.tenant) {
        (Some(own), Some(asked)) if &own != asked => return Err(ServeError::NotFound),
        _ => principal.clone().on_behalf_of(req.tenant.clone()),
    };
    let tenant = principal.tenant().map(str::to_string);
    refuse_request_path("from", &req.from, false, tenant.as_deref())?;
    if let Some(failed) = &req.failed_dlq {
        refuse_request_path("failed_dlq", failed, true, tenant.as_deref())?;
    }
    if !req.dry_run {
        runner::refuse_unapproved_write(state, "DLQ replay")?;
    }
    // A tenant's replay is admitted even when it is a dry run (#871): it
    // reads the tenant's connections either way.
    let admitted = admit(
        state,
        &principal,
        Submission::new(&req.config, req.config_format.into()).without_reading_source(),
        Gates {
            policy: !req.dry_run,
            budget: None,
            admit: true,
        },
    )
    .await?;
    let Admitted {
        loaded,
        admission,
        budget,
    } = admitted;
    let permit = runner::inline_permit(state)?;
    let auth = loaded.auth_catalog().map_err(cli_to_serve)?;
    let pipeline_name = original_pipeline_namespace(&loaded);
    let id = req
        .id
        .clone()
        .unwrap_or_else(|| format!("dlq-replay-{}", uuid::Uuid::now_v7()));
    let cancel = state.shutdown_token().child_token();
    let Some(claim) = state.registry().try_register(id.clone(), cancel.clone()) else {
        return Err(ServeError::Conflict(format!(
            "a run or replay with id '{id}' is already in flight"
        )));
    };
    let token = replay::Token {
        state: state.clone(),
        id: id.clone(),
        claim,
    };
    let decryptor = DlqDecryptor::from_keys(&req.encryption_keys)
        .map_err(crate::error::CliError::from)
        .map_err(cli_to_serve)?;
    let started = if req.dry_run {
        drop(admission);
        None
    } else {
        Some(
            replay::start(
                state,
                &id,
                &req.from,
                tenant.as_deref(),
                &principal.actor().principal,
                admission,
            )
            .await?,
        )
    };
    // The replay runs on its own task: a client that goes away cancels it
    // cooperatively (it stops at a page boundary and flushes) instead of
    // dropping it mid-write, and its run record is still closed.
    let (run_as, cfg, from) = (principal.clone(), loaded.cfg.clone(), req.from.clone());
    let (reason, failed_dlq, row) = (req.reason.clone(), req.failed_dlq.clone(), req.row.clone());
    let (all_rows, dry_run, task_cancel) = (req.all_rows, req.dry_run, cancel.clone());
    let (audit_state, actor) = (state.clone(), principal.actor());
    let outcome = detached(Some(cancel.clone()), async move {
        let (_permit, _token) = (permit, token);
        let outcome = caught(
            "DLQ replay",
            super::local::replay_dlq(
                &run_as,
                &cfg,
                &from,
                crate::dlq_replay::ReplayInputs {
                    reason: reason.as_deref(),
                    failed_dlq: failed_dlq.as_deref(),
                    row: row.as_deref(),
                    all_rows,
                    dry_run,
                    pipeline_name,
                    execution: cfg.execution.clone(),
                    auth,
                    clock: chrono::Utc::now().fixed_offset(),
                    decryptor,
                    budget,
                    cancel: Some(task_cancel.clone()),
                },
            ),
        )
        .await;
        if let Some(rec) = started {
            rec.finish(&outcome, task_cancel.is_cancelled()).await;
        }
        let result_label = if outcome.is_ok() { "ok" } else { "error" };
        crate::serve::audit::write(&audit_state, &actor, "dlq.replay", None, None, result_label)
            .await;
        outcome
    })
    .await?;
    let outcome = outcome.map_err(cli_to_serve)?;
    let mut body = serde_json::to_value(outcome).unwrap_or(Value::Null);
    if let Some(obj) = body.as_object_mut() {
        obj.insert("id".into(), Value::String(id));
        if let Some(t) = tenant {
            obj.insert("tenant".into(), Value::String(t));
        }
    }
    Ok(body)
}

/// Await `work`, turning a panic inside it into an error, so the audit and
/// run-record writes that follow it in the same task still happen.
async fn caught<T>(
    what: &str,
    work: impl std::future::Future<Output = Result<T, crate::error::CliError>>,
) -> Result<T, crate::error::CliError> {
    use futures::FutureExt as _;
    match std::panic::AssertUnwindSafe(work).catch_unwind().await {
        Ok(result) => result,
        Err(panic) => {
            let why = panic
                .downcast_ref::<&str>()
                .map(|s| (*s).to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "unknown panic".to_string());
            Err(crate::error::CliError::Internal(format!(
                "{what} panicked: {why}"
            )))
        }
    }
}

/// Run `work` on a task of its own and await it. The request future that
/// awaits it may be dropped (the client went away): the work keeps running,
/// and when `cancel` is given it is cancelled cooperatively — a pipeline stops
/// at its next page boundary and flushes — instead of being dropped mid-write.
async fn detached<T: Send + 'static>(
    cancel: Option<tokio_util::sync::CancellationToken>,
    work: impl std::future::Future<Output = T> + Send + 'static,
) -> Result<T, ServeError> {
    struct CancelOnDrop(Option<tokio_util::sync::CancellationToken>);
    impl Drop for CancelOnDrop {
        fn drop(&mut self) {
            if let Some(t) = self.0.take() {
                t.cancel();
            }
        }
    }
    let mut guard = CancelOnDrop(cancel);
    let joined = tokio::spawn(work).await;
    guard.0 = None;
    joined.map_err(|e| ServeError::Internal(format!("server task failed: {e}")))
}

/// The run record of a DLQ replay while it runs.
pub(crate) mod replay {
    use super::Admission;
    use crate::error::CliError;
    use crate::serve::error::ServeError;
    use crate::serve::history::{RunRecord, RunStatus};
    use crate::serve::state::ServerState;
    use chrono::Utc;

    /// Removes a replay's cancel token from the registry when it ends.
    pub(crate) struct Token {
        pub state: ServerState,
        pub id: String,
        pub claim: u64,
    }

    impl Drop for Token {
        fn drop(&mut self) {
            self.state.registry().release_claim(&self.id, self.claim);
        }
    }

    /// Record a replay as a running run under its id, owned by `tenant`,
    /// then release the admission. In a cluster the tenant's concurrency is
    /// re-counted across instances and an over-limit replay is refused.
    pub(crate) async fn start(
        state: &ServerState,
        id: &str,
        from: &str,
        tenant: Option<&str>,
        submitted_by: &str,
        admission: Option<Admission>,
    ) -> Result<Record, ServeError> {
        super::refuse_while_unavailable(state)?;
        let history = state.history();
        let now = Utc::now();
        let mut labels = std::collections::BTreeMap::new();
        labels.insert(
            crate::serve::handlers::dlq::LABEL_DLQ_REPLAY.to_string(),
            "true".to_string(),
        );
        let mut rec = RunRecord::queued(id.to_string(), None, labels, None, now);
        rec.status = RunStatus::Running;
        rec.started_at = Some(now);
        rec.replay_of = Some(from.to_string());
        rec.tenant = tenant.map(str::to_string);
        rec.submitted_by = Some(submitted_by.to_string());
        if !history.insert_new(&rec).await.map_err(ServeError::from)? {
            return Err(ServeError::Conflict(format!(
                "a run with id '{id}' already exists"
            )));
        }
        let guard = Record {
            state: state.clone(),
            rec: Some(rec),
        };
        if let Some(t) = tenant {
            history
                .tenant_run_link(id, t)
                .await
                .map_err(ServeError::from)?;
        }
        drop(admission);
        #[cfg(feature = "tenants")]
        if state.cluster().enabled()
            && let Some(t) = tenant
            && let Some(refusal) = crate::serve::tenants::over_limit(state, t).await?
        {
            return Err(refusal);
        }
        Ok(guard)
    }

    /// A replay's run record. Finished explicitly; dropped unfinished (a
    /// refused or abandoned request), it is closed as cancelled so it never
    /// holds a tenant slot.
    pub(crate) struct Record {
        state: ServerState,
        rec: Option<RunRecord>,
    }

    impl Record {
        /// Write the replay's terminal state.
        pub(crate) async fn finish(
            mut self,
            outcome: &Result<crate::dlq_replay::ReplayOutcome, CliError>,
            cancelled: bool,
        ) {
            let Some(mut rec) = self.rec.take() else {
                return;
            };
            rec.status = match (outcome, cancelled) {
                (_, true) => RunStatus::Cancelled,
                (Ok(_), false) => RunStatus::Completed,
                (Err(_), false) => RunStatus::Failed,
            };
            match outcome {
                Ok(o) => rec.records_written = o.records_written as u64,
                Err(e) => {
                    if let CliError::ReplayFailed {
                        records_written, ..
                    } = e
                    {
                        rec.records_written = *records_written as u64;
                    }
                    rec.error = Some(crate::secrets::registry::redact_message(&e.to_string()))
                }
            }
            close(&self.state, rec).await;
        }
    }

    impl Drop for Record {
        fn drop(&mut self) {
            let Some(mut rec) = self.rec.take() else {
                return;
            };
            rec.status = RunStatus::Cancelled;
            rec.error = Some("the replay request ended before the replay finished".into());
            let state = self.state.clone();
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                rt.spawn(async move { close(&state, rec).await });
            }
        }
    }

    /// Stamp `rec`'s finish time and store it.
    async fn close(state: &ServerState, mut rec: RunRecord) {
        let now = Utc::now();
        rec.finished_at = Some(now);
        rec.elapsed_secs = rec
            .started_at
            .map(|s| (now - s).num_milliseconds().max(0) as f64 / 1000.0);
        if let Err(e) = state.history().upsert(&rec).await {
            tracing::warn!(run_id = %rec.run_id, error = %e, "could not record a replay's outcome");
        }
    }
}

// ── trigger_template ─────────────────────────────────────────────────────────

#[cfg(all(feature = "templates", feature = "schedule"))]
pub use templates::screen_template_params;
#[cfg(feature = "templates")]
pub use templates::{TriggerOutcome, screen_template_inputs, trigger_template};

#[cfg(feature = "templates")]
mod templates {
    use super::{Approval, Origin, Principal};
    use crate::params::SuppliedParams;
    use crate::serve::error::ServeError;
    use crate::serve::handlers::templates::{
        LABEL_ALLOW_UNTESTED, LABEL_OVERLAY, LABEL_OVERLAY_VERSION, LABEL_SINK_TEMPLATE,
        LABEL_SINK_TEMPLATE_VERSION, LABEL_TEMPLATE, LABEL_TEMPLATE_VERSION, RESERVED_LABELS,
        TriggerBody, TriggerResponse, map_err,
    };
    use crate::serve::runner::{ConfigFormatWire, SubmitOutcome, SubmitRequest};
    use crate::serve::state::ServerState;

    /// What a trigger produced: a run, or (under `--require-approval run` / an
    /// explicit `require_approval`) a pending change request (#703).
    #[derive(Debug)]
    #[allow(clippy::large_enum_variant)]
    pub enum TriggerOutcome {
        Run(TriggerResponse),
        PendingApproval(Box<crate::serve::changes::ChangeRequest>),
    }

    /// An inline overlay is the request's own document, merged into a body
    /// that otherwise loads trusted: a run for a tenant may not carry one
    /// (like an `env` override), and anyone else's is screened as a
    /// caller-submitted config before it is merged.
    async fn screen_inline_overlay(
        state: &ServerState,
        actor: &crate::serve::rbac::AuthContext,
        id: &str,
        tenant: Option<&str>,
        doc: &serde_json::Value,
    ) -> Result<(), ServeError> {
        let refused = if tenant.is_some() {
            Err(ServeError::Forbidden(
                "an inline `overlay` is never allowed for a tenant-scoped principal or a run \
                 made for a tenant — name a registered deployment overlay instead"
                    .into(),
            ))
        } else {
            let policy = state.references().for_origin(state.caller_origin(), None);
            crate::serve::load::screen_caller_fragment(doc, &policy).map_err(|e| match e {
                ServeError::Forbidden(m) => ServeError::Forbidden(format!("inline `overlay`: {m}")),
                ServeError::Unprocessable { message, details } => ServeError::Unprocessable {
                    message: format!("inline `overlay`: {message}"),
                    details,
                },
                other => other,
            })
        };
        if let Err(e) = &refused {
            crate::serve::audit::write_target_detail(
                state,
                actor,
                "template.run",
                format!("template:{id}"),
                format!("inline overlay refused: {}", e.api_error().error.message),
                "denied",
            )
            .await;
        }
        refused
    }

    /// The request-supplied inputs of a template run, checked before anything
    /// is materialized: a tenant's run may not override the environment or
    /// skip the test gate, and an inline overlay is screened as caller input.
    /// Every path that materializes a template for a server principal (HTTP,
    /// MCP, a dry run) goes through it.
    pub async fn screen_template_inputs(
        state: &ServerState,
        principal: &Principal,
        id: &str,
        env: &std::collections::BTreeMap<String, String>,
        allow_untested: bool,
        overlay: Option<&crate::templates::OverlayChoice>,
    ) -> Result<(), ServeError> {
        let actor = principal.actor();
        let tenant = principal.tenant().map(str::to_string);
        if tenant.is_some() && !env.is_empty() {
            return Err(ServeError::Forbidden(
                "a tenant-scoped principal may not override a template's environment (`env`)"
                    .into(),
            ));
        }
        // A run for a tenant never runs a version whose tests are not passing
        // (#856): `allow_untested` is an operator's escape hatch.
        if tenant.is_some() && allow_untested {
            crate::serve::audit::write_target_detail(
                state,
                &actor,
                "template.run",
                format!("template:{id}"),
                "allow_untested refused for a tenant".into(),
                "denied",
            )
            .await;
            return Err(ServeError::Forbidden(
                "`allow_untested` is never allowed for a tenant-scoped principal or a run made for a \
                 tenant — run a version that holds a label"
                    .into(),
            ));
        }
        if let Some(crate::templates::OverlayChoice::Inline(doc)) = overlay {
            screen_inline_overlay(state, &actor, id, tenant.as_deref(), doc).await?;
        }
        Ok(())
    }

    /// Check that `principal` may supply `body`'s params to template `id`
    /// (#1051): materialize it with references kept as tokens and a sealed
    /// or kept secret as a typed placeholder, then hold only the fields a
    /// caller can set to the caller reference policy. Nothing is resolved,
    /// fetched or recorded. Only a refusal (403) is returned; anything else
    /// (a template that does not compose yet, a tenant connection set up
    /// later) is left for the run to report.
    #[cfg(feature = "schedule")]
    pub async fn screen_template_params(
        state: &ServerState,
        principal: &Principal,
        id: &str,
        mut body: TriggerBody,
    ) -> Result<(), ServeError> {
        let s = state.history();
        let Ok(want) =
            crate::templates::resolve_version(&s, id, body.version.unwrap_or_default()).await
        else {
            return Ok(());
        };
        let declared = match s.template_get(id, Some(want)).await {
            Ok(Some(r)) => r.params,
            _ => return Ok(()),
        };
        let supplied: SuppliedParams = std::mem::take(&mut body.params)
            .into_iter()
            .map(|(k, v)| {
                let hidden = crate::serve::schedules::secrets::is_sealed(&v)
                    || crate::serve::schedules::secrets::is_keep_marker(&v);
                match declared.get(&k).filter(|_| hidden) {
                    Some(spec) => (k, spec.placeholder()),
                    None => (k, v),
                }
            })
            .collect();
        let sink = crate::templates::SinkChoice {
            id: body.sink.clone(),
            version: body.sink_version.unwrap_or_default(),
            overlay: body.overlay_choice(),
            allow_untested: true,
        };
        let Ok(materialized) = crate::templates::materialize_for_run_selected(
            &s,
            id,
            want,
            &sink,
            &supplied,
            &body.env,
            crate::templates::Materialize::Persisted,
            body.selection.as_ref(),
            body.depends_on.as_ref(),
        )
        .await
        else {
            return Ok(());
        };
        let Ok(doc) = serde_json::from_str::<serde_json::Value>(&materialized.body) else {
            return Ok(());
        };
        let Ok(cfg) = crate::config::PipelineConfig::from_value(doc.clone()) else {
            return Ok(());
        };
        let tenant = principal.tenant();
        let refs = state.references().for_origin(state.caller_origin(), tenant);
        crate::serve::load::refuse_caller_params(
            &doc,
            &cfg,
            &materialized.caller_fields,
            &refs,
            tenant.is_some(),
        )
    }

    /// Refuse a run composed with a community template (a synced version of
    /// an owner its origin does not trust, [`crate::templates::provenance`])
    /// whose stored body names something of this machine: a local path, a
    /// local or private network address, a `file:` URL, a program, a
    /// listener, or this machine's own identity. Sync holds such a template
    /// back; this also covers versions synced before the rule, and a `trust:`
    /// edited since. The run itself stays the operator's (its sink template
    /// and overlay keep their directives and paths).
    async fn refuse_community_resources(
        state: &ServerState,
        m: &crate::templates::MaterializedConfig,
    ) -> Result<(), ServeError> {
        #[cfg(feature = "templates-sync")]
        let origins = state
            .templates_sync()
            .map(|f| crate::templates::provenance::origin_trust(&f))
            .unwrap_or_default();
        #[cfg(not(feature = "templates-sync"))]
        let origins: Vec<crate::templates::provenance::OriginTrust> = Vec::new();
        let parts = [
            Some((m.template_id.as_str(), m.version)),
            m.sink_id.as_deref().zip(m.sink_version),
            m.overlay_id.as_deref().zip(m.overlay_version),
        ];
        for (id, version) in parts.into_iter().flatten() {
            let Some(rec) = state
                .history()
                .template_get(id, Some(version))
                .await
                .map_err(ServeError::from)?
            else {
                continue;
            };
            let Some(owner) = crate::templates::provenance::community_owner(
                id,
                rec.created_by.as_deref(),
                &origins,
            ) else {
                continue;
            };
            let doc = crate::templates::parse_body(&rec.body, rec.format)
                .map_err(|e| ServeError::Internal(format!("template '{id}' v{version}: {e}")))?;
            if let Some(why) = crate::hub::community_use(&doc) {
                tracing::warn!(
                    template = %id,
                    version,
                    community_template = %owner,
                    "refusing a run of a community template that reads this machine"
                );
                return Err(ServeError::Forbidden(format!(
                    "template '{id}' v{version} is a community template (`{owner}`) and {why}; \
                     a community template may not do that unless its origin lists `{owner}` \
                     under `trust:`"
                )));
            }
        }
        Ok(())
    }

    /// Run a registered template (#444): resolve the version, materialize it
    /// with the caller's params (composing a sink template, applying an
    /// overlay), label the run with its provenance and [`super::submit`] it.
    pub async fn trigger_template(
        state: ServerState,
        principal: Principal,
        id: String,
        mut body: TriggerBody,
    ) -> Result<TriggerOutcome, ServeError> {
        let actor = principal.actor();
        let tenant = principal.tenant().map(str::to_string);
        let overlay = body.overlay_choice();
        screen_template_inputs(
            &state,
            &principal,
            &id,
            &body.env,
            body.allow_untested,
            overlay.as_ref(),
        )
        .await?;
        let supplied: SuppliedParams = std::mem::take(&mut body.params).into_iter().collect();
        // An unpinned request means `stable` — the launched version.
        let s = state.history();
        let want = crate::templates::resolve_version(&s, &id, body.version.unwrap_or_default())
            .await
            .map_err(map_err)?;
        // A deprecated template still runs, loudly.
        let tstate = crate::templates::template_state(&s, &id)
            .await
            .map_err(map_err)?;
        let deprecated = crate::templates::deprecation_warning(&tstate, want);
        if let Some(reason) = &deprecated {
            tracing::warn!(
                template = %id,
                version = want,
                reason = %reason,
                "triggering a DEPRECATED pipeline template"
            );
        }
        // A clustered or gated submit persists the materialized config, so
        // nothing secret may be baked into it: `${env:}` / `${file:}` /
        // `${secret:}` stay as tokens for the executing instance (#456 C5).
        let clustered = state.cluster().enabled();
        let gated = body.require_approval
            || (!body.standing_approval
                && state.requires_approval(crate::serve::changes::ChangeKind::Run));
        let mode = if clustered || gated {
            crate::templates::Materialize::Persisted
        } else {
            crate::templates::Materialize::Local
        };
        let sink = crate::templates::SinkChoice {
            id: body.sink.clone(),
            version: body.sink_version.unwrap_or_default(),
            overlay,
            allow_untested: body.allow_untested,
        };
        if let Some(sink_id) = &sink.id {
            let sink_state = crate::templates::template_state(&s, sink_id)
                .await
                .map_err(map_err)?;
            if sink_state.status == crate::serve::history::templates::TemplateStatus::Deprecated {
                tracing::warn!(sink_template = %sink_id, "composing a DEPRECATED sink template");
            }
        }
        let materialized = crate::templates::materialize_for_run_selected(
            &s,
            &id,
            want,
            &sink,
            &supplied,
            &body.env,
            mode,
            body.selection.as_ref(),
            body.depends_on.as_ref(),
        )
        .await
        .map_err(map_err)?;
        refuse_community_resources(&state, &materialized).await?;
        if !body.pool_by_operator && body.pool.is_some() {
            let doc: serde_json::Value = serde_json::from_str(&materialized.body)
                .map_err(|e| ServeError::Internal(format!("materialized config: {e}")))?;
            let rule = doc
                .get("pool_override")
                .map(|v| serde_json::from_value(v.clone()))
                .transpose()
                .map_err(|e| ServeError::BadConfig(format!("pool_override: {e}")))?;
            crate::serve::pools::check_override(
                body.pool.as_deref(),
                doc.get("pool").and_then(serde_json::Value::as_str),
                rule.as_ref(),
            )?;
        }

        // Caller-supplied values that would land in the persisted body (a
        // `secret: true` param, an `env:` override) are refused (#456 M4) —
        // except secret params on a clustered server with a vault key, which
        // are sealed out of the body (#956).
        let seal = clustered && !gated && materialized.used_secret_params && body.env.is_empty();
        if (clustered || gated)
            && (materialized.used_secret_params || !body.env.is_empty())
            && !(seal && crate::serve::sealed::vault_configured(&state))
        {
            let what = if materialized.used_secret_params {
                "declares `secret: true` param(s)"
            } else {
                "was triggered with `env` overrides"
            };
            let why = if gated {
                "this trigger needs an approved change request, which stores the materialized \
                 config for the approvers to review — and would store the value with it"
            } else {
                "a clustered server persists the materialized config so a peer can execute it — \
                 which would store the value in the shared run-history database"
            };
            let alternative = if gated {
                "trigger it on a server that does not require approval for runs".to_string()
            } else if seal {
                format!(
                    "trigger it on a non-clustered server, or {}",
                    crate::serve::sealed::NO_VAULT_HINT
                )
            } else {
                "trigger it on a non-clustered server".to_string()
            };
            return Err(ServeError::Unprocessable {
                message: format!(
                    "this template {what}, and {why}. Reference the secret from the template body \
                     instead (`${{env:VAR}}`, `${{vault:…}}`, `${{aws-sm:…}}`, … — all resolved on \
                     the executing instance, never persisted), or {alternative}"
                ),
                details: None,
            });
        }
        let sealed_params = if seal {
            crate::serve::sealed::tokenize(&materialized.body, &materialized.secret_texts.0)
                .map_err(|e| ServeError::Unprocessable {
                    message: crate::secrets::registry::redact_message(&format!(
                        "sealing the `secret: true` params: {e}"
                    )),
                    details: None,
                })?
        } else {
            None
        };

        let mut labels = body.labels;
        // Provenance labels are the server's to set.
        let trusted = matches!(
            principal.body_origin(),
            crate::serve::load::BodyOrigin::Trusted
        );
        let by_feed = body.feed.is_some();
        let by_dataset_event = body.dataset_event.is_some();
        labels.retain(|k, _| {
            !RESERVED_LABELS.contains(&k.as_str())
                || (trusted && crate::serve::history::labels::SCHEDULE_LABELS.contains(&k.as_str()))
                || (trusted
                    && by_feed
                    && crate::serve::history::labels::FEED_LABELS.contains(&k.as_str()))
                || (trusted
                    && by_dataset_event
                    && crate::serve::history::labels::TRIGGER_DATASET_LABELS.contains(&k.as_str()))
        });
        labels.insert(LABEL_TEMPLATE.into(), materialized.template_id.clone());
        if let Some(status) = materialized.untested {
            labels.insert(LABEL_ALLOW_UNTESTED.into(), "true".into());
            crate::serve::audit::write_target_detail(
                &state,
                &actor,
                "template.run",
                format!(
                    "template:{}@{}",
                    materialized.template_id, materialized.version
                ),
                format!("allow_untested: v{} is {status}", materialized.version),
                "ok",
            )
            .await;
        }
        labels.insert(
            LABEL_TEMPLATE_VERSION.into(),
            materialized.version.to_string(),
        );
        if let (Some(sid), Some(sv)) = (&materialized.sink_id, materialized.sink_version) {
            labels.insert(LABEL_SINK_TEMPLATE.into(), sid.clone());
            labels.insert(LABEL_SINK_TEMPLATE_VERSION.into(), sv.to_string());
        }
        if let Some(oid) = &materialized.overlay_id {
            labels.insert(LABEL_OVERLAY.into(), oid.clone());
            if let Some(ov) = materialized.overlay_version {
                labels.insert(LABEL_OVERLAY_VERSION.into(), ov.to_string());
            }
        }
        // The caller's selection names the run (#741).
        if let Some(sel) = &body.selection {
            labels.insert(crate::select::LABEL_SELECTION.into(), sel.canonical());
        }

        let req = SubmitRequest {
            config: materialized.body.clone(),
            config_format: ConfigFormatWire::Json,
            name: body
                .name
                .or_else(|| materialized.name.clone())
                .map(|n| match &sealed_params {
                    Some(sp) => sp.redact_text(&n),
                    None => n,
                }),
            labels,
            timeout_secs: body.timeout_secs,
            doctor_first: body.doctor_first,
            idempotency_key: body.idempotency_key,
            clock: body.clock,
            concurrency: body.concurrency,
            callback: body.callback,
            require_approval: body.require_approval,
            reason: body.reason,
            budget: body.budget,
            approved_change: None,
            selection: materialized.selection.clone(),
            depends_on: materialized.depends_on.clone(),
            pool: body.pool,
            trusted_config: true,
            server_file: false,
            sealed_params,
            // A trigger or schedule declared in the server's own file passes
            // the operator's params; any other (a schedule made through the
            // API, even with a standing approval) passes a caller's (#1051).
            caller_fields: if body.operator_params {
                materialized.caller_fields.select(&body.sender_params, |p| {
                    crate::params::caller::trigger_name(&format!("param:{p}"))
                })
            } else {
                materialized.caller_fields.clone()
            },
            request_digest: None,
            server_key: body.server_key,
            feed: body.feed.clone(),
            pipeline_name_suffix: body.pipeline_name_suffix.clone(),
            upstream_runs: body
                .dataset_event
                .as_ref()
                .map(|d| d.upstream_runs.clone())
                .unwrap_or_default(),
        };
        // The template is the operator's: the run loads it trusted.
        let run_as = Principal::new(actor.clone(), Origin::Trusted).on_behalf_of(tenant);
        let approval = if body.standing_approval {
            Approval::Standing
        } else {
            Approval::Required
        };
        let run = match super::submit(&state, &run_as, req, approval).await? {
            SubmitOutcome::Accepted(run) => run,
            SubmitOutcome::PendingApproval(change) => {
                return Ok(TriggerOutcome::PendingApproval(change));
            }
        };
        // `submit` recorded `run.submit`; this entry attributes the trigger.
        crate::serve::audit::write(
            &state,
            &actor,
            "template.run",
            Some(run.run_id.clone()),
            None,
            "ok",
        )
        .await;
        Ok(TriggerOutcome::Run(TriggerResponse {
            run,
            template_id: materialized.template_id,
            template_version: materialized.version,
            sink_template: materialized.sink_id,
            sink_template_version: materialized.sink_version,
            streams: materialized.streams,
            overlay: materialized.overlay_id,
            overlay_version: materialized.overlay_version,
            overlay_contributes: materialized.overlay_contributes,
            warnings: materialized.warnings,
            params: materialized.params_redacted,
            deprecated,
            selection: body.selection,
            depends_on: materialized.depends_on,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn invocation(row: &str, dataset: Option<&str>) -> crate::serve::history::InvocationRecord {
        let mut v = serde_json::json!({
            "row_id": row, "parent_record_key": null, "records_written": 3,
            "error": null, "status": "succeeded",
        });
        if let Some(d) = dataset {
            v["dataset"] = serde_json::json!({
                "dataset_id": d, "dataset_uri": format!("file:///{d}"),
                "records": 3, "quarantined": 0,
            });
        }
        serde_json::from_value(v).unwrap()
    }

    /// PR #1194 review: rolling back a row that wrote no dataset marks nothing
    /// (not the whole run); only an unmatched invocation falls back to the run.
    #[test]
    fn a_rollback_of_a_row_without_a_dataset_marks_no_events() {
        let b = invocation("B", None);
        assert_eq!(undone_datasets(&[&b]), Some(vec![]));
        assert_eq!(undone_datasets(&[]), None);
        let a = invocation("A", Some("ds-x"));
        assert_eq!(undone_datasets(&[&a, &b]), Some(vec!["ds-x".to_string()]));
    }

    #[test]
    fn a_replay_id_has_a_shape() {
        assert!(check_replay_id("nightly-1").is_ok());
        assert!(check_replay_id("a.b_c-d").is_ok());
        assert!(check_replay_id(&format!("dlq-replay-{}", uuid::Uuid::now_v7())).is_ok());
        for bad in [
            "",
            "a b",
            "a::b",
            "a/b",
            "dlq-replay-mine",
            &"x".repeat(129),
        ] {
            assert!(check_replay_id(bad).is_err(), "{bad:?}");
        }
    }

    /// #1190 SERVE-CORE-L20: a mismatch clock outlives its run by a bounded
    /// time; a live run's clock is kept.
    #[test]
    fn old_mismatch_clocks_of_runs_that_are_gone_are_pruned() {
        let old = std::time::Instant::now() - std::time::Duration::from_secs(3600);
        FIRST_MISMATCH.insert("l20-gone".into(), old);
        FIRST_MISMATCH.insert("l20-live".into(), old);
        FIRST_MISMATCH.insert("l20-young".into(), std::time::Instant::now());
        let live: std::collections::BTreeSet<String> = ["l20-live".to_string()].into();
        let removed = prune_default_base_mismatches(DEFAULT_BASE_MISMATCH_MAX_AGE, &live);
        assert!(removed >= 1);
        assert!(!FIRST_MISMATCH.contains_key("l20-gone"));
        assert!(FIRST_MISMATCH.contains_key("l20-live"));
        assert!(FIRST_MISMATCH.contains_key("l20-young"));
        forget_default_base_mismatch("l20-live");
        forget_default_base_mismatch("l20-young");
    }

    /// #1168 R300 (review): while a live member advertises the run's default
    /// config the run is never failed; it is handed back for that member.
    #[test]
    fn a_run_is_handed_back_not_failed_while_a_peer_has_its_default_config() {
        let state = crate::serve::test_support::test_state();
        let mut rec = crate::serve::history::RunRecord::queued(
            "r-peer".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        rec.default_base_digest = Some("cccccccccccccccccccc".into());
        state.set_default_base_digest(Some("dddddddddddddddddddd".into()));
        let now = chrono::Utc::now();
        state
            .cluster()
            .set_live_members(vec![crate::serve::history::InstanceRecord {
                instance_id: "peer".into(),
                started_at: now,
                last_heartbeat: now,
                listen: None,
                max_concurrent: 1,
                in_flight: 0,
                state_format: 1,
                pools: None,
                capabilities: Some(crate::serve::history::instance_capabilities_with(Some(
                    "cccccccccccccccccccc",
                ))),
                clock_offset_ms: None,
            }]);
        let err = check_default_base_within(&state, &rec, std::time::Duration::ZERO).unwrap_err();
        assert!(
            matches!(&err, ServeError::Unavailable(m) if m.starts_with(DEFAULT_CONFIG_CHANGED) && m.contains("another member")),
            "{err:?}"
        );
        forget_default_base_mismatch("r-peer");
        state.cluster().set_live_members(Vec::new());
        let err = check_default_base_within(&state, &rec, std::time::Duration::ZERO).unwrap_err();
        assert!(matches!(err, ServeError::Unprocessable { .. }), "{err:?}");
    }

    /// #1168 R300: a stored run executes only where the `--default-config` it
    /// was admitted under is the one this server has.
    #[test]
    fn a_run_admitted_under_other_defaults_waits_then_fails_its_claim() {
        let state = crate::serve::test_support::test_state();
        let mut rec = crate::serve::history::RunRecord::queued(
            "r1".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        let long = std::time::Duration::from_secs(3600);
        // No digest recorded (an older run, or no default config): runs as before.
        assert!(check_default_base_within(&state, &rec, long).is_ok());
        rec.default_base_digest = Some("aaaaaaaaaaaaaaaaaaaa".into());
        // A mismatch within the grace window is retried, not failed: this
        // server may simply not have reloaded yet.
        let waiting = check_default_base_within(&state, &rec, long).unwrap_err();
        assert!(matches!(waiting, ServeError::Unavailable(_)), "{waiting:?}");
        // After the reload the claim goes through.
        state.set_default_base_digest(Some("aaaaaaaaaaaaaaaaaaaa".into()));
        assert!(check_default_base_within(&state, &rec, long).is_ok());
        // A server that never matches fails the run once the window is over.
        state.set_default_base_digest(Some("bbbbbbbbbbbbbbbbbbbb".into()));
        assert!(matches!(
            check_default_base_within(&state, &rec, long),
            Err(ServeError::Unavailable(_))
        ));
        let err = check_default_base_within(&state, &rec, std::time::Duration::ZERO).unwrap_err();
        assert!(
            matches!(&err, ServeError::Unprocessable { message, .. } if message.starts_with("default_config_changed")),
            "{err:?}"
        );
    }

    /// The digest covers the composed document, not resolved values: a changed
    /// environment variable behind `${env:…}` does not change it, a changed
    /// sink does.
    #[test]
    fn the_default_base_digest_ignores_resolved_values() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("base.yaml");
        let write = |sink: &str, env_default: &str| {
            std::fs::write(
                &path,
                format!(
                    "version: 1\nvars: {{ token: \"${{env:FAUCET_R300_TOKEN:-{env_default}}}\" }}\npipeline:\n  sink: {{ type: {sink}, config: {{}} }}\n"
                ),
            )
            .unwrap();
            crate::serve::server::default_base_digest(&path, None).expect("composes")
        };
        let a = write("jsonl", "one");
        assert_eq!(a, write("jsonl", "one"), "stable");
        assert_ne!(
            a,
            write("stdout", "one"),
            "a changed sink is another document"
        );
    }

    #[test]
    fn a_generated_run_checks_the_admitted_row_identities() {
        let yaml = r#"
version: 1
pipeline:
  source:
    type: rest
    config:
      base_url: https://example.invalid
      discovery: { fan_out: true }
  sink: { type: stdout, config: {} }
matrix:
  - id: admitted
  - id: also-admitted
"#;
        let cfg = crate::config::parse_with_extension(yaml, "yaml").unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        let mut loaded = LoadedSubmission {
            default_base: None,
            default_base_digest: None,
            cfg,
            nodes,
            tenant: None,
            policy_pin: None,
        };
        let digest = dynamic_rows_digest(&loaded).unwrap().unwrap();
        let verdict = |loaded: &LoadedSubmission, admitted: Option<&str>, tolerate: bool| {
            dynamic_rows_verdict(
                dynamic_rows_digest(loaded).unwrap().as_deref(),
                admitted,
                tolerate,
            )
        };
        loaded.nodes.reverse();
        assert!(verdict(&loaded, Some(&digest), false).is_ok());
        // A run with no digest is refused once every member records one, and
        // tolerated only while a replica from before the digest may be running.
        assert!(verdict(&loaded, None, false).is_err());
        assert!(verdict(&loaded, None, true).is_ok());
        loaded.nodes[0].id = "new-dataset".into();
        assert!(verdict(&loaded, Some(&digest), false).is_err());
        loaded.nodes.pop();
        assert!(verdict(&loaded, Some(&digest), true).is_err());
    }

    fn generated_rows_submission() -> LoadedSubmission {
        let yaml = r#"
version: 1
pipeline:
  source:
    type: rest
    config:
      base_url: https://example.invalid
      discovery: { fan_out: true }
  sink: { type: stdout, config: {} }
matrix:
  - id: admitted
"#;
        let cfg = crate::config::parse_with_extension(yaml, "yaml").unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        LoadedSubmission {
            default_base: None,
            default_base_digest: None,
            cfg,
            nodes,
            tenant: None,
            policy_pin: None,
        }
    }

    /// A single server (every member records digests) refuses a stored run
    /// with no digest and accepts one with the right digest.
    #[tokio::test]
    async fn a_single_server_refuses_a_run_admitted_without_a_digest() {
        let state = crate::serve::test_support::test_state();
        let loaded = generated_rows_submission();
        let digest = dynamic_rows_digest(&loaded).unwrap().unwrap();
        check_dynamic_rows(&state, &loaded, Some(&digest))
            .await
            .unwrap();
        let err = check_dynamic_rows(&state, &loaded, None).await.unwrap_err();
        assert!(matches!(err, ServeError::Unprocessable { .. }), "{err:?}");
        // A config with no generated rows has nothing to record or compare.
        let mut plain = generated_rows_submission();
        plain.cfg.pipeline.source.as_mut().unwrap().config = serde_json::json!({});
        check_dynamic_rows(&state, &plain, None).await.unwrap();
    }

    /// While a live member lacks the digest capability (a rolling upgrade) a
    /// stored run without a digest is tolerated.
    #[tokio::test]
    async fn a_missing_digest_is_tolerated_while_a_member_lacks_the_capability() {
        use crate::serve::history::RunHistory as _;
        let dir = tempfile::tempdir().unwrap();
        let history = crate::serve::history::sqlite::SqliteHistory::connect(
            &format!("sqlite:{}", dir.path().join("h.db").display()),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(30),
            "old".into(),
        )
        .await
        .unwrap();
        history
            .heartbeat_instance(&crate::serve::history::InstanceHeartbeat {
                started_at: chrono::Utc::now(),
                listen: None,
                max_concurrent: 1,
                in_flight: 0,
                state_format: 0,
                pools: Vec::new(),
                capabilities: Vec::new(),
                clock_offset_ms: None,
            })
            .await
            .unwrap();
        let mut config = crate::serve::test_support::test_config();
        config.cluster.enabled = true;
        let state = ServerState::new(
            &config,
            None,
            tokio_util::sync::CancellationToken::new(),
            std::sync::Arc::new(history),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        // The cached view names a live member that has not got the capability.
        state
            .cluster()
            .set_live_members(vec![crate::serve::history::InstanceRecord {
                instance_id: "peer".into(),
                started_at: chrono::Utc::now(),
                last_heartbeat: chrono::Utc::now(),
                listen: None,
                max_concurrent: 1,
                in_flight: 0,
                state_format: 0,
                pools: None,
                capabilities: None,
                clock_offset_ms: None,
            }]);
        let loaded = generated_rows_submission();
        check_dynamic_rows(&state, &loaded, None).await.unwrap();
        // A digest that does not match is refused whatever the members.
        assert!(
            check_dynamic_rows(&state, &loaded, Some("other"))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn raw_run_loading_applies_default_status_selection() {
        let yaml = r#"
version: 1
pipeline:
  source: { type: csv, config: { path: input.csv } }
  sources:
    draft: { type: csv, config: { path: input.csv }, status: draft }
  sink: { type: stdout, config: {} }
matrix:
  - id: live
  - id: parked
    source: { ref: draft }
"#;
        let state = crate::serve::test_support::test_state();
        let sub = Submission::new(yaml, ConfigFormat::Yaml).for_run();
        let loaded = load(&state, &Principal::local(), sub).await.unwrap();
        assert_eq!(
            loaded
                .nodes
                .iter()
                .map(|n| n.id.as_str())
                .collect::<Vec<_>>(),
            ["live"]
        );
        let select = crate::select::SelectionRequest {
            select: vec!["parked".into()],
            ..Default::default()
        };
        let loaded = load(&state, &Principal::local(), sub.selected(Some(&select)))
            .await
            .unwrap();
        assert_eq!(
            loaded
                .nodes
                .iter()
                .map(|n| n.id.as_str())
                .collect::<Vec<_>>(),
            ["parked"]
        );
    }

    #[tokio::test]
    async fn raw_run_accepts_an_empty_offset_partition() {
        let yaml = r#"
version: 1
pipeline:
  source: { type: csv, config: { path: 'missing-${partition.id}.csv' } }
  sink: { type: stdout, config: {} }
partition: { kind: offset, total: 0, chunk_size: 10 }
"#;
        let state = crate::serve::test_support::test_state();
        let admitted = admit(
            &state,
            &Principal::local(),
            Submission::new(yaml, ConfigFormat::Yaml).for_run(),
            Gates::writing(),
        )
        .await
        .unwrap();
        assert!(admitted.loaded.nodes.is_empty());
        assert!(!admitted.loaded.is_topology());
    }

    /// Every writing operation passes `admit` and the replay start: while the
    /// history is unreachable both refuse before loading anything (#1050).
    #[tokio::test]
    async fn nothing_that_writes_is_admitted_while_the_history_is_unreachable() {
        let (state, down) = crate::serve::test_support::flaky_state();
        assert!(refuse_while_unavailable(&state).is_ok());
        down.store(true, std::sync::atomic::Ordering::Release);
        let _ = state.history().get("trip").await;
        assert!(state.history().degraded());
        let principal = Principal::local();
        let err = admit(
            &state,
            &principal,
            Submission::new("not even yaml: [", ConfigFormat::Yaml),
            Gates::writing(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, ServeError::Unavailable(m) if m.contains("history unavailable")),
            "{err:?}"
        );
        let replay = replay::start(&state, "r", "dlq", None, "ops", None)
            .await
            .err()
            .unwrap();
        assert!(matches!(replay, ServeError::Unavailable(_)));
    }

    #[cfg(feature = "policy")]
    #[tokio::test]
    async fn admission_waits_for_a_pending_policy_seed() {
        let state = crate::serve::test_support::test_state();
        state.set_policy_seed_pending(true);
        let err = refuse_while_unavailable(&state).unwrap_err();
        assert!(matches!(&err, ServeError::Unavailable(m) if m.contains("--policy")));
        state.set_policy_seed_pending(false);
        assert!(refuse_while_unavailable(&state).is_ok());
    }

    /// PR #1194 round 2 (R2S2): a tenant's run of an operator's template needs
    /// every member to confine it; other runs do not, and this build
    /// advertises the capability.
    #[test]
    fn a_tenant_run_needs_members_that_confine_it() {
        let mut actor = crate::serve::rbac::AuthContext::system("t");
        actor.tenant = Some("acme".into());
        let tenant = Principal::new(actor, crate::runtime::Origin::Trusted);
        assert!(needs_tenant_runtime_policy(&tenant));
        assert!(!needs_tenant_runtime_policy(&Principal::local()));
        let caller = Principal::new(
            tenant.actor(),
            crate::runtime::Origin::Caller {
                allow_subprocess: false,
            },
        );
        assert!(!needs_tenant_runtime_policy(&caller));
        assert!(
            crate::serve::history::INSTANCE_CAPABILITIES
                .contains(&crate::serve::history::CAP_TENANT_RUNTIME_POLICY)
        );
    }

    /// A pinned run waits until every cluster member enforces pins (#1051);
    /// a member that advertises nothing counts as lacking them.
    #[tokio::test]
    async fn a_member_without_policy_pins_holds_pinned_runs() {
        use crate::serve::history::{CAP_POLICY_PIN, InstanceRecord};
        let single = crate::serve::test_support::test_state();
        assert!(
            require_member_capability(&single, CAP_POLICY_PIN, POLICY_PIN_REFUSAL)
                .await
                .is_ok()
        );
        let state = crate::serve::test_support::test_state_clustered();
        let member = |caps: Option<Vec<String>>| InstanceRecord {
            instance_id: "peer".into(),
            started_at: chrono::Utc::now(),
            last_heartbeat: chrono::Utc::now(),
            listen: None,
            max_concurrent: 1,
            in_flight: 0,
            state_format: 0,
            pools: None,
            capabilities: caps,
            clock_offset_ms: None,
        };
        state
            .cluster()
            .set_live_members(vec![member(Some(vec![CAP_POLICY_PIN.into()]))]);
        assert!(
            require_member_capability(&state, CAP_POLICY_PIN, POLICY_PIN_REFUSAL)
                .await
                .is_ok()
        );
        // An older member: the cached view is re-read (memory has no
        // members), and a member that is gone no longer holds anything.
        state.cluster().set_live_members(vec![member(None)]);
        assert!(
            require_member_capability(&state, CAP_POLICY_PIN, POLICY_PIN_REFUSAL)
                .await
                .is_ok()
        );
        assert!(state.cluster().live_members().is_empty());
        // A live 1.17 member in the shared history: refused, 503.
        let dir = tempfile::tempdir().unwrap();
        let history = crate::serve::history::sqlite::SqliteHistory::connect(
            &format!("sqlite:{}", dir.path().join("h.db").display()),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(30),
            "old".into(),
        )
        .await
        .unwrap();
        use crate::serve::history::RunHistory as _;
        history
            .heartbeat_instance(&crate::serve::history::InstanceHeartbeat {
                started_at: chrono::Utc::now(),
                listen: None,
                max_concurrent: 1,
                in_flight: 0,
                state_format: 0,
                pools: Vec::new(),
                capabilities: Vec::new(),
                clock_offset_ms: None,
            })
            .await
            .unwrap();
        let mut config = crate::serve::test_support::test_config();
        config.cluster.enabled = true;
        let mixed = ServerState::new(
            &config,
            None,
            tokio_util::sync::CancellationToken::new(),
            std::sync::Arc::new(history),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        mixed.cluster().set_live_members(vec![member(None)]);
        let err = require_member_capability(&mixed, CAP_POLICY_PIN, POLICY_PIN_REFUSAL)
            .await
            .unwrap_err();
        assert!(matches!(&err, ServeError::Unavailable(m) if m.contains("rolling upgrade")));
    }

    /// A caller's config that opens a listener waits until every member
    /// holds listeners to `--allow-listen`; one that opens none does not.
    #[cfg(all(feature = "source-webhook", feature = "sink-jsonl"))]
    #[tokio::test]
    async fn a_member_without_listener_checks_holds_caller_listeners() {
        use crate::serve::history::RunHistory as _;
        let dir = tempfile::tempdir().unwrap();
        let history = crate::serve::history::sqlite::SqliteHistory::connect(
            &format!("sqlite:{}", dir.path().join("h.db").display()),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(30),
            "old".into(),
        )
        .await
        .unwrap();
        history
            .heartbeat_instance(&crate::serve::history::InstanceHeartbeat {
                started_at: chrono::Utc::now(),
                listen: None,
                max_concurrent: 1,
                in_flight: 0,
                state_format: 0,
                pools: Vec::new(),
                capabilities: Vec::new(),
                clock_offset_ms: None,
            })
            .await
            .unwrap();
        let mut config = crate::serve::test_support::test_config();
        config.cluster.enabled = true;
        let mixed = ServerState::new(
            &config,
            None,
            tokio_util::sync::CancellationToken::new(),
            std::sync::Arc::new(history),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        mixed
            .cluster()
            .set_live_members(vec![crate::serve::history::InstanceRecord {
                instance_id: "old".into(),
                started_at: chrono::Utc::now(),
                last_heartbeat: chrono::Utc::now(),
                listen: None,
                max_concurrent: 1,
                in_flight: 0,
                state_format: 0,
                pools: None,
                capabilities: None,
                clock_offset_ms: None,
            }]);
        let actor = crate::serve::rbac::AuthContext {
            principal: "alice".into(),
            role: crate::serve::rbac::Role::Operator,
            source_ip: None,
            tenant: None,
        };
        let principal = crate::runtime::Principal::caller(&mixed, actor);
        let out = dir.path().join("o.jsonl").display().to_string();
        let run = |source: serde_json::Value| -> SubmitRequest {
            serde_json::from_value(serde_json::json!({ "config": serde_json::json!({
                "version": 1,
                "pipeline": { "source": source,
                              "sink": { "type": "jsonl", "config": { "path": out, "append": true } } }
            }).to_string(), "config_format": "json" }))
            .unwrap()
        };
        let err = submit(
            &mixed,
            &principal,
            run(serde_json::json!({ "type": "webhook",
                "config": { "listen_addr": "127.0.0.1:29100" } })),
            Approval::Required,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, ServeError::Unavailable(m) if m == REFERENCE_KINDS_REFUSAL),
            "{err:?}"
        );
        let csv = dir.path().join("in.csv");
        std::fs::write(&csv, "id\n1\n").unwrap();
        let other = submit(
            &mixed,
            &principal,
            run(serde_json::json!({ "type": "csv",
                "config": { "path": csv.display().to_string() } })),
            Approval::Required,
        )
        .await;
        assert!(
            !matches!(&other, Err(ServeError::Unavailable(m)) if m == REFERENCE_KINDS_REFUSAL),
            "{other:?}"
        );
    }

    /// A caller's config whose client a pin-servers switch keeps on its
    /// servers waits until every member forces the switch.
    #[cfg(all(feature = "source-nats", feature = "sink-jsonl"))]
    #[tokio::test]
    async fn a_member_without_server_pinning_holds_caller_nats_configs() {
        use crate::serve::history::RunHistory as _;
        let dir = tempfile::tempdir().unwrap();
        let history = crate::serve::history::sqlite::SqliteHistory::connect(
            &format!("sqlite:{}", dir.path().join("h.db").display()),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(30),
            "old".into(),
        )
        .await
        .unwrap();
        history
            .heartbeat_instance(&crate::serve::history::InstanceHeartbeat {
                started_at: chrono::Utc::now(),
                listen: None,
                max_concurrent: 1,
                in_flight: 0,
                state_format: 0,
                pools: Vec::new(),
                capabilities: Vec::new(),
                clock_offset_ms: None,
            })
            .await
            .unwrap();
        let mut config = crate::serve::test_support::test_config();
        config.cluster.enabled = true;
        let mixed = ServerState::new(
            &config,
            None,
            tokio_util::sync::CancellationToken::new(),
            std::sync::Arc::new(history),
            crate::serve::logs::LogHub::new(),
            None,
            #[cfg(feature = "triggers")]
            crate::serve::triggers::health::TriggersHandle::empty(),
        );
        mixed
            .cluster()
            .set_live_members(vec![crate::serve::history::InstanceRecord {
                instance_id: "old".into(),
                started_at: chrono::Utc::now(),
                last_heartbeat: chrono::Utc::now(),
                listen: None,
                max_concurrent: 1,
                in_flight: 0,
                state_format: 0,
                pools: None,
                capabilities: None,
                clock_offset_ms: None,
            }]);
        let actor = crate::serve::rbac::AuthContext {
            principal: "alice".into(),
            role: crate::serve::rbac::Role::Operator,
            source_ip: None,
            tenant: None,
        };
        let principal = crate::runtime::Principal::caller(&mixed, actor);
        let out = dir.path().join("o.jsonl").display().to_string();
        let run = |source: serde_json::Value| -> SubmitRequest {
            serde_json::from_value(serde_json::json!({ "config": serde_json::json!({
                "version": 1,
                "pipeline": { "source": source,
                              "sink": { "type": "jsonl", "config": { "path": out, "append": true } } }
            }).to_string(), "config_format": "json" }))
            .unwrap()
        };
        let err = submit(
            &mixed,
            &principal,
            run(serde_json::json!({ "type": "nats",
                "config": { "servers": ["nats://n.example.com:4222"], "subject": "s",
                            "max_messages": 1 } })),
            Approval::Required,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, ServeError::Unavailable(m) if m == PIN_SERVERS_REFUSAL),
            "{err:?}"
        );
        let csv = dir.path().join("in.csv");
        std::fs::write(&csv, "id\n1\n").unwrap();
        let other = submit(
            &mixed,
            &principal,
            run(serde_json::json!({ "type": "csv",
                "config": { "path": csv.display().to_string() } })),
            Approval::Required,
        )
        .await;
        assert!(
            !matches!(&other, Err(ServeError::Unavailable(m)) if m == PIN_SERVERS_REFUSAL),
            "{other:?}"
        );
    }

    /// A tenant can cancel its own run on this replica from the registry,
    /// without reading the history (#1050); another tenant's run is hidden.
    #[tokio::test]
    async fn a_tenant_cancels_its_own_run_without_the_history() {
        let (state, down) = crate::serve::test_support::flaky_state();
        let token = tokio_util::sync::CancellationToken::new();
        state
            .registry()
            .register_run("r1".into(), token.clone(), Some("acme".into()));
        down.store(true, std::sync::atomic::Ordering::Release);
        let tenant = |t: &str| {
            Principal::new(
                AuthContext {
                    principal: "p".into(),
                    role: crate::serve::rbac::Role::Operator,
                    source_ip: None,
                    tenant: Some(t.into()),
                },
                Origin::Trusted,
            )
        };
        assert!(matches!(
            cancel(&state, &tenant("globex"), "r1").await,
            Err(ServeError::NotFound)
        ));
        assert!(!token.is_cancelled());
        assert_eq!(
            cancel(&state, &tenant("acme"), "r1").await.unwrap(),
            CancelOutcome::Requested
        );
        assert!(token.is_cancelled());
    }

    /// A panic in rollback, verify or replay work becomes an error inside its
    /// task, so the audit written after it in the same task still lands.
    #[tokio::test]
    async fn a_panic_in_detached_work_still_reaches_the_audit_after_it() {
        let state = crate::serve::test_support::test_state();
        let audit_state = state.clone();
        let outcome = detached(None, async move {
            let outcome: Result<(), crate::error::CliError> =
                caught("rollback", async { panic!("sink blew up") }).await;
            if let Err(e) = &outcome {
                crate::serve::audit::write_detail(
                    &audit_state,
                    &crate::serve::rbac::AuthContext::system("t"),
                    "run.rollback",
                    Some("r1".into()),
                    e.to_string(),
                    "error",
                )
                .await;
            }
            outcome
        })
        .await
        .expect("the task itself does not fail");
        let err = outcome.unwrap_err().to_string();
        assert!(err.contains("rollback panicked: sink blew up"), "{err}");
        let audit = state
            .history()
            .list_audit(&crate::serve::history::AuditFilter {
                limit: 100,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            audit
                .iter()
                .any(|a| a.action == "run.rollback" && a.result == "error"),
            "{audit:?}"
        );
        let owned: Result<(), _> = caught("verify", async {
            std::panic::panic_any(String::from("owned"))
        })
        .await;
        assert!(
            owned
                .unwrap_err()
                .to_string()
                .contains("verify panicked: owned")
        );
        let opaque: Result<(), _> = caught("replay", async { std::panic::panic_any(7u8) }).await;
        assert!(opaque.unwrap_err().to_string().contains("unknown panic"));
        assert_eq!(caught("x", async { Ok(3) }).await.unwrap(), 3);
    }

    /// A dropped request cancels detached work cooperatively and lets it
    /// finish (here: record that it saw the cancel) instead of dropping it.
    #[tokio::test]
    async fn dropping_the_request_cancels_detached_work_without_dropping_it() {
        let cancel = tokio_util::sync::CancellationToken::new();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let seen = cancel.clone();
        let request = detached(Some(cancel.clone()), async move {
            seen.cancelled().await;
            let _ = done_tx.send("flushed");
        });
        let aborted = tokio::time::timeout(std::time::Duration::from_millis(50), request).await;
        assert!(
            aborted.is_err(),
            "the request was dropped while the work ran"
        );
        assert!(cancel.is_cancelled());
        assert_eq!(done_rx.await.unwrap(), "flushed");

        let ok = detached(Some(tokio_util::sync::CancellationToken::new()), async {
            7
        })
        .await
        .unwrap();
        assert_eq!(ok, 7);
    }
}
