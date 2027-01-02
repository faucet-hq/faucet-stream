//! Registration + materialization of pipeline templates (#444).
//!
//! Pure orchestration over [`crate::serve::history::RunHistory`]'s template
//! methods and [`crate::params`]; no HTTP, no clap, no MCP shapes — the three
//! front-ends are thin adapters over the two entry points here.

use crate::error::{CliError, CliResult};
use crate::hub::TemplateKind;
use crate::params::{self, BindMode, ParamsSpec, SuppliedParams};
use crate::serve::config::HistoryBackendSpec;
use crate::serve::history::templates::{
    DeprecationRecord, TemplateDraft, TemplateId, TemplateRecord, TemplateState, TemplateStatus,
    TemplateSummary, VersionChannel, VersionSelector,
};
use crate::serve::history::{self, RunHistory};
use crate::serve::load::ConfigFormat;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Map a registry read/write failure: a degraded run-history backend is
/// [`CliError::HistoryUnavailable`] (retryable), anything else internal.
/// A failed label write: evidence that stopped deciding the version is a
/// refusal, anything else a registry error.
fn label_write_err(
    id: &str,
    version: u32,
    action: &str,
    what: &str,
    e: history::HistoryError,
) -> CliError {
    match e {
        history::HistoryError::StaleEvidence(why) => {
            crate::templates::bundle::stale_evidence(id, version, action, why)
        }
        history::HistoryError::VersionNotFound { id, version } => {
            CliError::UnknownPipelineTemplate {
                id,
                version: Some(version),
            }
        }
        history::HistoryError::LaunchRaced {
            id,
            expected,
            found,
        } => CliError::TemplateLaunchRaced {
            id,
            expected,
            found,
        },
        other => registry_err(what, other),
    }
}

pub(crate) fn registry_err(what: &str, e: history::HistoryError) -> CliError {
    match e {
        history::HistoryError::Degraded(m) => CliError::HistoryUnavailable(m),
        // As `ServeError::from` decides (#1051): one that may pass is retryable.
        e if e.is_transient() => CliError::HistoryUnavailable(e.to_string()),
        e @ history::HistoryError::TemplateKindConflict { .. } => CliError::Config(e.to_string()),
        other => CliError::Internal(format!("{what}: {other}")),
    }
}
use std::time::Duration;

/// The registry handle. Any `RunHistory` backend will do — `faucet serve` passes
/// its own `--history` store so templates live beside run records; the CLI
/// connects one from `--store` / the config's `catalog:` block.
pub type TemplateStore = Arc<dyn RunHistory>;

/// A registration, before validation.
#[derive(Debug, Clone)]
pub struct RegisterRequest {
    /// Explicit id. When `None` the id is derived from the config's `name:`.
    pub id: Option<String>,
    /// The config document, stored verbatim.
    pub body: String,
    pub format: ConfigFormat,
    /// Free-text description (falls back to nothing).
    pub description: Option<String>,
    /// Named environment channels to point at the newly registered version. The
    /// version number itself always auto-increments; these are the human-facing
    /// pointers (`dev`, `pre-prod`, …) moved onto it in the same step. Derived
    /// channels are rejected.
    pub tags: Vec<VersionChannel>,
    /// Launch the newly registered version immediately, making it `stable`.
    /// Without this a register is inert — a new build never moves existing
    /// callers, which is the point of the model — so this is the explicit
    /// "register and go live" shortcut.
    pub launch: bool,
    /// Principal performing the registration, for provenance.
    pub created_by: Option<String>,
}

/// The actor a local `faucet template` command records (#998): `local:<user>`
/// from `$USER` / `$USERNAME`, else `local`.
pub fn local_actor() -> String {
    local_actor_from(
        std::env::var("USER")
            .ok()
            .or_else(|| std::env::var("USERNAME").ok()),
    )
}

fn local_actor_from(user: Option<String>) -> String {
    match user.as_deref().map(str::trim) {
        Some(u) if !u.is_empty() => format!("local:{u}"),
        _ => "local".to_string(),
    }
}

/// What [`register_tested`] did: the new version, its test run, its launch.
#[derive(Debug)]
pub struct Registration {
    pub record: TemplateRecord,
    /// The bundle run recorded on the new version (every version with a
    /// `tests:` block is tested as it is registered).
    pub tests: Option<crate::serve::history::templates::TemplateTestResult>,
    /// The version whose `tests:` block this one inherited: a launched
    /// template's new version registered without one gets the newest earlier
    /// block written into its stored body.
    pub tests_inherited_from: Option<u32>,
    /// The launch, when the request asked for one.
    pub launch: Option<LaunchOutcome>,
    /// What failed after the version was stored — its test run, a channel or
    /// the launch. The version stays registered either way.
    pub after: Option<CliError>,
    /// Which step `after` came from.
    pub after_stage: Option<RegistrationStage>,
    /// Other templates' newest versions re-tested because their last run
    /// failed for want of this one as a companion (#951).
    pub companions_retested: Vec<crate::serve::history::templates::TemplateTestResult>,
}

/// A step a registration runs after the version is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegistrationStage {
    /// The version's test bundle run.
    Test,
    /// Pointing a requested channel at the version.
    Channel,
    /// The requested launch.
    Launch,
}

impl RegistrationStage {
    /// The audit action a refusal at this step is recorded under.
    pub fn audit_action(self) -> &'static str {
        match self {
            RegistrationStage::Test => "template.test",
            RegistrationStage::Channel => "template.promote",
            RegistrationStage::Launch => "template.launch",
        }
    }
}

/// A template rendered for one trigger: a config document with every
/// `${param.*}` bound, ready to hand to the ordinary run path.
#[derive(Debug, Clone)]
pub struct MaterializedConfig {
    pub template_id: String,
    pub version: u32,
    /// The config's own `name:`, for the run record.
    pub name: Option<String>,
    /// JSON config document (params bound). JSON regardless of how the template
    /// was registered — one canonical hand-off shape for the run path.
    pub body: String,
    /// Bound param values with `secret: true` entries replaced by `"***"` — the
    /// only form safe to echo, audit, or persist.
    pub params_redacted: BTreeMap<String, Value>,
    /// True when the caller supplied the value of a `secret: true` param (a
    /// secret bound from its default does not count — it can be deferred).
    pub used_secret_params: bool,
    /// The text of every bound secret value: what a clustered server seals
    /// out of the persisted body (#956).
    pub secret_texts: params::SecretTexts,
    /// The sink template composed in (a source-template run), with its version.
    pub sink_id: Option<String>,
    pub sink_version: Option<u32>,
    /// Per-stream write-mode resolution of a composed run (empty for a
    /// `kind: pipeline` template).
    pub streams: Vec<crate::hub::compose::StreamPlan>,
    /// The deployment overlay applied (#679): a registered id and version, or
    /// `inline` for one supplied with the trigger.
    pub overlay_id: Option<String>,
    pub overlay_version: Option<u32>,
    /// What the overlay set (`pipeline.state`, `matrix.orders.dlq`, …).
    pub overlay_contributes: Vec<String>,
    /// Operator-facing warnings about the composed run.
    pub warnings: Vec<String>,
    /// Set when the run went ahead with `allow_untested` on a version whose
    /// tests are not `passing` (#856): that version's status, for the run's
    /// label and the audit log.
    pub untested: Option<crate::template_tests::TestStatus>,
    /// The row selection to apply to the materialized config's rows (#741):
    /// the caller's for a `pipeline`; for a composed run, the streams the
    /// caller's selection resolved to (the composition carries only those).
    pub selection: Option<crate::select::SelectionRequest>,
    /// The run request's completion dependencies (#960), already folded into
    /// [`Self::body`]: the caller's for a `pipeline`; for a composed run, the
    /// edges of the streams the composition carries.
    pub depends_on: Option<crate::run_deps::RunDependencies>,
    /// Where [`Self::body`] holds text the caller chose through a param
    /// (#989): `faucet serve` holds those values to the caller reference
    /// policy although the body loads trusted.
    pub caller_fields: params::CallerFields,
}

impl MaterializedConfig {
    /// Wire format of [`Self::body`]. Always JSON.
    pub fn format(&self) -> ConfigFormat {
        ConfigFormat::Json
    }
}

/// Parse a config document by declared format into an untyped value.
pub fn parse_body(body: &str, format: ConfigFormat) -> CliResult<Value> {
    match format {
        ConfigFormat::Yaml => {
            crate::yaml::from_str(body).map_err(|e| CliError::Config(format!("invalid YAML: {e}")))
        }
        ConfigFormat::Json => {
            serde_json::from_str(body).map_err(|e| CliError::Config(format!("invalid JSON: {e}")))
        }
    }
}

/// Validate a submitted config and append it as a new template version.
///
/// Validation deliberately runs against a **placeholder binding**: required
/// params have no value at registration time, so each is filled with a
/// type-shaped stand-in and the config is then taken through the real
/// `PipelineConfig` parse plus `expand` (matrix mode) or
/// [`crate::topology::validate_topology_spec`] (topology mode). That checks
/// everything structural — grammar, named templates, the matrix graph
/// (parent/`depends_on` cycles, duplicate state keys), the exactly-once and
/// write-mode gates, edge endpoints — without resolving a single secret or
/// constructing a single connector. Node arity in topology mode is validated
/// when the graph is built, i.e. at trigger time, because building it requires
/// live connectors that a placeholder-bound config must not create.
/// What [`register`] establishes before it writes anything: the parsed
/// document, its declared params, kind, derived id, and — for a complete
/// pipeline — the validated config. [`preview_register`] (#703) exposes it
/// without registering.
struct Prelude {
    doc: Value,
    declared: ParamsSpec,
    kind: TemplateKind,
    name: Option<String>,
    id: TemplateId,
    pipeline: Option<crate::config::PipelineConfig>,
    bundle: Option<crate::template_tests::TestBundle>,
    /// The body to store: the submitted one, or it plus an inherited `tests:`.
    body: String,
    tests_inherited_from: Option<u32>,
}

async fn register_prelude(store: &TemplateStore, req: &RegisterRequest) -> CliResult<Prelude> {
    let doc = parse_body(&req.body, req.format)?;
    if !doc.is_object() {
        return Err(CliError::Config(
            "a template must be a YAML/JSON mapping (`kind: source-template`, `kind: sink-template`, \
             or `kind: pipeline`)"
                .into(),
        ));
    }

    // The declared trigger surface, validated and stored alongside the body so
    // callers can discover it without re-parsing. Hub templates declare theirs
    // at the top level too.
    let declared = params::declared(&doc)?;

    // Dispatch on `kind:`. A kind-less document is the pre-#571 full-pipeline
    // template: still accepted, as `pipeline`, but deprecated — the hub kinds
    // are the model (RFC 0008).
    let mut pipeline_cfg: Option<crate::config::PipelineConfig> = None;
    let detected = crate::hub::detect_kind(&doc);
    crate::requires::check_document(
        &doc,
        detected.map_or("pipeline", |k| match k {
            TemplateKind::SourceTemplate => "source template",
            TemplateKind::SinkTemplate => "sink template",
            TemplateKind::Deployment => "deployment overlay",
            TemplateKind::TestSuite => "test suite",
            _ => "pipeline",
        }),
    )?;
    let (kind, name) = match detected {
        Some(TemplateKind::SourceTemplate) => {
            let t: crate::hub::SourceTemplate = serde_json::from_value(doc.clone())
                .map_err(|e| CliError::Config(format!("source-template: {e}")))?;
            t.validate()?;
            registry_lint(&t.id(), crate::hub::catalog::lint_source_all(&t))?;
            (TemplateKind::SourceTemplate, Some(t.id()))
        }
        Some(TemplateKind::SinkTemplate) => {
            let t: crate::hub::SinkTemplate = serde_json::from_value(doc.clone())
                .map_err(|e| CliError::Config(format!("sink-template: {e}")))?;
            t.validate()?;
            registry_lint(&t.id(), crate::hub::catalog::lint_sink_all(&t))?;
            (TemplateKind::SinkTemplate, Some(t.id()))
        }
        Some(TemplateKind::Deployment) => {
            let t = crate::hub::DeploymentTemplate::from_value(doc.clone())?;
            registry_lint(&t.id(), crate::hub::catalog::lint_deployment(&t))?;
            (TemplateKind::Deployment, Some(t.id()))
        }
        Some(TemplateKind::TestSuite) => {
            let t = crate::template_tests::bundle::parse_test_suite(doc.clone())?;
            if let Some(v) =
                crate::templates::bundle::registered_release(store, &t.id(), &t.release_version()?)
                    .await?
            {
                return Err(CliError::Config(format!(
                    "release {} of test-suite '{}' is already registered as v{v} — a release is \
                     immutable once registered; bump `release:`",
                    t.release,
                    t.id()
                )));
            }
            (TemplateKind::TestSuite, Some(t.id()))
        }
        Some(TemplateKind::Pipeline) | None => {
            if detected.is_none() {
                tracing::warn!(
                    id = req.id.as_deref().unwrap_or("<derived>"),
                    "registering a full pipeline config without `kind:` is deprecated — the \
                     registry's model is `kind: source-template` composed with `kind: \
                     sink-template` (RFC 0008); add `kind: pipeline` to keep registering a \
                     complete config explicitly"
                );
            }
            let cfg = validate_pipeline_body(&doc)?;
            let pipeline_name = cfg.name.clone();
            pipeline_cfg = Some(cfg);
            (TemplateKind::Pipeline, pipeline_name)
        }
    };

    let id = match (&req.id, kind != TemplateKind::Pipeline) {
        // A hub template's registry id is its `name` — compose uses the name for
        // the pipeline name / state keys, so the two must not diverge.
        (Some(raw), true) => {
            let id = TemplateId::parse(raw)?;
            if Some(id.as_str()) != name.as_deref() {
                return Err(CliError::Config(format!(
                    "a {kind} is registered under its own hub id ('{}' — `owner/name`, or `name` for an official template); drop `--id` or make it match",
                    name.as_deref().unwrap_or("")
                )));
            }
            id
        }
        (None, true) => TemplateId::parse(name.as_deref().unwrap_or_default())?,
        (Some(raw), false) => TemplateId::parse(raw)?,
        (None, false) => {
            let name = name.as_deref().ok_or_else(|| {
                CliError::Config(
                    "no template id given and the config has no `name:` to derive one from — \
                     pass an explicit id"
                        .into(),
                )
            })?;
            TemplateId::from_config_name(name)?
        }
    };

    // A re-register must keep the kind: a source template cannot silently
    // become a pipeline (or vice versa) under the same id — every existing
    // pairing would break at trigger time.
    if let Some(prev) = store
        .template_get(id.as_str(), None)
        .await
        .map_err(|e| crate::templates::store::registry_err("template registry read", e))?
        && prev.kind != kind
    {
        return Err(CliError::Config(format!(
            "template '{id}' is a {} — a {kind} cannot be registered under the same id (use another id, or delete it first)",
            prev.kind
        )));
    }

    // Reject a derived channel before writing anything, so a bad request never
    // leaves a half-registered version behind.
    for tag in &req.tags {
        reject_derived(*tag)?;
    }

    // The bundle, and every shared suite it requires resolving to a
    // registered release in range — an unsatisfiable range fails here, not
    // at launch time.
    // The registry writes these into a version; a submitted document that
    // carries them would forge a lineage or a suite lock.
    if let Some(t) = doc.get("tests") {
        for key in ["inherited_from", "locked_suites"] {
            if t.get(key).is_some() {
                return Err(CliError::Config(format!(
                    "tests: `{key}` is written by the registry when a version is registered, \
                     not by hand — remove it"
                )));
            }
        }
    }
    let mut bundle = match kind {
        TemplateKind::TestSuite => None,
        k => crate::template_tests::bundle::bundle_of(&doc, k)?,
    };
    // Once launched, every new version carries tests: one registered without
    // a `tests:` block takes the newest earlier block into its own body, so
    // the version (and its hash) still is "template + its tests".
    let mut body = req.body.clone();
    let mut tests_inherited_from = None;
    if bundle.is_none()
        && kind != TemplateKind::TestSuite
        && !store
            .template_launches(id.as_str())
            .await
            .map_err(|e| crate::templates::store::registry_err("template registry read", e))?
            .is_empty()
    {
        let (from, mut tests) = crate::templates::bundle::inheritable_tests(store, id.as_str())
            .await?
            .ok_or_else(|| CliError::TestsRequired {
                id: id.as_str().to_string(),
            })?;
        if let Some(t) = tests.as_object_mut() {
            t.insert("inherited_from".into(), Value::from(from));
        }
        body = crate::templates::bundle::with_tests(&req.body, req.format, &tests)?;
        bundle = crate::template_tests::bundle::bundle_of(&parse_body(&body, req.format)?, kind)?;
        tests_inherited_from = Some(from);
    }
    // Shared suites are copied in at their resolved releases, like a
    // lockfile: an unsatisfiable range fails here, and a later release or a
    // deleted suite never changes what this version tests. Inherited tests
    // keep the lock they were registered with.
    if let Some(b) = &bundle
        && !b.requires_suites.is_empty()
        && (tests_inherited_from.is_none() || !b.fully_locked())
    {
        let locked = crate::templates::bundle::lock_suites(store, b).await?;
        let mut tests = parse_body(&body, req.format)?
            .get("tests")
            .cloned()
            .unwrap_or_default();
        if let Some(t) = tests.as_object_mut() {
            t.insert(
                "locked_suites".into(),
                serde_json::to_value(&locked)
                    .map_err(|e| CliError::Internal(format!("locking shared suites: {e}")))?,
            );
        }
        body = crate::templates::bundle::with_tests(&body, req.format, &tests)?;
        bundle = crate::template_tests::bundle::bundle_of(&parse_body(&body, req.format)?, kind)?;
    }
    Ok(Prelude {
        doc,
        declared,
        kind,
        name,
        id,
        pipeline: pipeline_cfg,
        bundle,
        body,
        tests_inherited_from,
    })
}

/// What registering `req` would do (#703): the id and kind it resolves to,
/// the version it would follow, and — for a complete pipeline — one plan
/// report per root row. Validates exactly as [`register`] does; writes nothing.
#[derive(Debug)]
pub struct RegisterPreview {
    pub id: String,
    pub kind: TemplateKind,
    /// The newest version already registered under this id, if any.
    pub previous_version: Option<u32>,
    pub rows: Vec<crate::commands::plan::PlanReport>,
}

pub async fn preview_register(
    store: &TemplateStore,
    req: &RegisterRequest,
) -> CliResult<RegisterPreview> {
    let prelude = register_prelude(store, req).await?;
    let previous_version = store
        .template_get(prelude.id.as_str(), None)
        .await
        .map_err(|e| crate::templates::store::registry_err("template registry read", e))?
        .map(|r| r.version);
    let rows = match &prelude.pipeline {
        Some(cfg) => crate::expand::expand(&crate::partition::offline(cfg))?
            .iter()
            .filter(|n| matches!(n.role, crate::expand::NodeRole::Root))
            .map(crate::commands::plan::build_plan_report)
            .collect(),
        None => Vec::new(),
    };
    Ok(RegisterPreview {
        id: prelude.id.as_str().to_string(),
        kind: prelude.kind,
        previous_version,
        rows,
    })
}

pub async fn register(store: &TemplateStore, req: RegisterRequest) -> CliResult<TemplateRecord> {
    register_tested(store, req).await.map(|r| r.record)
}

/// [`register`], also running and recording the new version's test bundle,
/// then moving `req.tags` / `req.launch` onto it through the label check. A
/// refused label leaves the version registered, unlabelled, and says so.
pub async fn register_tested(
    store: &TemplateStore,
    req: RegisterRequest,
) -> CliResult<Registration> {
    let mut r = register_staged(store, req).await?;
    match r.after.take() {
        Some(e) => Err(e),
        None => Ok(r),
    }
}

/// [`register_tested`], returning the stored version even when its test run,
/// a channel or the launch then failed (in [`Registration::after`]) — so a
/// caller can audit the registration before reporting the refusal.
pub async fn register_staged(
    store: &TemplateStore,
    req: RegisterRequest,
) -> CliResult<Registration> {
    let Prelude {
        doc,
        declared,
        kind,
        name,
        id,
        bundle,
        body,
        tests_inherited_from,
        ..
    } = register_prelude(store, &req).await?;

    // `--launch` goes through the same guard `launch` enforces: a retired
    // template's `stable` must not advance behind its back.
    if req.launch
        && store
            .template_deprecation(id.as_str())
            .await
            .map_err(|e| crate::templates::store::registry_err("template registry read", e))?
            .is_some()
    {
        return Err(CliError::Config(format!(
            "template '{id}' is deprecated, so a new version cannot be launched — un-deprecate \
             it first with `faucet template deprecate {id} --undo`, or register without \
             `--launch`"
        )));
    }

    // A hub template carries its own `description:` — the document is the
    // source of truth, so an edit to it shows on re-register (and sync). For a
    // pipeline, a description describes the *template*, not the build, so carry
    // the previous version's forward when the caller omits one; without this, a
    // deploy that re-registers without `--description` blanks the listing.
    let own = match kind {
        TemplateKind::SourceTemplate
        | TemplateKind::SinkTemplate
        | TemplateKind::Deployment
        | TemplateKind::TestSuite => doc
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_string),
        TemplateKind::Pipeline => None,
    };
    let description = match (own, &req.description) {
        (Some(d), _) => Some(d),
        (None, Some(d)) => Some(d.clone()),
        (None, None) => store
            .template_get(id.as_str(), None)
            .await
            .map_err(|e| crate::templates::store::registry_err("template registry read", e))?
            .and_then(|prev| prev.description),
    };

    let draft = TemplateDraft {
        id,
        kind,
        name,
        description,
        body,
        format: req.format,
        params: declared,
        created_by: req.created_by.clone(),
    };
    let record = crate::templates::touched(store.template_register(&draft).await)
        .map_err(|e| crate::templates::store::registry_err("template registry write", e))?;

    refuse_if_launched_meanwhile(
        store,
        &record,
        bundle.is_some() || kind == TemplateKind::TestSuite,
    )
    .await?;

    let companions_retested = Box::pin(crate::templates::bundle::retest_waiting_on(
        store,
        &record.id,
        req.created_by.as_deref(),
    ))
    .await;
    let mut out = Registration {
        record,
        tests: None,
        tests_inherited_from,
        launch: None,
        after: None,
        after_stage: None,
        companions_retested,
    };
    if bundle.is_some() {
        match Box::pin(crate::templates::bundle::test_version(
            store,
            &out.record.id,
            out.record.version,
            req.created_by.as_deref(),
        ))
        .await
        {
            Ok(t) => {
                refuse_caseless_after_launch(store, &out.record, &t).await?;
                out.tests = Some(t)
            }
            Err(e) => {
                out.after = Some(e);
                out.after_stage = Some(RegistrationStage::Test);
                return Ok(out);
            }
        }
    }
    // A label in the same step needs a passing version; the version stays
    // registered (and its result recorded) either way.
    let registered = |e: CliError| match e {
        CliError::VersionNotPassing {
            id,
            version,
            status,
            action,
            reason,
            failing,
        } => CliError::VersionNotPassing {
            id,
            version,
            status,
            action,
            reason: format!("registered as v{version}, but not labelled — {reason}"),
            failing,
        },
        other => other,
    };
    for tag in &req.tags {
        if let Err(e) = promote_by(
            store,
            &out.record.id,
            *tag,
            VersionSelector::Pinned(out.record.version),
            req.created_by.as_deref(),
        )
        .await
        {
            out.after = Some(registered(e));
            out.after_stage = Some(RegistrationStage::Channel);
            return Ok(out);
        }
    }
    // `--launch` is the only way a register makes a version live.
    if req.launch {
        match launch(
            store,
            &out.record.id,
            VersionSelector::Pinned(out.record.version),
            req.created_by.as_deref(),
        )
        .await
        {
            Ok(l) => out.launch = Some(l),
            Err(e) => {
                out.after = Some(registered(e));
                out.after_stage = Some(RegistrationStage::Launch);
            }
        }
    }
    Ok(out)
}

/// A launch that landed between the registration's read of the launch log
/// and the insert would leave a launched template with a version that has no
/// tests: delete the version just stored and refuse.
pub(crate) async fn refuse_if_launched_meanwhile(
    store: &TemplateStore,
    record: &TemplateRecord,
    has_tests: bool,
) -> CliResult<()> {
    if has_tests
        || store
            .template_launches(record.id.as_str())
            .await
            .map_err(|e| crate::templates::store::registry_err("template registry read", e))?
            .is_empty()
    {
        return Ok(());
    }
    crate::templates::touched(
        store
            .template_delete(&record.id, Some(record.version))
            .await,
    )
    .map_err(|e| crate::templates::store::registry_err("template registry write", e))?;
    Err(CliError::Config(format!(
        "template '{}' was launched while this version was being registered, and the \
         version carries no `tests:` block — register it again so it inherits the launched \
         template's tests",
        record.id
    )))
}

/// A launched template's new versions must be tested: a `tests:` block that
/// generates no cases tests nothing, so the version just stored is deleted
/// and the registration refused (an absent block inherits instead).
pub(crate) async fn refuse_caseless_after_launch(
    store: &TemplateStore,
    record: &TemplateRecord,
    result: &crate::serve::history::templates::TemplateTestResult,
) -> CliResult<()> {
    let caseless = result.cases.is_empty()
        && result.error.as_deref() == Some(crate::template_tests::gate::NO_CASES);
    if !caseless
        || store
            .template_launches(record.id.as_str())
            .await
            .map_err(|e| registry_err("template registry read", e))?
            .is_empty()
    {
        return Ok(());
    }
    crate::templates::touched(
        store
            .template_delete(&record.id, Some(record.version))
            .await,
    )
    .map_err(|e| registry_err("template registry write", e))?;
    Err(CliError::Config(format!(
        "template '{}' is launched, and this version's `tests:` block generates no cases — \
         every new version of a launched template must be tested: give the block a case, or \
         drop it so the version inherits the launched template's tests",
        record.id
    )))
}

/// The publishability lint, as a registry gate: a literal credential or a
/// private hostname must never be stored in a shared registry. A missing
/// `description` is a catalog-quality nit, not a reason to refuse.
fn registry_lint(name: &str, findings: Vec<String>) -> CliResult<()> {
    let blocking: Vec<String> = findings
        .into_iter()
        .filter(|f| !f.starts_with("missing `description`"))
        .collect();
    if blocking.is_empty() {
        Ok(())
    } else {
        Err(CliError::Config(format!(
            "'{name}' cannot be registered:\n  - {}",
            blocking.join("\n  - ")
        )))
    }
}

/// Structural validation of a complete pipeline template on a
/// placeholder-bound copy. `${env:…}` and secret directives are left untouched —
/// registration must never read the server's secrets, and the body persisted
/// is the one that was submitted.
pub(crate) fn validate_pipeline_body(doc: &Value) -> CliResult<crate::config::PipelineConfig> {
    let mut probe = doc.clone();
    params::bind_document(&mut probe, &SuppliedParams::new(), BindMode::Placeholder)?;
    let cfg = crate::config::PipelineConfig::from_value(probe)?;
    if crate::topology::is_topology(&cfg) {
        crate::topology::validate_topology_spec(&cfg)?;
    } else {
        // Compile each row's transform chain too — `expand` only checks an entry's
        // shape, so without this a template with a misspelled transform field
        // registers cleanly and fails at trigger time instead.
        for node in crate::expand::expand(&crate::partition::offline(&cfg))? {
            // Deserialize each connector's `config` into its typed struct
            // (#609). `expand` leaves it an opaque `Value`, so without this a
            // structurally wrong config — the wrong nesting under a flattened
            // block, an unknown field, a typo'd name — registers cleanly,
            // launches, and only fails on the first triggered run. No
            // credentials are resolved and no connection is opened.
            crate::registry::validate_source_config(
                &node.source.kind,
                &node.id,
                node.source.config.clone(),
            )
            .map_err(|e| CliError::Config(format!("row '{}' source: {e}", node.id)))?;
            // A discovery row has no sink (`NodeRole::Discovery`), so its sink
            // slot holds a placeholder — validating it would reject a good
            // config for a connector the row never writes to.
            if !matches!(node.role, crate::expand::NodeRole::Discovery { .. }) {
                crate::registry::validate_sink_config(
                    &node.sink.kind,
                    &node.id,
                    node.sink.config.clone(),
                )
                .map_err(|e| CliError::Config(format!("row '{}' sink: {e}", node.id)))?;
            }

            if node.transforms.is_empty() {
                continue;
            }
            crate::transforms::compile_transforms(&node.transforms)
                .map_err(|e| CliError::Config(format!("row '{}': {e}", node.id)))?;
        }
    }
    Ok(cfg)
}

/// `latest` is computed from the version list, so promoting or deleting it makes
/// no sense — say so instead of silently no-oping.
fn reject_derived(tag: VersionChannel) -> CliResult<()> {
    if tag.is_derived() {
        let how = match tag {
            VersionChannel::Stable => " — move it with `faucet template launch` instead",
            VersionChannel::Previous => " — it is whatever was launched before the current version",
            _ => " — it is always the highest version number",
        };
        return Err(CliError::Config(format!(
            "`{tag}` is a derived channel and cannot be promoted{how}. Promotable channels: {}",
            VersionChannel::ASSIGNABLE
                .iter()
                .map(|c| c.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    Ok(())
}

/// Resolve a [`VersionSelector`] to the exact version to act on.
///
/// **Every** channel — derived or assigned — is looked up here; nothing falls back
/// to "the newest build". A selector that names an unset channel is an error
/// listing what *is* set, because silently substituting another version is how a
/// caller ends up running code they did not ask for.
pub async fn resolve_version(
    store: &TemplateStore,
    id: &str,
    selector: VersionSelector,
) -> CliResult<u32> {
    if let VersionSelector::Pinned(n) = selector {
        return Ok(n);
    }
    let state = template_state(store, id).await?;
    resolve_in_state(id, selector, &state)
}

/// [`resolve_version`] over a [`TemplateState`] the caller already read, so a
/// tool that also needs the state (deprecation, launches, `is_stable`) reads
/// it once instead of once per question (#1190 MCP-L18).
pub fn resolve_in_state(
    id: &str,
    selector: VersionSelector,
    state: &TemplateState,
) -> CliResult<u32> {
    if let VersionSelector::Pinned(n) = selector {
        return Ok(n);
    }
    let channel = selector
        .channel()
        .expect("non-pinned selector names a channel");
    if state.versions.is_empty() {
        return Err(CliError::UnknownPipelineTemplate {
            id: id.to_string(),
            version: None,
        });
    }
    state
        .derived(channel)
        .ok_or_else(|| unresolved_channel(id, channel, state))
}

/// The error for a selector that names a channel with nothing behind it. Phrased
/// per channel, because the fix differs: `stable` needs a *launch*, `previous`
/// needs a second launch, an environment channel needs a *promote*.
fn unresolved_channel(id: &str, channel: VersionChannel, state: &TemplateState) -> CliError {
    let newest = state
        .newest
        .map(|v| v.to_string())
        .unwrap_or_else(|| "1".into());
    match channel {
        // Phrased for both audiences — the same error surfaces on the CLI, over
        // HTTP, and in the console's versions page.
        VersionChannel::Stable => CliError::Config(format!(
            "template '{id}' has no launched version (status: {}). Launch one first \
             (`faucet template launch {id} --version {newest}`, or \
             `POST /v1/templates/{id}/launch`), or select a specific build with \
             `newest` / a version number",
            state.status
        )),
        VersionChannel::Previous => CliError::Config(format!(
            "template '{id}' has no previous version — {}. `previous` is the version launched \
             before the current one, so it only exists after a second launch",
            match state.stable {
                Some(v) => format!("v{v} is the first and only launched version"),
                None => "nothing has been launched yet".to_string(),
            }
        )),
        // With versions registered, `newest` is unset only when every one of them
        // is deprecated (#697).
        VersionChannel::Newest => CliError::Config(format!(
            "every version of template '{id}' is deprecated, so `newest` has nothing to \
             resolve to. Revive one (`faucet template deprecate {id} --version <n> --undo`) \
             or pin a version number"
        )),
        assigned => CliError::Config(format!(
            "template '{id}' has no `{assigned}` version. Channels currently set: {}. Promote one \
             with `faucet template promote {id} --tag {assigned} --version <n>`",
            if state.tags.is_empty() {
                String::from("(none)")
            } else {
                state
                    .tags
                    .iter()
                    .map(|(t, v)| format!("{t}=v{v}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            }
        )),
    }
}

/// Every registered template's latest version, each carrying its release state.
///
/// One extra read per template — the registry is a small, human-curated set, and
/// assembling the state per row keeps the list and detail views consistent by
/// construction rather than by convention.
pub async fn list_with_state(store: &TemplateStore) -> CliResult<Vec<TemplateSummary>> {
    use futures::StreamExt;
    /// Templates assembled at once: each needs ~8 reads, so a serial walk
    /// costs one round trip per read per template (#1190, SERVE-API-M5).
    const LIST_CONCURRENCY: usize = 8;
    let all = store
        .template_list()
        .await
        .map_err(|e| crate::templates::store::registry_err("template registry read", e))?;
    let assembled = futures::stream::iter(all)
        .map(|mut summary| async move {
            let mut state = match store.template_state(&summary.id).await {
                Ok(state) => state,
                Err(e) if crate::serve::history::sql::stored_number_damaged(&e) => {
                    return Ok(None);
                }
                Err(e) => {
                    return Err(crate::templates::store::registry_err(
                        "template registry read",
                        e,
                    ));
                }
            };
            crate::templates::bundle::annotate(store, &summary.id, &mut state).await?;
            summary.state = Some(state);
            Ok(Some(summary))
        })
        .buffered(LIST_CONCURRENCY)
        .collect::<Vec<CliResult<Option<TemplateSummary>>>>()
        .await;
    let mut out = Vec::with_capacity(assembled.len());
    for item in assembled {
        if let Some(summary) = item? {
            out.push(summary);
        }
    }
    Ok(out)
}

/// The template's full release state (status, `stable` / `previous` / `newest`,
/// channel pointers). Errors only if the registry itself is unreadable.
pub async fn template_state(store: &TemplateStore, id: &str) -> CliResult<TemplateState> {
    let mut state = store
        .template_state(id)
        .await
        .map_err(|e| crate::templates::store::registry_err("template registry read", e))?;
    crate::templates::bundle::annotate(store, id, &mut state).await?;
    Ok(state)
}

/// Confirm a version exists, returning a typed error naming it if not.
async fn require_version(store: &TemplateStore, id: &str, version: u32) -> CliResult<()> {
    if store
        .template_get(id, Some(version))
        .await
        .map_err(|e| crate::templates::store::registry_err("template registry read", e))?
        .is_none()
    {
        return Err(CliError::UnknownPipelineTemplate {
            id: id.to_string(),
            version: Some(version),
        });
    }
    Ok(())
}

/// Point a named environment channel at a version, moving it if already set.
///
/// The target is itself a selector, so `--tag prod --version stable` promotes
/// whatever is currently launched — the "use the version I already blessed" case —
/// and `--version 3` pins an exact build. Derived channels (`stable`, `previous`,
/// `newest`) are not valid *targets*: `stable` moves via [`launch`], and the other
/// two are computed.
pub async fn promote(
    store: &TemplateStore,
    id: &str,
    tag: VersionChannel,
    target: VersionSelector,
) -> CliResult<u32> {
    promote_by(store, id, tag, target, None).await
}

/// [`promote`], naming who asked — recorded on any test run it triggers.
pub async fn promote_by(
    store: &TemplateStore,
    id: &str,
    tag: VersionChannel,
    target: VersionSelector,
    by: Option<&str>,
) -> CliResult<u32> {
    reject_derived(tag)?;
    let version = resolve_version(store, id, target).await?;
    require_version(store, id, version).await?;
    let current = store
        .template_tags(id)
        .await
        .map_err(|e| crate::templates::store::registry_err("template registry read", e))?;
    if current.get(tag.as_str()) == Some(&version) {
        return Ok(version);
    }
    let action = format!("channel `{tag}`");
    let (_, claim) =
        crate::templates::bundle::require_passing(store, id, version, &action, by).await?;
    crate::templates::touched(
        store
            .template_set_tag(id, tag.as_str(), version, Some(&claim))
            .await,
    )
    .map_err(|e| label_write_err(id, version, &action, "template channel write", e))?;
    Ok(version)
}

/// The outcome of a [`launch`]: which version is now live, and what it replaced.
#[derive(Debug, Clone, PartialEq)]
pub struct LaunchOutcome {
    /// The version now launched (`stable`).
    pub version: u32,
    /// The version it replaced — the new `previous`. `None` on a first launch.
    pub replaced: Option<u32>,
    /// True when the requested version was already launched, so nothing changed.
    pub already_launched: bool,
    /// Whether this launch flipped the template out of `draft`.
    pub first_launch: bool,
    /// The launched version's test status (#856); `None` when nothing changed
    /// (the version was already live).
    pub tests: Option<crate::template_tests::VersionStatus>,
}

/// Delete a template (`version: None`) or one version. The one place a
/// deletion is made, so every caller (HTTP, CLI, change requests) marks the
/// registry changed and the list caches rebuild at once (E-C-6).
pub async fn delete(
    store: &TemplateStore,
    id: &str,
    version: Option<u32>,
) -> Result<usize, crate::serve::history::HistoryError> {
    crate::templates::touched(store.template_delete(id, version).await)
}

/// **Launch** a version: make it `stable`, so unpinned callers start using it.
///
/// Only a `passing` version may be launched (#856) — its `tests:` bundle ran
/// and passed under this faucet major. Every launch surface (CLI, HTTP, MCP,
/// template sync, approved change requests, rollback) comes through here.
///
/// This is the one deliberate act that moves consumers. Registering a build never
/// does — that is the whole point of the model, so a nightly can land without
/// dragging anyone along.
///
/// Refuses to launch while the template is deprecated: reviving a retired template
/// by moving its live pointer is almost certainly a mistake, and `--undo` makes the
/// intent explicit.
pub async fn launch(
    store: &TemplateStore,
    id: &str,
    target: VersionSelector,
    launched_by: Option<&str>,
) -> CliResult<LaunchOutcome> {
    launch_expecting(store, id, target, None, launched_by).await
}

/// [`launch`], made only while the live version is `expect_stable` (checked
/// with the launch write; `Some(None)`: nothing launched yet). A mismatch is
/// [`CliError::TemplateLaunchRaced`]. An approved launch change passes the
/// live version its reviewer saw, so it never launches over another one.
pub async fn launch_expecting(
    store: &TemplateStore,
    id: &str,
    target: VersionSelector,
    expect_stable: Option<Option<u32>>,
    launched_by: Option<&str>,
) -> CliResult<LaunchOutcome> {
    let version = resolve_version(store, id, target).await?;
    require_version(store, id, version).await?;
    let before = template_state(store, id).await?;
    if before.status == TemplateStatus::Deprecated {
        return Err(CliError::Config(format!(
            "template '{id}' is deprecated — un-deprecate it first with \
             `faucet template deprecate {id} --undo`, then launch"
        )));
    }
    if before.version_deprecation(version).is_some() {
        return Err(CliError::Config(format!(
            "v{version} of template '{id}' is deprecated, so it cannot be launched. Revive it \
             first (`faucet template deprecate {id} --version {version} --undo`), or launch \
             another version"
        )));
    }
    if before.stable == Some(version) {
        return Ok(LaunchOutcome {
            version,
            replaced: before.stable,
            already_launched: true,
            first_launch: false,
            tests: None,
        });
    }
    let (verdict, claim) =
        crate::templates::bundle::require_passing(store, id, version, "launch", launched_by)
            .await?;
    let seq = crate::templates::touched(
        store
            .template_launch_expecting(id, version, launched_by, Some(&claim), expect_stable)
            .await,
    )
    .map_err(|e| label_write_err(id, version, "launch", "template launch write", e))?;
    Ok(LaunchOutcome {
        version,
        replaced: before.stable,
        already_launched: seq.is_none(),
        first_launch: before.stable.is_none(),
        tests: Some(verdict),
    })
}

/// Roll back to the previously launched version — `launch` of `previous`, named
/// for the thing you actually want to find under pressure.
pub async fn rollback(
    store: &TemplateStore,
    id: &str,
    launched_by: Option<&str>,
) -> CliResult<LaunchOutcome> {
    launch(
        store,
        id,
        VersionSelector::Channel(VersionChannel::Previous),
        launched_by,
    )
    .await
}

/// Retire (`Some`) or revive (`None`) a template.
///
/// Deprecation is **template-wide**, not per version: a build that should not be
/// used simply never gets launched (or gets deleted). A deprecated template keeps
/// serving callers who pin or ride `stable` — retiring must not hard-break
/// them — but every trigger warns and listings mark it. Returns the resulting
/// status.
pub async fn set_deprecated(
    store: &TemplateStore,
    id: &str,
    reason: Option<String>,
    by: Option<&str>,
    deprecated: bool,
) -> CliResult<TemplateStatus> {
    let state = template_state(store, id).await?;
    if state.versions.is_empty() {
        return Err(CliError::UnknownPipelineTemplate {
            id: id.to_string(),
            version: None,
        });
    }
    let record = deprecated.then(|| DeprecationRecord {
        deprecated_at: chrono::Utc::now(),
        deprecated_by: by.map(str::to_string),
        reason,
    });
    crate::templates::touched(store.template_set_deprecation(id, record.as_ref()).await)
        .map_err(|e| crate::templates::store::registry_err("template deprecation write", e))?;
    Ok(TemplateStatus::derive(state.stable.is_some(), deprecated))
}

/// Retire (`true`) or revive (`false`) one version (#697). A retired version
/// keeps running when pinned, or when `stable` or a channel points at it, but
/// `newest` skips it, `launch` refuses it, and every trigger warns.
pub async fn set_version_deprecated(
    store: &TemplateStore,
    id: &str,
    version: u32,
    reason: Option<String>,
    by: Option<&str>,
    deprecated: bool,
) -> CliResult<()> {
    require_version(store, id, version).await?;
    let record = deprecated.then(|| DeprecationRecord {
        deprecated_at: chrono::Utc::now(),
        deprecated_by: by.map(str::to_string),
        reason,
    });
    crate::templates::touched(
        store
            .template_set_version_deprecation(id, version, record.as_ref())
            .await,
    )
    .map_err(|e| crate::templates::store::registry_err("template version deprecation write", e))
}

/// The warning a run of `version` carries, if the template or that version is
/// deprecated. Template-level first: it is the broader statement.
pub fn deprecation_warning(state: &TemplateState, version: u32) -> Option<String> {
    if state.status == TemplateStatus::Deprecated {
        return Some(
            state
                .deprecation
                .as_ref()
                .and_then(|d| d.reason.clone())
                .unwrap_or_else(|| "this template is deprecated".to_string()),
        );
    }
    state
        .version_deprecation(version)
        .map(|d| match &d.record.reason {
            Some(r) => format!("v{version} is deprecated: {r}"),
            None => format!("v{version} is deprecated"),
        })
}

/// Where the materialized config is going — which decides whether load-time
/// directives may be resolved here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Materialize {
    /// The body is executed by *this* process and never stored. Load-time
    /// directives (`${env:}` / `${file:}` / `${secret:}`) are resolved here, so a
    /// caller-supplied `env` overlay takes effect.
    Local,
    /// The body will be **persisted** for another instance to execute (a
    /// clustered submit). Load-time directives are left as tokens for the
    /// executing instance to resolve, so a resolved credential is never written
    /// to the shared run-history database (#456 C5).
    Persisted,
}

/// Fetch a template version and bind the supplied params into a runnable config
/// document.
///
/// Ordering mirrors the file-load path: `${env:}` / `${file:}` / `${secret:}`
/// resolve **first** (with `env_overrides` taking precedence over the process
/// environment), then `${param.*}` binds. A supplied param value is therefore
/// never itself scanned for directives, so a caller cannot use a param to read
/// the server's environment or secret store.
///
/// Under [`Materialize::Persisted`] the first step is **skipped**: the directives
/// stay as tokens and are resolved later by `load_submission` on whichever
/// instance runs the job. Resolving them here would serialise the *values* into
/// the body that gets stored in the shared database — which is how a
/// `${env:DB_PASSWORD}` in a template body ended up in plaintext there. The
/// trade-off is that a typed (`int`/`float`/`bool`) param whose `default` is
/// itself a directive cannot be coerced in this mode; it fails loudly at trigger
/// time naming the param, rather than silently.
pub async fn materialize(
    store: &TemplateStore,
    id: &str,
    version: u32,
    supplied: &SuppliedParams,
    env_overrides: &BTreeMap<String, String>,
    mode: Materialize,
) -> CliResult<MaterializedConfig> {
    // Takes a concrete version, never an `Option`: "no version given" is resolved
    // by `resolve_version` against the registry, so there is no code path where a
    // `None` here could quietly mean "the newest build".
    let record = store
        .template_get(id, Some(version))
        .await
        .map_err(|e| crate::templates::store::registry_err("template registry read", e))?
        .ok_or_else(|| CliError::UnknownPipelineTemplate {
            id: id.to_string(),
            version: Some(version),
        })?;

    match record.kind {
        TemplateKind::Pipeline => {}
        TemplateKind::SourceTemplate => {
            return Err(CliError::Config(format!(
                "'{id}' is a source-template — it runs composed with a sink template: pass `--sink <id>` \
                 (HTTP: `sink`), or `faucet template list` to see the registered sink templates"
            )));
        }
        TemplateKind::SinkTemplate => {
            return Err(CliError::Config(format!(
                "'{id}' is a sink-template and is not runnable on its own — run a source template with \
                 `--sink {id}`"
            )));
        }
        TemplateKind::Deployment => return Err(not_runnable_deployment(id)),
        TemplateKind::TestSuite => return Err(not_runnable_suite(id)),
    }
    let mut doc = parse_body(&record.body, record.format)?;
    let name = default_name(&mut doc, &record.id);
    let (body, bound) =
        bind_document_for_run(doc, supplied, env_overrides, mode, &Default::default())?;
    Ok(MaterializedConfig {
        template_id: record.id.clone(),
        version: record.version,
        name: Some(name),
        body,
        params_redacted: bound.redacted(),
        used_secret_params: bound.has_supplied_secrets(),
        secret_texts: bound.secret_texts(),
        sink_id: None,
        sink_version: None,
        streams: Vec::new(),
        overlay_id: None,
        overlay_version: None,
        overlay_contributes: Vec::new(),
        warnings: Vec::new(),
        selection: None,
        depends_on: None,
        untested: None,
        caller_fields: bound.fields,
    })
}

/// The sink half of a trigger: which registered sink template to compose in.
#[derive(Debug, Clone, Default)]
pub struct SinkChoice {
    pub id: Option<String>,
    /// Defaults to `stable`, like the source side.
    pub version: VersionSelector,
    /// The deployment overlay to apply over the pairing (#679).
    pub overlay: Option<OverlayChoice>,
    /// Run a version whose tests are not `passing` (#856). Once a template has
    /// been launched, a run that resolves to such a version is refused
    /// without it; a draft template needs none.
    pub allow_untested: bool,
}

/// Where a trigger's deployment overlay comes from.
#[derive(Debug, Clone, PartialEq)]
pub enum OverlayChoice {
    /// A registered `kind: deployment` template.
    Registered {
        id: String,
        version: VersionSelector,
    },
    /// A document supplied with the trigger. `kind:` and `name:` may be
    /// omitted — they default to `deployment` / `inline`.
    Inline(Value),
}

/// A companion that is not in the registry, named by the kind it must be
/// rather than as a "pipeline template" (#951).
pub(crate) fn missing_as(e: CliError, kind: TemplateKind) -> CliError {
    match e {
        CliError::UnknownPipelineTemplate { id, version } => CliError::Config(format!(
            "no {kind} '{id}'{} in the registry — list them with `faucet template list --kind \
             {kind}`",
            version
                .map(|v| format!(" at version {v}"))
                .unwrap_or_default()
        )),
        other => other,
    }
}

fn not_runnable_suite(id: &str) -> CliError {
    CliError::Config(format!(
        "'{id}' is a test-suite and is not runnable — it runs as part of the test bundle of every \
         template whose `tests.requires_suites` names it"
    ))
}

fn not_runnable_deployment(id: &str) -> CliError {
    CliError::Config(format!(
        "'{id}' is a deployment overlay and is not runnable on its own — apply it to a source \
         template's run: `faucet template run <source> --sink <sink> --overlay {id}` (HTTP: `overlay`)"
    ))
}

/// Resolve a trigger's overlay to a validated document and its provenance.
pub(crate) async fn resolve_overlay(
    store: &TemplateStore,
    choice: &OverlayChoice,
) -> CliResult<(crate::hub::DeploymentTemplate, String, Option<u32>)> {
    match choice {
        OverlayChoice::Registered { id, version } => {
            let v = resolve_version(store, id, *version)
                .await
                .map_err(|e| missing_as(e, TemplateKind::Deployment))?;
            let rec = fetch_version(store, id, v).await?;
            if rec.kind != TemplateKind::Deployment {
                return Err(CliError::Config(format!(
                    "'{id}' is a {} — `overlay` must name a deployment",
                    rec.kind
                )));
            }
            let t = crate::hub::DeploymentTemplate::from_value(parse_body(&rec.body, rec.format)?)?;
            Ok((t, rec.id, Some(rec.version)))
        }
        OverlayChoice::Inline(v) => {
            let mut v = v.clone();
            if let Some(obj) = v.as_object_mut() {
                obj.entry("kind")
                    .or_insert_with(|| Value::String("deployment".into()));
                obj.entry("name")
                    .or_insert_with(|| Value::String("inline".into()));
            } else {
                return Err(CliError::Config(
                    "`overlay` must be a registered deployment id or a mapping".into(),
                ));
            }
            let t = crate::hub::DeploymentTemplate::from_value(v)?;
            Ok((t, "inline".into(), None))
        }
    }
}

/// Everything a trigger surface needs to run template `id` at `version`:
/// dispatches on the record's kind — a `pipeline` materializes alone (and
/// refuses a sink), a `source-template` requires and composes a sink (whose
/// version is resolved here too), a `sink-template` is never runnable on its
/// own. One implementation shared by the CLI, HTTP, MCP, and suites so they
/// can never disagree about the rules.
pub async fn materialize_for_run(
    store: &TemplateStore,
    id: &str,
    version: u32,
    sink: &SinkChoice,
    supplied: &SuppliedParams,
    env_overrides: &BTreeMap<String, String>,
    mode: Materialize,
) -> CliResult<MaterializedConfig> {
    materialize_for_run_selected(
        store,
        id,
        version,
        sink,
        supplied,
        env_overrides,
        mode,
        None,
        None,
    )
    .await
}

/// [`materialize_for_run`] for a subset of the template's rows (#741). A
/// `pipeline` carries the selection through to the run; a `source-template`
/// composes only the streams the selection resolves to, so a stream the sink
/// cannot run does not block the ones selected. `depends_on` (#960) adds
/// completion dependencies between the rows / streams, folded into the body.
#[allow(clippy::too_many_arguments)]
pub async fn materialize_for_run_selected(
    store: &TemplateStore,
    id: &str,
    version: u32,
    sink: &SinkChoice,
    supplied: &SuppliedParams,
    env_overrides: &BTreeMap<String, String>,
    mode: Materialize,
    selection: Option<&crate::select::SelectionRequest>,
    depends_on: Option<&crate::run_deps::RunDependencies>,
) -> CliResult<MaterializedConfig> {
    let mut untested = run_gate(store, id, version, sink.allow_untested).await?;
    // Each composed part is checked through its own label.
    if let Some(sink_id) = &sink.id
        && let Ok(v) = resolve_version(store, sink_id, sink.version).await
    {
        untested = untested.or(run_gate(store, sink_id, v, sink.allow_untested).await?);
    }
    if let Some(OverlayChoice::Registered {
        id: oid,
        version: sel,
    }) = &sink.overlay
        && let Ok(v) = resolve_version(store, oid, *sel).await
    {
        untested = untested.or(run_gate(store, oid, v, sink.allow_untested).await?);
    }
    let mut m = materialize_kind(
        store,
        id,
        version,
        sink,
        supplied,
        env_overrides,
        mode,
        selection,
        depends_on.filter(|d| !d.is_empty()),
    )
    .await?;
    m.untested = untested;
    Ok(m)
}

/// Whether a run of `id`@`version` may go ahead (#856).
///
/// A label authorizes the runs through it: a version that holds `stable`, a
/// channel or `newest` always runs, even when a faucet upgrade has made its
/// evidence stale — the label was justified when it moved. A draft template
/// (never launched) runs any version. Otherwise, after a launch, a version
/// whose tests are not `passing` runs only with `allow_untested`, and then
/// its status is returned so the caller can label and audit the run.
pub async fn run_gate(
    store: &TemplateStore,
    id: &str,
    version: u32,
    allow_untested: bool,
) -> CliResult<Option<crate::template_tests::TestStatus>> {
    let state = template_state(store, id).await?;
    if state.stable.is_none() {
        return Ok(None);
    }
    let labelled = state.stable == Some(version)
        || state.newest == Some(version)
        || state.tags.values().any(|v| *v == version);
    if labelled {
        return Ok(None);
    }
    let st = crate::templates::bundle::version_status(store, id, version).await?;
    if st.status.can_hold_label() {
        return Ok(None);
    }
    if allow_untested {
        return Ok(Some(st.status));
    }
    let mut refusal = st.refusal(id, version, "a run");
    if let CliError::VersionNotPassing { reason, .. } = &mut refusal {
        reason.push_str(
            " — run a version that holds a label, or run this one anyway with \
             `allow_untested` (`--allow-untested`), which labels and audits the run",
        );
    }
    Err(refusal)
}

#[allow(clippy::too_many_arguments)]
async fn materialize_kind(
    store: &TemplateStore,
    id: &str,
    version: u32,
    sink: &SinkChoice,
    supplied: &SuppliedParams,
    env_overrides: &BTreeMap<String, String>,
    mode: Materialize,
    selection: Option<&crate::select::SelectionRequest>,
    depends_on: Option<&crate::run_deps::RunDependencies>,
) -> CliResult<MaterializedConfig> {
    let record = fetch_version(store, id, version).await?;
    match record.kind {
        TemplateKind::Pipeline => {
            if let Some(sink_id) = &sink.id {
                return Err(CliError::Config(format!(
                    "'{id}' is a complete pipeline template — it takes no sink (got `--sink {sink_id}`)"
                )));
            }
            if sink.overlay.is_some() {
                return Err(CliError::Config(format!(
                    "'{id}' is a complete pipeline template — its operational blocks live in the \
                     config itself; an overlay applies to a composed source × sink run"
                )));
            }
            let mut m = materialize(store, id, version, supplied, env_overrides, mode).await?;
            m.selection = selection.cloned();
            if let Some(deps) = depends_on {
                if let Some(body) = deps.apply_to_text(&m.body, true)? {
                    m.body = body;
                }
                m.depends_on = Some(deps.clone());
            }
            Ok(m)
        }
        TemplateKind::SourceTemplate => {
            let sink_id = sink.id.as_deref().ok_or_else(|| {
                CliError::Config(format!(
                    "'{id}' is a source-template — it runs composed with a sink template: pass \
                     `--sink <id>` (HTTP: `sink`); `faucet template list --kind sink-template` shows them"
                ))
            })?;
            let sink_version = resolve_version(store, sink_id, sink.version)
                .await
                .map_err(|e| missing_as(e, TemplateKind::SinkTemplate))?;
            materialize_pair_selected(
                store,
                (id, version),
                (sink_id, sink_version),
                sink.overlay.as_ref(),
                supplied,
                env_overrides,
                mode,
                selection,
                depends_on,
            )
            .await
        }
        TemplateKind::SinkTemplate => Err(CliError::Config(format!(
            "'{id}' is a sink-template and is not runnable on its own — run a source template with \
             `--sink {id}`"
        ))),
        TemplateKind::Deployment => Err(not_runnable_deployment(id)),
        TemplateKind::TestSuite => Err(not_runnable_suite(id)),
    }
}

/// Compose a registered `source-template` with a registered `sink-template`
/// and bind params — the trigger path of the hub model. Both sides are pinned
/// to concrete versions by the caller (`resolve_version` each), so a run
/// records exactly which builds it composed.
pub async fn materialize_pair(
    store: &TemplateStore,
    source: (&str, u32),
    sink: (&str, u32),
    supplied: &SuppliedParams,
    env_overrides: &BTreeMap<String, String>,
    mode: Materialize,
) -> CliResult<MaterializedConfig> {
    materialize_pair_overlaid(store, source, sink, None, supplied, env_overrides, mode).await
}

/// [`materialize_pair`] with a deployment overlay (#679) applied over the
/// composition before params bind, so the overlay's own `${param.*}` bind too.
#[allow(clippy::too_many_arguments)]
pub async fn materialize_pair_overlaid(
    store: &TemplateStore,
    (source_id, source_version): (&str, u32),
    (sink_id, sink_version): (&str, u32),
    overlay: Option<&OverlayChoice>,
    supplied: &SuppliedParams,
    env_overrides: &BTreeMap<String, String>,
    mode: Materialize,
) -> CliResult<MaterializedConfig> {
    materialize_pair_selected(
        store,
        (source_id, source_version),
        (sink_id, sink_version),
        overlay,
        supplied,
        env_overrides,
        mode,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn materialize_pair_selected(
    store: &TemplateStore,
    (source_id, source_version): (&str, u32),
    (sink_id, sink_version): (&str, u32),
    overlay: Option<&OverlayChoice>,
    supplied: &SuppliedParams,
    env_overrides: &BTreeMap<String, String>,
    mode: Materialize,
    selection: Option<&crate::select::SelectionRequest>,
    depends_on: Option<&crate::run_deps::RunDependencies>,
) -> CliResult<MaterializedConfig> {
    let src_rec = fetch_version(store, source_id, source_version).await?;
    let sink_rec = fetch_version(store, sink_id, sink_version).await?;
    if src_rec.kind != TemplateKind::SourceTemplate {
        return Err(CliError::Config(format!(
            "'{source_id}' is a {} — the source side of a pairing must be a source-template",
            src_rec.kind
        )));
    }
    if sink_rec.kind != TemplateKind::SinkTemplate {
        return Err(CliError::Config(format!(
            "'{sink_id}' is a {} — `sink` must name a sink-template",
            sink_rec.kind
        )));
    }
    let source_doc = parse_body(&src_rec.body, src_rec.format)?;
    crate::requires::check_document(&source_doc, "source template")?;
    let sink_doc = parse_body(&sink_rec.body, sink_rec.format)?;
    crate::requires::check_document(&sink_doc, "sink template")?;
    let source: crate::hub::SourceTemplate = serde_json::from_value(source_doc).map_err(|e| {
        CliError::Internal(format!(
            "stored source-template '{source_id}' v{source_version}: {e}"
        ))
    })?;
    let sink: crate::hub::SinkTemplate = serde_json::from_value(sink_doc).map_err(|e| {
        CliError::Internal(format!(
            "stored sink-template '{sink_id}' v{sink_version}: {e}"
        ))
    })?;
    // Expand `for_each` streams (#952) before selection, compose and overlay.
    let env_overlay: crate::interpolate::EnvOverlay = env_overrides
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let expanded = crate::hub::for_each::expand_traced(
        &source,
        supplied,
        BindMode::Strict,
        (mode == Materialize::Local).then_some(&env_overlay),
    )?;
    let mut source = expanded.template.clone();
    // The request's edges (#960) join the streams' own before the selection
    // resolves, so `include_parents` follows them like declared edges.
    if let Some(deps) = depends_on {
        deps.apply_to_streams(&mut source)?;
    }
    let all_streams: Vec<String> = source.streams.iter().map(|s| s.name.clone()).collect();
    let (source, effective) = match selection {
        Some(sel) => {
            let (narrowed, effective) = crate::hub::rows::narrow_source_template(&source, sel)?;
            (narrowed, Some(effective))
        }
        None => (source, None),
    };
    // The edges of the streams composed (a narrowed-out stream does not run).
    let depends_on = depends_on.map(|deps| {
        let kept: std::collections::BTreeSet<&str> =
            source.streams.iter().map(|s| s.name.as_str()).collect();
        crate::run_deps::RunDependencies(
            deps.0
                .iter()
                .filter(|(row, _)| kept.contains(row.as_str()))
                .map(|(row, d)| (row.clone(), d.clone()))
                .collect(),
        )
    });
    let mut composition = crate::hub::compose(&source, &sink)?;
    let (mut overlay_id, mut overlay_version) = (None, None);
    let mut inline_overlay = false;
    if let Some(choice) = overlay {
        let (t, oid, over) = resolve_overlay(store, choice).await?;
        composition = composition.apply_overlay_within(&t, &all_streams)?;
        overlay_id = Some(oid);
        overlay_version = over;
        inline_overlay = matches!(choice, OverlayChoice::Inline(_));
    }
    let overlay_contributes = std::mem::take(&mut composition.overlay_contributes);
    let warnings = std::mem::take(&mut composition.warnings);
    let caller_dlqs = if inline_overlay {
        inline_overlay_dlqs(&composition.document, &overlay_contributes)
    } else {
        Vec::new()
    };
    let items = expanded.composed_fields(&composition.document);
    let (body, mut bound) =
        bind_document_for_run(composition.document, supplied, env_overrides, mode, &items)?;
    for pointer in caller_dlqs {
        bound.fields.insert(pointer, "overlay");
    }
    // The destinations are known only now that the params are bound: two
    // streams a template composed apart can bind to one table (#1168 R240).
    if let Ok(bound_doc) = serde_json::from_str::<Value>(&body)
        && let Some(why) = crate::destination::bound_template_collision(&bound_doc)
    {
        return Err(CliError::Config(format!(
            "template '{}' v{} with sink '{}': {why}",
            src_rec.id, src_rec.version, sink_rec.id
        )));
    }
    Ok(MaterializedConfig {
        template_id: src_rec.id.clone(),
        version: src_rec.version,
        name: Some(composition.name),
        body,
        params_redacted: bound.redacted(),
        used_secret_params: bound.has_supplied_secrets(),
        secret_texts: bound.secret_texts(),
        sink_id: Some(sink_rec.id.clone()),
        sink_version: Some(sink_rec.version),
        streams: composition.streams,
        overlay_id,
        overlay_version,
        overlay_contributes,
        warnings,
        selection: effective,
        depends_on: depends_on.filter(|d| !d.is_empty()),
        untested: None,
        caller_fields: bound.fields,
    })
}

/// The JSON pointers of the DLQ blocks a caller's inline deployment overlay
/// contributed (`pipeline.dlq`, `matrix.<stream>.dlq`): the caller chose those
/// destinations, so their `attributes` are not trusted for policy.
fn inline_overlay_dlqs(doc: &Value, contributes: &[String]) -> Vec<String> {
    use crate::params::caller::child;
    let rows = doc.get("matrix").and_then(Value::as_array);
    contributes
        .iter()
        .filter_map(|c| {
            if c == "pipeline.dlq" {
                return Some("/pipeline/dlq".to_owned());
            }
            let stream = c.strip_prefix("matrix.")?.strip_suffix(".dlq")?;
            let i = rows?
                .iter()
                .position(|r| r.get("id").and_then(Value::as_str) == Some(stream))?;
            Some(child(&child("/matrix", &i.to_string()), "dlq"))
        })
        .collect()
}

async fn fetch_version(store: &TemplateStore, id: &str, version: u32) -> CliResult<TemplateRecord> {
    store
        .template_get(id, Some(version))
        .await
        .map_err(|e| crate::templates::store::registry_err("template registry read", e))?
        .ok_or_else(|| CliError::UnknownPipelineTemplate {
            id: id.to_string(),
            version: Some(version),
        })
}

/// The shared tail of materialization: (Local only) resolve load-time
/// directives with the env overlay, bind `${param.*}` strictly, drop the
/// `params:` block, and re-serialize as JSON.
/// A pipeline template without `name:` runs as its template id: the name is
/// the state-key namespace, and the run paths' own fallbacks (`pipeline` for
/// the CLI, `serve` for a server) would make every unnamed template share
/// bookmarks, and one template key differently on each path.
fn default_name(doc: &mut Value, id: &str) -> String {
    if let Some(name) = doc.get("name").and_then(Value::as_str) {
        return name.to_string();
    }
    if let Some(map) = doc.as_object_mut() {
        map.insert("name".into(), Value::String(id.to_string()));
    }
    id.to_string()
}

/// `carried` is caller text already in `doc` (a `for_each` item); the bound
/// params' `fields` hold it where it lands, with every `env` override's.
fn bind_document_for_run(
    mut doc: Value,
    supplied: &SuppliedParams,
    env_overrides: &BTreeMap<String, String>,
    mode: Materialize,
    carried: &params::CallerFields,
) -> CliResult<(String, params::BoundParams)> {
    if let Some(map) = doc.as_object_mut() {
        map.remove("tests");
    }
    check_env_overrides(&doc, env_overrides)?;
    let carried = if mode == Materialize::Local {
        let overlay: crate::interpolate::EnvOverlay = env_overrides
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        crate::interpolate::interpolate_value_traced(&mut doc, &overlay, carried)?
    } else {
        carried.clone()
    };
    // Binding removes every trace of a param in the sink config. Record that one
    // reached it, so the destination is not mistaken for a constant later (a
    // legacy exactly-once watermark of another destination must not be adopted).
    let params_reach_sink = crate::expand::document_params_reach_sink(&doc);
    let bound = params::bind_document_traced(&mut doc, supplied, BindMode::Strict, &carried)?;
    if params_reach_sink && let Some(map) = doc.as_object_mut() {
        let vars = map
            .entry("vars")
            .or_insert_with(|| Value::Object(Default::default()));
        if !vars.is_object() {
            *vars = Value::Object(Default::default());
        }
        if let Some(vars) = vars.as_object_mut() {
            vars.insert(
                crate::expand::PARAM_DESTINATION_MARK.to_string(),
                Value::Bool(true),
            );
        }
    }
    // Drop the declaration block: materialization is the moment params cease to
    // exist. Leaving it would make any later load re-run the bind pass with no
    // supplied values and reject the config for a "missing" required param —
    // and the param surface is already recorded on the template and echoed to
    // the caller, so nothing is lost.
    if let Some(map) = doc.as_object_mut() {
        map.remove(params::PARAMS_KEY);
    }
    let body = serde_json::to_string(&doc)
        .map_err(|e| CliError::Internal(format!("re-serializing template body: {e}")))?;
    Ok((body, bound))
}

/// An `env` override only replaces a variable the template itself reads
/// (`${env:NAME}` / `${secret:NAME}`), and its value is a literal: a `${`
/// in it would become a live directive when the body is interpolated again.
fn check_env_overrides(doc: &Value, overrides: &BTreeMap<String, String>) -> CliResult<()> {
    if overrides.is_empty() {
        return Ok(());
    }
    fn collect(v: &Value, out: &mut std::collections::BTreeSet<String>) {
        match v {
            Value::String(s) => {
                for (_, d) in crate::interpolate::iter_directives(s) {
                    if let crate::interpolate::Directive::LoadTime {
                        prefix: "env" | "secret",
                        body,
                    } = d
                    {
                        let name: String = body
                            .chars()
                            .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                            .collect();
                        out.insert(name);
                    }
                }
            }
            Value::Array(a) => a.iter().for_each(|x| collect(x, out)),
            Value::Object(o) => o.values().for_each(|x| collect(x, out)),
            _ => {}
        }
    }
    let mut read = std::collections::BTreeSet::new();
    collect(doc, &mut read);
    for (k, v) in overrides {
        if v.contains("${") {
            return Err(CliError::Config(format!(
                "env override `{k}` contains `${{`; override values are literal text"
            )));
        }
        if !read.contains(k) {
            return Err(CliError::Config(format!(
                "env override `{k}` names a variable this template does not read \
                 (it reads: {})",
                if read.is_empty() {
                    "none".to_string()
                } else {
                    read.iter().cloned().collect::<Vec<_>>().join(", ")
                }
            )));
        }
    }
    Ok(())
}

/// Connect a template store from a URL: `memory`, `sqlite:<path>`, or a
/// `postgres://…` URL. Same grammar (and same build-feature requirements) as
/// `catalog.url` and `faucet serve --history`, so one store can hold run
/// history, the dataset catalog, and the template registry together.
pub async fn resolve_store_url(url: &str) -> CliResult<TemplateStore> {
    let backend = match url {
        "memory" => HistoryBackendSpec::Memory,
        u if u.starts_with("postgres://") || u.starts_with("postgresql://") => {
            HistoryBackendSpec::Postgres(u.to_string())
        }
        u if u.starts_with("sqlite:") => HistoryBackendSpec::Sqlite(u.to_string()),
        other => {
            return Err(CliError::Config(format!(
                "template store '{}' is not recognised — expected 'memory', \
                 'sqlite:<path>', or a 'postgres://…' URL",
                faucet_core::util::redact_uri_credentials(other)
            )));
        }
    };
    history::connect(
        &backend,
        // Idempotency claims and run leases are run-history concerns; a
        // template-only connection never uses them.
        Duration::from_secs(3600),
        Duration::from_secs(30),
        &uuid::Uuid::now_v7().to_string(),
    )
    .await
}

#[cfg(test)]
#[allow(unsafe_code)] // tests set process environment variables
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_unrecognised_store_url_is_reported_without_its_password() {
        let err = resolve_store_url("mysql://app:hunter2-secret@db.example/x")
            .await
            .err()
            .expect("refused")
            .to_string();
        assert!(err.contains("not recognised"), "{err}");
        assert!(!err.contains("hunter2-secret"), "{err}");
    }

    #[test]
    fn a_local_registration_names_the_user_when_known() {
        assert_eq!(local_actor_from(Some("pat".into())), "local:pat");
        assert_eq!(local_actor_from(Some("  ".into())), "local");
        assert_eq!(local_actor_from(None), "local");
        assert!(local_actor().starts_with("local"));
    }

    #[test]
    fn a_degraded_registry_is_history_unavailable() {
        assert!(matches!(
            registry_err("read", history::HistoryError::Degraded("down".into())),
            CliError::HistoryUnavailable(m) if m == "down"
        ));
        assert!(matches!(
            registry_err("read", history::HistoryError::Backend("x".into())),
            CliError::Internal(m) if m.starts_with("read:")
        ));
    }
    use crate::serve::history::memory::MemoryHistory;
    use serde_json::json;

    fn store() -> TemplateStore {
        Arc::new(MemoryHistory::new(Duration::from_secs(60))) as TemplateStore
    }

    const PARAMETERIZED: &str = "\
version: 1
name: tenant-sync
params:
  tenant_id: { required: true, description: Tenant to sync }
  since: { default: \"1970-01-01\" }
  page: { type: int, default: 100 }
pipeline:
  source:
    type: rest
    config:
      base_url: \"https://api.example.com\"
      path: \"/${param.tenant_id}/events?since=${param.since}\"
  sink:
    type: jsonl
    config:
      path: ./out.jsonl
";

    fn req(body: &str) -> RegisterRequest {
        RegisterRequest {
            id: None,
            body: crate::templates::bundle::smoke(body),
            format: ConfigFormat::Yaml,
            description: Some("test".into()),
            tags: Vec::new(),
            launch: false,
            created_by: Some("tester".into()),
        }
    }

    /// Register + launch in one step, for tests that only care about the result.
    fn req_launched(body: &str) -> RegisterRequest {
        RegisterRequest {
            launch: true,
            ..req(body)
        }
    }

    #[tokio::test]
    async fn registers_and_versions() {
        let s = store();
        let first = register(&s, req(PARAMETERIZED)).await.unwrap();
        assert_eq!(first.id, "tenant-sync");
        assert_eq!(first.version, 1);
        assert_eq!(first.created_by.as_deref(), Some("tester"));
        assert!(first.params["tenant_id"].required);
        assert_eq!(first.params["page"].default, Some(json!(100)));
        assert_eq!(
            first.body,
            crate::templates::bundle::smoke(PARAMETERIZED),
            "body stored verbatim"
        );

        let second = register(&s, req(PARAMETERIZED)).await.unwrap();
        assert_eq!(second.version, 2);
        assert_eq!(
            s.template_versions("tenant-sync").await.unwrap(),
            vec![2, 1]
        );
        let listed = list_with_state(&s).await.unwrap();
        assert_eq!(listed.len(), 1, "list folds to one row per id");
        // A register is inert: two versions exist, nothing is live.
        let st = listed[0].state.as_ref().unwrap();
        assert_eq!(st.status, TemplateStatus::Draft);
        assert_eq!(st.newest, Some(2));
        assert_eq!(st.stable, None);
    }

    #[tokio::test]
    async fn register_compiles_transforms_not_just_their_shape() {
        let s = store();
        // `set` takes `values:`; `fields:` is a plausible typo that used to
        // register cleanly and then fail at trigger time.
        let mut bad = req(r#"
version: 1
name: tenant-sync
pipeline:
  source: { type: rest, config: { base_url: "https://x", path: /e } }
  transforms:
    - type: set
      config: { fields: { a: 1 } }
  sink: { type: jsonl, config: { path: ./o.jsonl } }
"#);
        bad.description = None;
        let err = register(&s, bad).await.unwrap_err().to_string();
        assert!(err.contains("values"), "names the missing field: {err}");
        assert!(
            s.template_versions("tenant-sync").await.unwrap().is_empty(),
            "nothing is persisted when validation fails"
        );
    }

    /// A structurally wrong **sink** config is refused at register time (#609),
    /// naming the row and the side it came from.
    ///
    /// This is the half that a source-only check would miss: a template could
    /// be registered and launched with a destination that cannot deserialize,
    /// and the failure would land on the first triggered run.
    #[tokio::test]
    async fn register_rejects_a_structurally_invalid_sink_config() {
        let s = store();
        // `path` is a string; a map cannot deserialize into it.
        let mut bad = req(r#"
version: 1
name: tenant-sync
pipeline:
  source: { type: rest, config: { base_url: "https://x", path: /e } }
  sink: { type: jsonl, config: { path: { nested: wrong } } }
"#);
        bad.description = None;
        let err = register(&s, bad).await.unwrap_err().to_string();
        assert!(err.contains("sink"), "must say which side is wrong: {err}");
        assert!(err.contains("jsonl"), "must name the connector: {err}");
        assert!(
            s.template_versions("tenant-sync").await.unwrap().is_empty(),
            "nothing is persisted when validation fails"
        );
    }

    /// The source counterpart, for symmetry — and to pin that the message says
    /// `source`, so an operator does not go looking at the wrong end.
    #[tokio::test]
    async fn register_rejects_a_structurally_invalid_source_config() {
        let s = store();
        let mut bad = req(r#"
version: 1
name: tenant-sync
pipeline:
  source: { type: rest, config: { base_url: { nested: wrong } } }
  sink: { type: jsonl, config: { path: ./o.jsonl } }
"#);
        bad.description = None;
        let err = register(&s, bad).await.unwrap_err().to_string();
        assert!(
            err.contains("source"),
            "must say which side is wrong: {err}"
        );
        assert!(err.contains("rest"), "must name the connector: {err}");
    }

    #[tokio::test]
    async fn a_description_carries_forward_across_registers() {
        let s = store();
        let first = register(&s, req(PARAMETERIZED)).await.unwrap();
        assert_eq!(first.description.as_deref(), Some("test"));

        // A deploy that re-registers without `--description` must not blank it.
        let mut bare = req(PARAMETERIZED);
        bare.description = None;
        let second = register(&s, bare).await.unwrap();
        assert_eq!(second.description.as_deref(), Some("test"));

        // An explicit description still wins.
        let mut changed = req(PARAMETERIZED);
        changed.description = Some("now something else".into());
        let third = register(&s, changed).await.unwrap();
        assert_eq!(third.description.as_deref(), Some("now something else"));

        // …and the new one is what the next bare register inherits.
        let mut bare2 = req(PARAMETERIZED);
        bare2.description = None;
        let fourth = register(&s, bare2).await.unwrap();
        assert_eq!(fourth.description.as_deref(), Some("now something else"));
    }

    #[tokio::test]
    async fn a_register_never_moves_existing_callers() {
        let s = store();
        register(&s, req_launched(PARAMETERIZED)).await.unwrap(); // v1, launched
        assert_eq!(
            resolve_version(&s, "tenant-sync", VersionSelector::stable())
                .await
                .unwrap(),
            1
        );

        // A nightly lands as v2 — `stable` must not budge. This is the property
        // the whole model exists for.
        register(&s, req(PARAMETERIZED)).await.unwrap();
        assert_eq!(
            resolve_version(&s, "tenant-sync", VersionSelector::stable())
                .await
                .unwrap(),
            1,
            "registering a build must not move the launched version"
        );
        assert_eq!(
            resolve_version(&s, "tenant-sync", VersionSelector::newest())
                .await
                .unwrap(),
            2,
            "`newest` is how you reach the un-launched build"
        );

        // Launching is the deliberate act that moves them.
        let out = launch(&s, "tenant-sync", VersionSelector::newest(), Some("alice"))
            .await
            .unwrap();
        assert_eq!((out.version, out.replaced), (2, Some(1)));
        assert!(!out.first_launch);
        assert_eq!(
            resolve_version(&s, "tenant-sync", VersionSelector::stable())
                .await
                .unwrap(),
            2
        );
        // `previous` is now the version launched before it.
        assert_eq!(
            resolve_version(
                &s,
                "tenant-sync",
                VersionSelector::Channel(VersionChannel::Previous)
            )
            .await
            .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn draft_template_has_no_stable_and_says_how_to_fix_it() {
        let s = store();
        register(&s, req(PARAMETERIZED)).await.unwrap();
        let state = template_state(&s, "tenant-sync").await.unwrap();
        assert_eq!(state.status, TemplateStatus::Draft);

        // Unpinned resolution fails with the exact command to run — never a
        // silent fallback to the newest build.
        let err = resolve_version(&s, "tenant-sync", VersionSelector::stable())
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("no launched version"), "{err}");
        assert!(err.contains("faucet template launch"), "{err}");
        // But explicit selectors work, so a draft is fully testable.
        assert_eq!(
            resolve_version(&s, "tenant-sync", VersionSelector::newest())
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            resolve_version(&s, "tenant-sync", VersionSelector::Pinned(1))
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn first_launch_flips_status_and_relaunch_is_a_noop() {
        let s = store();
        register(&s, req(PARAMETERIZED)).await.unwrap();
        let out = launch(&s, "tenant-sync", VersionSelector::Pinned(1), None)
            .await
            .unwrap();
        assert!(out.first_launch);
        assert_eq!(out.replaced, None);
        assert_eq!(
            template_state(&s, "tenant-sync").await.unwrap().status,
            TemplateStatus::Launched
        );

        // Re-launching what is already live changes nothing — and crucially does
        // not append, which would make `previous` a duplicate of `stable`.
        let again = launch(&s, "tenant-sync", VersionSelector::Pinned(1), None)
            .await
            .unwrap();
        assert!(again.already_launched);
        assert_eq!(s.template_launches("tenant-sync").await.unwrap().len(), 1);
        let err = resolve_version(
            &s,
            "tenant-sync",
            VersionSelector::Channel(VersionChannel::Previous),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("no previous version"), "{err}");
    }

    #[tokio::test]
    async fn rollback_returns_to_the_prior_launch() {
        let s = store();
        for _ in 0..3 {
            register(&s, req(PARAMETERIZED)).await.unwrap();
        }
        launch(&s, "tenant-sync", VersionSelector::Pinned(1), None)
            .await
            .unwrap();
        launch(&s, "tenant-sync", VersionSelector::Pinned(3), None)
            .await
            .unwrap();

        let out = rollback(&s, "tenant-sync", Some("oncall")).await.unwrap();
        assert_eq!(out.version, 1, "rollback re-launches `previous`");
        assert_eq!(out.replaced, Some(3));
        let state = template_state(&s, "tenant-sync").await.unwrap();
        assert_eq!(state.stable, Some(1));
        assert_eq!(
            state.previous,
            Some(3),
            "previous now points at what we left"
        );

        // The launch log is the audit trail: v1, v3, v1, newest first.
        let log = s.template_launches("tenant-sync").await.unwrap();
        assert_eq!(
            log.iter().map(|l| l.version).collect::<Vec<_>>(),
            vec![1, 3, 1]
        );
        assert_eq!(log[0].launched_by.as_deref(), Some("oncall"));
    }

    #[tokio::test]
    async fn deprecation_is_template_wide_and_reversible() {
        let s = store();
        register(&s, req_launched(PARAMETERIZED)).await.unwrap();

        let status = set_deprecated(
            &s,
            "tenant-sync",
            Some("superseded".into()),
            Some("bob"),
            true,
        )
        .await
        .unwrap();
        assert_eq!(status, TemplateStatus::Deprecated);
        let state = template_state(&s, "tenant-sync").await.unwrap();
        assert_eq!(state.status, TemplateStatus::Deprecated);
        assert_eq!(
            state.deprecation.as_ref().unwrap().reason.as_deref(),
            Some("superseded")
        );
        // Retiring must not break existing callers: `stable` still resolves.
        assert_eq!(
            resolve_version(&s, "tenant-sync", VersionSelector::stable())
                .await
                .unwrap(),
            1
        );
        // But launching into a retired template is refused — reviving it that way
        // is almost certainly a mistake.
        let err = launch(&s, "tenant-sync", VersionSelector::Pinned(1), None)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("deprecated"), "{err}");
        // So is `register --launch`, which would otherwise move `stable`.
        let err = register(&s, req_launched(PARAMETERIZED))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("register without"), "{err}");
        assert_eq!(
            template_state(&s, "tenant-sync").await.unwrap().stable,
            Some(1)
        );
        assert_eq!(
            template_state(&s, "tenant-sync").await.unwrap().versions,
            vec![1],
            "a refused launch registers nothing"
        );

        // `--undo` restores the prior status, derived rather than remembered.
        let status = set_deprecated(&s, "tenant-sync", None, None, false)
            .await
            .unwrap();
        assert_eq!(status, TemplateStatus::Launched);
        assert!(
            template_state(&s, "tenant-sync")
                .await
                .unwrap()
                .deprecation
                .is_none()
        );
        // Deprecating a template that does not exist is a typed error.
        assert!(matches!(
            set_deprecated(&s, "nope", None, None, true)
                .await
                .unwrap_err(),
            CliError::UnknownPipelineTemplate { .. }
        ));
    }

    #[tokio::test]
    async fn explicit_id_wins_and_is_validated() {
        let s = store();
        let mut r = req(PARAMETERIZED);
        r.id = Some("my-template".into());
        assert_eq!(register(&s, r).await.unwrap().id, "my-template");

        let mut bad = req(PARAMETERIZED);
        bad.id = Some("Bad Id".into());
        assert!(register(&s, bad).await.is_err());
    }

    #[tokio::test]
    async fn register_requires_an_id_source() {
        let s = store();
        let body = "version: 1\npipeline:\n  source: { type: csv, config: { path: a.csv } }\n  sink: { type: jsonl, config: { path: o.jsonl } }\n";
        let err = register(&s, req(body)).await.unwrap_err().to_string();
        assert!(err.contains("no template id"), "{err}");
    }

    #[tokio::test]
    async fn register_rejects_a_structurally_invalid_config() {
        let s = store();
        let err = register(&s, req("version: 1\nname: x\nnope: 1\npipeline: {}\n"))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("nope") || err.contains("pipeline"), "{err}");
    }

    #[tokio::test]
    async fn register_rejects_an_invalid_params_block() {
        let s = store();
        let body = "version: 1\nname: x\nparams:\n  a: { required: true, default: 1 }\npipeline:\n  source: { type: csv, config: { path: a.csv } }\n  sink: { type: jsonl, config: { path: o.jsonl } }\n";
        let err = register(&s, req(body)).await.unwrap_err().to_string();
        assert!(err.contains("required"), "{err}");
    }

    #[tokio::test]
    async fn register_rejects_a_non_mapping_body() {
        let s = store();
        let err = register(&s, req("- a\n- b\n"))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("mapping"), "{err}");
        let err = register(&s, req(": :\n")).await.unwrap_err().to_string();
        assert!(err.contains("YAML"), "{err}");
    }

    #[tokio::test]
    async fn materialize_binds_params_and_defaults() {
        let s = store();
        register(&s, req_launched(PARAMETERIZED)).await.unwrap();
        let supplied: SuppliedParams = [("tenant_id".to_string(), json!("acme"))].into();
        let want = resolve_version(&s, "tenant-sync", VersionSelector::stable())
            .await
            .unwrap();
        let out = materialize(
            &s,
            "tenant-sync",
            want,
            &supplied,
            &BTreeMap::new(),
            Materialize::Local,
        )
        .await
        .unwrap();
        assert_eq!(out.version, 1);
        assert_eq!(out.name.as_deref(), Some("tenant-sync"));
        assert_eq!(out.format(), ConfigFormat::Json);
        let doc: Value = serde_json::from_str(&out.body).unwrap();
        // The fixture's `${param.*}` tokens are bound across all three places
        // they appear — the path segment and the query value — which is the
        // point of this test. (The shape is `base_url` + `path` +
        // `query_params`; `url` was never a REST config field.)
        // Both `${param.*}` tokens in the path are bound — the required one
        // from the supplied value, `since` from its declared default. (The
        // shape is `base_url` + `path`; `url` was never a REST config field.)
        let src = &doc["pipeline"]["source"]["config"];
        assert_eq!(src["base_url"], "https://api.example.com");
        assert_eq!(src["path"], "/acme/events?since=1970-01-01");
        assert_eq!(out.params_redacted["tenant_id"], json!("acme"));
        assert_eq!(out.params_redacted["page"], json!(100));
        assert!(!out.used_secret_params);
    }

    #[tokio::test]
    async fn an_unnamed_template_runs_under_its_id() {
        let s = store();
        let body = "version: 1\npipeline:\n  source: { type: csv, config: { path: a.csv } }\n  sink: { type: jsonl, config: { path: o.jsonl } }\n";
        let mut r = req_launched(body);
        r.id = Some("orders-sync".into());
        register(&s, r).await.unwrap();
        let out = materialize(
            &s,
            "orders-sync",
            1,
            &SuppliedParams::new(),
            &BTreeMap::new(),
            Materialize::Local,
        )
        .await
        .unwrap();
        assert_eq!(out.name.as_deref(), Some("orders-sync"));
        let doc: Value = serde_json::from_str(&out.body).unwrap();
        assert_eq!(doc["name"], "orders-sync");
    }

    #[tokio::test]
    async fn materialize_reports_missing_and_unknown_params() {
        let s = store();
        register(&s, req_launched(PARAMETERIZED)).await.unwrap();
        let err = materialize(
            &s,
            "tenant-sync",
            1,
            &SuppliedParams::new(),
            &BTreeMap::new(),
            Materialize::Local,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, CliError::MissingParam { .. }), "{err:?}");

        let supplied: SuppliedParams = [
            ("tenant_id".to_string(), json!("a")),
            ("bogus".to_string(), json!("b")),
        ]
        .into();
        let err = materialize(
            &s,
            "tenant-sync",
            1,
            &supplied,
            &BTreeMap::new(),
            Materialize::Local,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, CliError::UnknownParam { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn unknown_template_and_version_are_typed_errors() {
        let s = store();
        register(&s, req_launched(PARAMETERIZED)).await.unwrap();
        let err = resolve_version(&s, "nope", VersionSelector::stable())
            .await
            .unwrap_err();
        assert!(
            matches!(err, CliError::UnknownPipelineTemplate { ref id, .. } if id == "nope"),
            "{err:?}"
        );
        let supplied: SuppliedParams = [("tenant_id".to_string(), json!("a"))].into();
        let err = materialize(
            &s,
            "tenant-sync",
            9,
            &supplied,
            &BTreeMap::new(),
            Materialize::Local,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                err,
                CliError::UnknownPipelineTemplate {
                    version: Some(9),
                    ..
                }
            ),
            "{err:?}"
        );
    }

    #[tokio::test]
    #[serial_test::serial(env)]
    async fn env_overrides_win_over_the_process_environment() {
        let s = store();
        let body = "\
version: 1
name: env-template
pipeline:
  source: { type: rest, config: { base_url: \"https://x\", path: \"/${env:FAUCET_TPL_REGION}\" } }
  sink: { type: jsonl, config: { path: ./o.jsonl } }
";
        unsafe { std::env::set_var("FAUCET_TPL_REGION", "from-process") };
        register(&s, req_launched(body)).await.unwrap();

        let out = materialize(
            &s,
            "env-template",
            1,
            &SuppliedParams::new(),
            &BTreeMap::new(),
            Materialize::Local,
        )
        .await
        .unwrap();
        let doc: Value = serde_json::from_str(&out.body).unwrap();
        assert_eq!(doc["pipeline"]["source"]["config"]["path"], "/from-process");

        let overrides: BTreeMap<String, String> =
            [("FAUCET_TPL_REGION".to_string(), "from-request".to_string())].into();
        let out = materialize(
            &s,
            "env-template",
            1,
            &SuppliedParams::new(),
            &overrides,
            Materialize::Local,
        )
        .await
        .unwrap();
        let doc: Value = serde_json::from_str(&out.body).unwrap();
        assert_eq!(doc["pipeline"]["source"]["config"]["path"], "/from-request");
        assert_eq!(std::env::var("FAUCET_TPL_REGION").unwrap(), "from-process");
        unsafe { std::env::remove_var("FAUCET_TPL_REGION") };

        for (k, v, want) in [
            ("FAUCET_TPL_REGION", "x/${env:HOME}", "literal text"),
            (
                "HOME",
                "elsewhere",
                "does not read (it reads: FAUCET_TPL_REGION)",
            ),
        ] {
            let overrides: BTreeMap<String, String> = [(k.to_string(), v.to_string())].into();
            let err = materialize(
                &s,
                "env-template",
                1,
                &SuppliedParams::new(),
                &overrides,
                Materialize::Persisted,
            )
            .await
            .unwrap_err();
            assert!(err.to_string().contains(want), "{err}");
        }
    }

    #[test]
    fn env_override_check_lists_none_when_the_template_reads_nothing() {
        let overrides: BTreeMap<String, String> = [("A".to_string(), "v".to_string())].into();
        let err = check_env_overrides(&json!({"x": "plain"}), &overrides).unwrap_err();
        assert!(err.to_string().contains("(it reads: none)"), "{err}");
        assert!(
            check_env_overrides(
                &json!({"x": ["${secret:A}", 1], "y": "${vars.z}"}),
                &overrides
            )
            .is_ok()
        );
    }

    #[tokio::test]
    async fn secret_params_are_flagged_and_redacted() {
        let s = store();
        let body = "\
version: 1
name: secret-template
params:
  api_token: { required: true, secret: true }
pipeline:
  source:
    type: rest
    config:
      base_url: https://api.example.com
      path: /events
      auth: { type: bearer, config: { token: \"${param.api_token}\" } }
  sink: { type: jsonl, config: { path: ./o.jsonl } }
";
        register(&s, req_launched(body)).await.unwrap();
        let supplied: SuppliedParams =
            [("api_token".to_string(), json!("tok-abcdefghijklmnop"))].into();
        let out = materialize(
            &s,
            "secret-template",
            1,
            &supplied,
            &BTreeMap::new(),
            Materialize::Local,
        )
        .await
        .unwrap();
        assert!(out.used_secret_params);
        assert_eq!(out.params_redacted["api_token"], json!("***"));
        assert!(out.body.contains("tok-abcdefghijklmnop"));
        assert_eq!(
            crate::secrets::registry::redact("token=tok-abcdefghijklmnop"),
            "token=***"
        );
    }

    #[tokio::test]
    async fn channels_are_promoted_independently_of_launching() {
        let s = store();
        register(&s, req_launched(PARAMETERIZED)).await.unwrap(); // v1 live
        register(&s, req(PARAMETERIZED)).await.unwrap(); // v2 draft build
        let mut tagged = req(PARAMETERIZED);
        tagged.tags = vec![VersionChannel::Dev];
        register(&s, tagged).await.unwrap(); // v3, dev=v3

        assert_eq!(
            resolve_version(
                &s,
                "tenant-sync",
                VersionSelector::Channel(VersionChannel::Dev)
            )
            .await
            .unwrap(),
            3
        );
        // Promoting an environment channel never touches what is live.
        assert_eq!(
            promote(
                &s,
                "tenant-sync",
                VersionChannel::PreProd,
                VersionSelector::Channel(VersionChannel::Dev)
            )
            .await
            .unwrap(),
            3
        );
        let state = template_state(&s, "tenant-sync").await.unwrap();
        assert_eq!(state.stable, Some(1), "promote must not move `stable`");
        assert_eq!(state.tags["dev"], 3);
        assert_eq!(state.tags["pre-prod"], 3);
        assert!(!state.tags.contains_key("stable"), "derived, never stored");

        // Launching *from* a channel is the promotion pipeline's last step.
        let out = launch(
            &s,
            "tenant-sync",
            VersionSelector::Channel(VersionChannel::PreProd),
            None,
        )
        .await
        .unwrap();
        assert_eq!((out.version, out.replaced), (3, Some(1)));
    }

    #[tokio::test]
    async fn derived_channels_cannot_be_promoted() {
        let s = store();
        register(&s, req_launched(PARAMETERIZED)).await.unwrap();
        for (tag, needle) in [
            (VersionChannel::Stable, "launch"),
            (VersionChannel::Previous, "launched before"),
            (VersionChannel::Newest, "highest version"),
        ] {
            let err = promote(&s, "tenant-sync", tag, VersionSelector::Pinned(1))
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("derived"), "{tag}: {err}");
            assert!(err.contains(needle), "{tag}: {err}");
        }
        // Same guard on the register path, before anything is written.
        let mut bad = req(PARAMETERIZED);
        bad.tags = vec![VersionChannel::Stable];
        assert!(register(&s, bad).await.is_err());
        assert_eq!(
            s.template_versions("tenant-sync").await.unwrap(),
            vec![1],
            "the rejected register must not have appended a version"
        );
    }

    #[tokio::test]
    async fn promoting_to_a_missing_version_is_rejected() {
        let s = store();
        register(&s, req(PARAMETERIZED)).await.unwrap();
        let err = promote(
            &s,
            "tenant-sync",
            VersionChannel::Prod,
            VersionSelector::Pinned(9),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(
                err,
                CliError::UnknownPipelineTemplate {
                    version: Some(9),
                    ..
                }
            ),
            "{err:?}"
        );
        assert!(matches!(
            promote(&s, "nope", VersionChannel::Prod, VersionSelector::Pinned(1))
                .await
                .unwrap_err(),
            CliError::UnknownPipelineTemplate { .. }
        ));
    }

    /// The store function marks the registry changed, so every caller's list
    /// cache rebuilds at once (E-C-6).
    #[tokio::test]
    async fn delete_marks_the_registry_changed() {
        let s = store();
        register(&s, req(PARAMETERIZED)).await.unwrap();
        let before = crate::templates::generation();
        assert_eq!(delete(&s, "tenant-sync", None).await.unwrap(), 1);
        assert!(crate::templates::generation() > before);
    }

    #[tokio::test]
    async fn deleting_a_version_drops_pointers_aimed_at_it() {
        let s = store();
        register(&s, req(PARAMETERIZED)).await.unwrap();
        register(&s, req(PARAMETERIZED)).await.unwrap();
        launch(&s, "tenant-sync", VersionSelector::Pinned(1), None)
            .await
            .unwrap();
        launch(&s, "tenant-sync", VersionSelector::Pinned(2), None)
            .await
            .unwrap();
        promote(
            &s,
            "tenant-sync",
            VersionChannel::Prod,
            VersionSelector::Pinned(1),
        )
        .await
        .unwrap();

        // Deleting v1 must leave neither a channel nor a launch entry pointing at
        // it — otherwise `previous` or `prod` would resolve to a missing version.
        assert_eq!(s.template_delete("tenant-sync", Some(1)).await.unwrap(), 1);
        let state = template_state(&s, "tenant-sync").await.unwrap();
        assert!(!state.tags.contains_key("prod"), "{:?}", state.tags);
        assert_eq!(state.stable, Some(2));
        assert_eq!(state.previous, None, "v1's launch entry went with it");

        s.template_delete("tenant-sync", None).await.unwrap();
        assert!(s.template_launches("tenant-sync").await.unwrap().is_empty());
        assert!(s.template_tags("tenant-sync").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn delete_removes_one_version_or_all() {
        let s = store();
        register(&s, req(PARAMETERIZED)).await.unwrap();
        register(&s, req(PARAMETERIZED)).await.unwrap();
        assert_eq!(s.template_delete("tenant-sync", Some(1)).await.unwrap(), 1);
        assert_eq!(s.template_versions("tenant-sync").await.unwrap(), vec![2]);
        assert_eq!(s.template_delete("tenant-sync", None).await.unwrap(), 1);
        assert!(s.template_list().await.unwrap().is_empty());
        assert_eq!(s.template_delete("tenant-sync", None).await.unwrap(), 0);
        assert_eq!(s.template_delete("tenant-sync", Some(3)).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn registers_a_topology_config() {
        let s = store();
        let body = "\
version: 1
name: topo-template
params:
  path: { default: ./in.csv }
pipeline:
  sources:
    s: { type: csv, config: { path: \"${param.path}\" } }
  sinks:
    o: { type: jsonl, config: { path: ./out.jsonl } }
  nodes:
    src: { kind: source, ref: s }
    w: { kind: sink, ref: o }
  edges:
    - { from: src, to: w }
";
        let rec = register(&s, req_launched(body)).await.unwrap();
        assert_eq!(rec.id, "topo-template");
        let out = materialize(
            &s,
            "topo-template",
            1,
            &SuppliedParams::new(),
            &BTreeMap::new(),
            Materialize::Local,
        )
        .await
        .unwrap();
        let doc: Value = serde_json::from_str(&out.body).unwrap();
        assert_eq!(
            doc["pipeline"]["sources"]["s"]["config"]["path"],
            "./in.csv"
        );
    }

    #[tokio::test]
    async fn version_history_is_bounded() {
        use crate::serve::history::templates::VERSION_RETAIN;
        let s = store();
        for _ in 0..(VERSION_RETAIN + 3) {
            register(&s, req(PARAMETERIZED)).await.unwrap();
        }
        let versions = s.template_versions("tenant-sync").await.unwrap();
        assert_eq!(versions.len(), VERSION_RETAIN);
        assert_eq!(versions[0], (VERSION_RETAIN + 3) as u32, "newest kept");
        assert!(!versions.contains(&1), "oldest pruned");
    }

    // ── kind-aware registry (source × sink) ─────────────────────────────────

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

    /// Register a source × sink pair whose bundles name each other, re-test
    /// the first (its companion did not exist yet), and launch both.
    async fn launch_pair(s: &TemplateStore, source: &str, sink: &str) {
        let src = register(s, req(source)).await.unwrap();
        let snk = register(s, req(sink)).await.unwrap();
        crate::templates::bundle::retest(s, &src.id).await;
        launch(s, &src.id, VersionSelector::Pinned(src.version), None)
            .await
            .unwrap();
        launch(s, &snk.id, VersionSelector::Pinned(snk.version), None)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_template_for_another_faucet_is_refused_at_register_and_trigger() {
        let dir = tempfile::tempdir().unwrap();
        let s = store();
        let too_new = |body: String| format!("requires_faucet: \">=999\"\n{body}");
        for body in [
            too_new(source_template(dir.path())),
            too_new(sink_template(dir.path())),
            too_new(PARAMETERIZED.to_string()),
        ] {
            let err = register(&s, req(&body)).await.unwrap_err();
            assert!(matches!(err, CliError::IncompatibleFaucet { .. }), "{err}");
        }
        let ok = format!("requires_faucet: \">=1\"\n{}", source_template(dir.path()));
        launch_pair(&s, &ok, &sink_template(dir.path())).await;
        // A newer instance registered it; this one cannot run it.
        let stored = s
            .template_register(&crate::serve::history::templates::TemplateDraft {
                id: crate::serve::history::templates::TemplateId::parse("local-jsonl").unwrap(),
                kind: TemplateKind::SinkTemplate,
                name: Some("local-jsonl".into()),
                description: None,
                body: too_new(sink_template(dir.path())),
                format: ConfigFormat::Yaml,
                params: Default::default(),
                created_by: None,
            })
            .await
            .unwrap();
        let err = materialize_pair(
            &s,
            ("acme-exports", 1),
            ("local-jsonl", stored.version),
            &SuppliedParams::new(),
            &BTreeMap::new(),
            Materialize::Local,
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string()
                .starts_with("this sink template requires faucet >=999"),
            "{err}"
        );
    }

    /// Two streams whose per-stream text differs but whose destination does
    /// not (the index is constant in the sink template; only a tuning key
    /// follows the stream) are refused once the params bind (#1168 R240).
    #[tokio::test]
    async fn streams_bound_to_one_destination_are_refused_at_trigger() {
        let dir = tempfile::tempdir().unwrap();
        let s = store();
        let src = register(&s, req(&source_template(dir.path())))
            .await
            .unwrap();
        let es = |index: &str, per_stream: &str| {
            format!(
                "kind: sink-template
name: es-out
description: Elasticsearch
sink:
  type: elasticsearch
  config:
    base_url: https://search.acme.example
    auth: {{ type: none }}
{index}per_stream:
{per_stream}
"
            )
        };
        let shared = register(
            &s,
            req(&es("    index: shared\n", "  id_field: \"${stream}_id\"")),
        )
        .await
        .unwrap();
        let err = materialize_pair(
            &s,
            (&src.id, src.version),
            (&shared.id, shared.version),
            &SuppliedParams::new(),
            &BTreeMap::new(),
            Materialize::Local,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("write the same destination"), "{err}");
        assert!(err.contains("orders") && err.contains("customers"), "{err}");
        assert!(err.contains("index"), "{err}");
        assert!(
            !err.contains("search.acme.example"),
            "no value is printed: {err}"
        );

        let own = register(&s, req(&es("", "  index: \"${stream}\"")))
            .await
            .unwrap();
        materialize_pair(
            &s,
            (&src.id, src.version),
            (&own.id, own.version),
            &SuppliedParams::new(),
            &BTreeMap::new(),
            Materialize::Local,
        )
        .await
        .expect("each stream has its own index");
    }

    #[tokio::test]
    async fn hub_kinds_register_under_their_name_and_keep_their_kind() {
        let dir = tempfile::tempdir().unwrap();
        let s = store();
        let src = register(&s, req(&source_template(dir.path())))
            .await
            .unwrap();
        assert_eq!(src.id, "acme-exports", "a hub template's id is its name");
        assert_eq!(src.kind, TemplateKind::SourceTemplate);
        assert_eq!(
            src.params["data_dir"]
                .default
                .as_ref()
                .map(|v| v.is_string()),
            Some(true)
        );
        // A hub template's own description wins, so an edited one shows on
        // re-register.
        let mut no_desc = req(&source_template(dir.path()));
        no_desc.description = None;
        let again = register(&s, no_desc).await.unwrap();
        assert_eq!(again.version, 2);
        assert_eq!(
            again.description.as_deref(),
            Some("Acme — orders and customers exports"),
        );
        let edited = source_template(dir.path())
            .replace("Acme — orders and customers exports", "Acme — orders only");
        let third = register(&s, req(&edited)).await.unwrap();
        assert_eq!(third.description.as_deref(), Some("Acme — orders only"));

        let mut fresh = req(&sink_template(dir.path()));
        fresh.description = None;
        let sink = register(&s, fresh).await.unwrap();
        assert_eq!(sink.kind, TemplateKind::SinkTemplate);
        assert_eq!(
            sink.description.as_deref(),
            Some("Local JSON Lines files, one per stream")
        );

        // An explicit id must agree with `name`.
        let mut wrong_id = req(&sink_template(dir.path()));
        wrong_id.id = Some("elsewhere".into());
        let err = register(&s, wrong_id).await.unwrap_err().to_string();
        assert!(err.contains("registered under its own hub id"), "{err}");

        // A pipeline cannot take over a source template's id (or vice versa).
        let mut takeover = req(PARAMETERIZED);
        takeover.id = Some("acme-exports".into());
        let err = register(&s, takeover).await.unwrap_err().to_string();
        assert!(err.contains("is a source-template"), "{err}");
        assert!(
            err.contains("cannot be registered under the same id"),
            "{err}"
        );

        let listed = list_with_state(&s).await.unwrap();
        assert_eq!(listed.len(), 2);
        assert!(
            listed
                .iter()
                .any(|t| t.kind == TemplateKind::SourceTemplate)
        );
        assert!(listed.iter().any(|t| t.kind == TemplateKind::SinkTemplate));
    }

    #[tokio::test]
    async fn hub_registration_runs_validation_and_the_publishability_lint() {
        let s = store();
        // Structurally broken: a stream referencing an undeclared param.
        let err = register(
            &s,
            req("kind: source-template\nname: bad\nsource: { type: csv, config: { path: \"${param.nope}\" } }\nstreams: [{ name: a }]\n"),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("nope"), "{err}");

        // A literal credential is a lint failure the registry refuses to store.
        let err = register(
            &s,
            req("kind: source-template\nname: leaky\nsource:\n  type: rest\n  config:\n    base_url: https://api.example.com\n    auth: { type: bearer, config: { token: hunter2secretvalue } }\nstreams: [{ name: a }]\n"),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("cannot be registered"), "{err}");

        // A missing description is a nit, not a refusal.
        register(
            &s,
            req("kind: sink-template\nname: terse\nsink: { type: jsonl, config: {} }\nper_stream: { path: \"./${stream}.jsonl\" }\n"),
        )
        .await
        .expect("missing description does not block");
    }

    #[tokio::test]
    async fn materialize_refuses_hub_kinds_and_for_run_dispatches_on_kind() {
        let dir = tempfile::tempdir().unwrap();
        let s = store();
        launch_pair(&s, &source_template(dir.path()), &sink_template(dir.path())).await;
        register(&s, req_launched(PARAMETERIZED)).await.unwrap();
        let none = BTreeMap::new();
        let supplied = SuppliedParams::new();

        // The plain materialize is pipeline-only and says how to run a hub kind.
        let err = materialize(&s, "acme-exports", 1, &supplied, &none, Materialize::Local)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("--sink <id>"), "{err}");
        let err = materialize(&s, "local-jsonl", 1, &supplied, &none, Materialize::Local)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("not runnable on its own"), "{err}");

        // A pipeline refuses a sink; a source requires one; a sink is never runnable.
        let with_sink = SinkChoice {
            id: Some("local-jsonl".into()),
            version: Default::default(),
            overlay: None,
            allow_untested: false,
        };
        let err = materialize_for_run(
            &s,
            "tenant-sync",
            1,
            &with_sink,
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("takes no sink"), "{err}");
        let err = materialize_for_run(
            &s,
            "acme-exports",
            1,
            &SinkChoice::default(),
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("--kind sink-template"), "{err}");
        let err = materialize_for_run(
            &s,
            "local-jsonl",
            1,
            &SinkChoice::default(),
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("--sink local-jsonl"), "{err}");

        // `sink` must name a sink template, and the source side a source template.
        let pipeline_as_sink = SinkChoice {
            id: Some("tenant-sync".into()),
            version: Default::default(),
            overlay: None,
            allow_untested: false,
        };
        let err = materialize_for_run(
            &s,
            "acme-exports",
            1,
            &pipeline_as_sink,
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("`sink` must name a sink-template"), "{err}");
        let err = materialize_pair(
            &s,
            ("tenant-sync", 1),
            ("local-jsonl", 1),
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("source side of a pairing"), "{err}");

        // The pairing composes: one matrix row per stream, write modes resolved,
        // both halves' params bound, provenance on both sides.
        let m = materialize_for_run(
            &s,
            "acme-exports",
            1,
            &with_sink,
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .expect("composes");
        assert_eq!(m.template_id, "acme-exports");
        assert_eq!(m.sink_id.as_deref(), Some("local-jsonl"));
        assert_eq!(m.sink_version, Some(1));
        assert_eq!(m.name.as_deref(), Some("acme-exports.local-jsonl"));
        let names: Vec<&str> = m.streams.iter().map(|p| p.stream.as_str()).collect();
        assert_eq!(names, ["orders", "customers"]);
        let body: Value = serde_json::from_str(&m.body).unwrap();
        assert_eq!(body["matrix"].as_array().map(Vec::len), Some(2));
        let row = &body["matrix"][0];
        assert_eq!(row["id"], json!("orders"));
        // jsonl has no `WriteSpec`, so the composer records the alias in the plan
        // rather than writing a `write_mode` the connector would reject.
        assert!(row["sink"]["config"].get("write_mode").is_none());
        assert_eq!(m.streams[0].chosen, faucet_core::WriteMode::Append);
        assert_eq!(
            m.streams[0].satisfies,
            Some(faucet_core::WriteMode::Overwrite),
            "overwrite aliased to append on jsonl"
        );
        assert!(
            row["sink"]["config"]["path"]
                .as_str()
                .unwrap()
                .ends_with("/acme-exports/orders.jsonl")
        );
        assert!(
            body.get("params").is_none(),
            "params block dropped after binding"
        );
        assert!(
            m.params_redacted.contains_key("out_dir"),
            "sink params bound too"
        );
        assert!(m.params_redacted.contains_key("data_dir"));

        // An unknown sink version is the same typed error as an unknown template.
        let pinned = SinkChoice {
            id: Some("local-jsonl".into()),
            version: VersionSelector::Pinned(9),
            overlay: None,
            allow_untested: false,
        };
        let err = materialize_for_run(
            &s,
            "acme-exports",
            1,
            &pinned,
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, CliError::UnknownPipelineTemplate { ref id, version: Some(9) } if id == "local-jsonl"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn deployments_register_and_overlay_a_composed_trigger() {
        let s = store();
        let dir = tempfile::tempdir().unwrap();
        launch_pair(&s, &source_template(dir.path()), &sink_template(dir.path())).await;
        register(&s, req_launched(PARAMETERIZED)).await.unwrap();
        let state_dir = dir.path().join("state");
        let overlay_yaml = format!(
            "kind: deployment\nname: prod-ops\ndescription: prod\nstate: {{ type: file, config: {{ path: '{}' }} }}\nstreams:\n  orders: {{ delivery: at_least_once }}\ntests:\n  source: acme-exports\n  sink: local-jsonl\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
            state_dir.display()
        );
        let rec = register(&s, req_launched(&overlay_yaml)).await.unwrap();
        assert_eq!(rec.id, "prod-ops");
        assert_eq!(rec.kind, TemplateKind::Deployment);
        let none = BTreeMap::new();
        let supplied = SuppliedParams::new();
        let run = |overlay: Option<OverlayChoice>| SinkChoice {
            id: Some("local-jsonl".into()),
            version: Default::default(),
            overlay,
            allow_untested: false,
        };

        // A registered overlay lands on the composed document with provenance.
        let m = materialize_for_run(
            &s,
            "acme-exports",
            1,
            &run(Some(OverlayChoice::Registered {
                id: "prod-ops".into(),
                version: Default::default(),
            })),
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .unwrap();
        assert_eq!(m.overlay_id.as_deref(), Some("prod-ops"));
        assert_eq!(m.overlay_version, Some(1));
        assert_eq!(
            m.overlay_contributes,
            vec!["pipeline.state", "matrix.orders.delivery"]
        );
        let body: Value = serde_json::from_str(&m.body).unwrap();
        assert_eq!(body["pipeline"]["state"]["type"], json!("file"));

        // An inline overlay may omit `kind:` / `name:`.
        let m = materialize_for_run(
            &s,
            "acme-exports",
            1,
            &run(Some(OverlayChoice::Inline(
                json!({ "state": { "type": "memory" } }),
            ))),
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .unwrap();
        assert_eq!(m.overlay_id.as_deref(), Some("inline"));
        assert_eq!(m.overlay_version, None);
        let err = materialize_for_run(
            &s,
            "acme-exports",
            1,
            &run(Some(OverlayChoice::Inline(json!(["not", "a", "mapping"])))),
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("a registered deployment id or a mapping"),
            "{err}"
        );

        // `overlay` must name a deployment; a deployment is never runnable; a
        // pipeline takes no overlay.
        let err = materialize_for_run(
            &s,
            "acme-exports",
            1,
            &run(Some(OverlayChoice::Registered {
                id: "local-jsonl".into(),
                version: Default::default(),
            })),
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("`overlay` must name a deployment"), "{err}");
        for id in ["prod-ops"] {
            let err = materialize_for_run(
                &s,
                id,
                1,
                &SinkChoice::default(),
                &supplied,
                &none,
                Materialize::Local,
            )
            .await
            .unwrap_err()
            .to_string();
            assert!(
                err.contains("deployment overlay and is not runnable"),
                "{err}"
            );
            let err = materialize(&s, id, 1, &supplied, &none, Materialize::Local)
                .await
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("deployment overlay and is not runnable"),
                "{err}"
            );
        }
        let err = materialize_for_run(
            &s,
            "tenant-sync",
            1,
            &SinkChoice {
                id: None,
                version: Default::default(),
                overlay: Some(OverlayChoice::Inline(json!({}))),
                allow_untested: false,
            },
            &supplied,
            &none,
            Materialize::Local,
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("an overlay applies to a composed"), "{err}");

        // A deployment cannot hide a literal credential in a shared registry,
        // and an id's kind is fixed once registered.
        let err = register(
            &s,
            req("kind: deployment\nname: leaky\nstate: { type: postgres, config: { url: \"postgres://u:hunter2@db/x\" } }\n"),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("literal password"), "{err}");
        let err = register(
            &s,
            req("kind: deployment\nname: local-jsonl\nstate: { type: memory }\n"),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("is a sink-template"), "{err}");
    }

    #[tokio::test]
    async fn store_url_grammar() {
        assert!(resolve_store_url("memory").await.is_ok());
        // `RunHistory` is not Debug, so match rather than `unwrap_err`.
        match resolve_store_url("mysql://nope").await {
            Ok(_) => panic!("an unrecognised scheme must be rejected"),
            Err(e) => assert!(e.to_string().contains("template store"), "{e}"),
        }
        // SQL schemes are recognised even without the build feature — the error
        // then names the missing feature rather than the URL grammar.
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("t.db").display());
        if let Err(e) = resolve_store_url(&url).await {
            assert!(e.to_string().contains("serve-history-sqlite"), "{e}");
        }
    }
}
