//! Running a template test suite (#648) or a version's test bundle (#856).
//!
//! Two tiers, both offline:
//!
//! 1. **Validation** — materialize the template for a param combination
//!    exactly as a real trigger would, then `expand` it and compile each row's
//!    transform chain (or validate the graph, in topology mode). This catches
//!    the whole "param X breaks the config" class with no data and no network,
//!    which is why it is the default and why it is cheap enough to run in CI on
//!    every change.
//! 2. **Behavioural** — feed fixture records through the real pipeline via the
//!    existing `faucet test` harness, with the same matchers.
//!
//! Neither tier touches a real endpoint. A template whose behaviour depends on
//! a live system is still tested for *config validity* across its whole
//! parameter space, which is the part that silently rots.

use serde_json::Value;
use std::collections::BTreeMap;

use super::bundle::Fixture;
use super::combine::{GeneratedCase, generate};
use super::spec::{Behavioral, Suite, SuiteFile};
use crate::error::{CliError, CliResult};
use crate::params::SuppliedParams;

/// What one case did.
#[derive(Debug, Clone, PartialEq)]
pub struct CaseOutcome {
    pub name: String,
    pub origin: &'static str,
    pub params: BTreeMap<String, Value>,
    pub passed: bool,
    /// Why it failed, or `None` when it passed.
    pub failure: Option<String>,
    /// How many times the case ran: `1`, or more when it asked for retries
    /// and an earlier attempt failed; `0` when the time budget ran out
    /// before it started.
    pub attempts: u32,
    /// Wall time across every attempt.
    pub duration_ms: u64,
}

/// The whole suite's result.
#[derive(Debug, Clone, Default)]
pub struct SuiteOutcome {
    pub cases: Vec<CaseOutcome>,
}

impl SuiteOutcome {
    pub fn failed(&self) -> usize {
        self.cases.iter().filter(|c| !c.passed).count()
    }

    pub fn passed(&self) -> usize {
        self.cases.iter().filter(|c| c.passed).count()
    }
}

/// Where the template under test comes from.
pub enum Target<'a> {
    /// A registered template, resolved through the store. `sink` is the
    /// registered sink template (id, version) a `source-template` composes
    /// with; ignored by a `pipeline` template.
    #[cfg(feature = "templates")]
    Registered {
        store: &'a crate::templates::TemplateStore,
        id: &'a str,
        version: u32,
        sink: Option<(&'a str, u32)>,
        /// The deployment overlay applied over the composition (#679).
        overlay: Option<crate::templates::OverlayChoice>,
    },
    /// A config file on disk — lets a template be tested **before** it is
    /// registered, which is when these failures are cheapest to fix.
    /// `sink_body` is the sink template document a `source-template` file
    /// composes with; `overlay` is a deployment overlay document applied over
    /// the composition.
    Document {
        body: String,
        sink_body: Option<String>,
        overlay: Option<Value>,
    },
    #[cfg(not(feature = "templates"))]
    #[doc(hidden)]
    Never(std::convert::Infallible, std::marker::PhantomData<&'a ()>),
}

/// Run every case in `file` against `target`, optionally filtered by name.
pub async fn run(
    file: &SuiteFile,
    target: Target<'_>,
    filter: Option<&str>,
) -> CliResult<SuiteOutcome> {
    run_suite(&file.suite, &target, filter, file.base_dir.as_deref(), "").await
}

/// Run one suite's cases against `target`. `prefix` is prepended to every
/// case name (a shared suite's `name@release:`), and `filter` matches the
/// prefixed name.
pub async fn run_suite(
    suite: &Suite,
    target: &Target<'_>,
    filter: Option<&str>,
    base_dir: Option<&std::path::Path>,
    prefix: &str,
) -> CliResult<SuiteOutcome> {
    // A pairing with a stream the sink cannot run can still be tested by
    // explicit cases that expect exactly that error; generated cases need
    // its params.
    let params_spec = match declared_params(target).await {
        Ok(p) => p,
        Err(e)
            if suite.auto.is_none()
                && suite.combine.is_none()
                && e.to_string().contains(crate::hub::compose::INCOMPATIBLE) =>
        {
            Default::default()
        }
        Err(e) => return Err(e),
    };
    let cases = generate(suite, &params_spec)?;

    let mut outcome = SuiteOutcome::default();
    for case in &cases {
        let name = format!("{prefix}{}", case.name);
        if !name_matches(&name, filter) {
            continue;
        }
        let started = std::time::Instant::now();
        let mut c = run_validation_case(case, target).await;
        c.name = name;
        c.duration_ms = elapsed_ms(started);
        outcome.cases.push(c);
    }
    for b in &suite.behavioral {
        let name = format!("{prefix}{}", b.name);
        if !name_matches(&name, filter) {
            continue;
        }
        let started = std::time::Instant::now();
        let mut c = run_behavioral_case(b, target, base_dir).await;
        c.name = name;
        c.duration_ms = elapsed_ms(started);
        outcome.cases.push(c);
    }
    redact_secret_params(&mut outcome, &params_spec);
    Ok(outcome)
}

/// Record a secret param a case named as `***`, so a test result never
/// carries its value.
fn redact_secret_params(outcome: &mut SuiteOutcome, params: &crate::params::ParamsSpec) {
    for c in &mut outcome.cases {
        let mut values = Vec::new();
        for (name, v) in c.params.iter_mut() {
            if params.get(name).is_some_and(|p| p.secret) {
                let text = match &*v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                if !text.is_empty() {
                    values.push(text);
                }
                *v = Value::String("***".into());
            }
        }
        values.sort_by_key(|v| std::cmp::Reverse(v.len()));
        if let Some(f) = &mut c.failure {
            for v in &values {
                *f = f.replace(v.as_str(), "***");
            }
        }
    }
}

/// Run fixture cases (the `faucet test` grammar) against `target`.
pub async fn run_fixtures(
    fixtures: &[Fixture],
    target: &Target<'_>,
    filter: Option<&str>,
    prefix: &str,
) -> SuiteOutcome {
    let mut outcome = SuiteOutcome::default();
    for f in fixtures {
        let name = format!("{prefix}{}", f.name);
        if !name_matches(&name, filter) {
            continue;
        }
        let started = std::time::Instant::now();
        let (failure, attempts) =
            attempt(f.retries, || async { fixture_inner(f, target).await }).await;
        outcome.cases.push(CaseOutcome {
            name,
            origin: "fixture",
            params: f.params.clone(),
            passed: failure.is_none(),
            failure,
            attempts,
            duration_ms: elapsed_ms(started),
        });
    }
    if let Ok(params) = declared_params(target).await {
        redact_secret_params(&mut outcome, &params);
    }
    outcome
}

fn elapsed_ms(started: std::time::Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

tokio::task_local! {
    /// The limits and deadline of the bundle run in progress (#856).
    static RUN_LIMITS: (super::trust::TestLimits, tokio::time::Instant);
}

/// Run `fut` under `limits`: every case started inside is held to the
/// per-case timeout and fails once the run's budget is spent.
pub async fn with_run_limits<F: std::future::Future>(
    limits: super::trust::TestLimits,
    fut: F,
) -> F::Output {
    RUN_LIMITS
        .scope(
            (limits, tokio::time::Instant::now() + limits.run_budget),
            fut,
        )
        .await
}

/// Run `once` up to `1 + retries` times, stopping at the first pass, within
/// the per-case time limit and whatever is left of the run's budget. Returns
/// the last failure (`None` on a pass) and the attempts used.
async fn attempt<F, Fut>(retries: u32, mut once: F) -> (Option<String>, u32)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = CliResult<Option<String>>>,
{
    let (limits, run_deadline) = RUN_LIMITS
        .try_with(|l| (l.0, Some(l.1)))
        .unwrap_or((super::trust::limits(), None));
    let case_deadline = tokio::time::Instant::now() + limits.case_timeout;
    let (deadline, by_run) = match run_deadline {
        Some(r) if r < case_deadline => (r, true),
        _ => (case_deadline, false),
    };
    let ran_out = || {
        if by_run {
            format!(
                "the test run's {}s time budget ran out",
                limits.run_budget.as_secs()
            )
        } else {
            format!(
                "timed out after {}s (the per-case limit)",
                limits.case_timeout.as_secs()
            )
        }
    };
    let mut attempts = 0;
    let mut last = None;
    while attempts <= retries {
        if tokio::time::Instant::now() >= deadline {
            // A case the budget ran out on before its first attempt never
            // ran: report 0 attempts, not 1 (#1168 R422).
            return (Some(ran_out()), attempts);
        }
        attempts += 1;
        last = match tokio::time::timeout_at(deadline, once()).await {
            Ok(Ok(None)) => return (None, attempts),
            Ok(Ok(Some(msg))) => Some(msg),
            Ok(Err(e)) => Some(e.to_string()),
            Err(_) => return (Some(ran_out()), attempts),
        };
    }
    (last, attempts)
}

/// Resolve a version selector against the store, so a suite can say
/// `select: stable` rather than pinning a number that goes stale.
#[cfg(feature = "templates")]
pub async fn resolve_target_version(
    store: &crate::templates::TemplateStore,
    id: &str,
    select: Option<&str>,
) -> CliResult<u32> {
    let selector = match select {
        Some(s) => crate::serve::history::templates::VersionSelector::parse(s)?,
        None => Default::default(),
    };
    crate::templates::resolve_version(store, id, selector).await
}

/// Glob-ish filter: `*` matches any run of characters. A plain name is an
/// exact match, so `--filter auto:defaults` runs one case.
pub(crate) fn name_matches(name: &str, filter: Option<&str>) -> bool {
    let Some(pat) = filter else { return true };
    let parts: Vec<&str> = pat.split('*').collect();
    if parts.len() == 1 {
        return name == pat;
    }
    let (first, last) = (parts[0], parts[parts.len() - 1]);
    if name.len() < first.len() + last.len() || !name.starts_with(first) || !name.ends_with(last) {
        return false;
    }
    let mut rest = &name[first.len()..name.len() - last.len()];
    for part in &parts[1..parts.len() - 1] {
        match rest.find(part) {
            Some(i) => rest = &rest[i + part.len()..],
            None => return false,
        }
    }
    true
}

/// The template's `params:` declaration, needed by the `auto:` generator.
/// For a source template this is the **composed** declaration (source + sink
/// params merged), because that is the surface a trigger binds.
async fn declared_params(target: &Target<'_>) -> CliResult<crate::params::ParamsSpec> {
    let mut doc = effective_document(target, None).await?;
    neutralize_secret_defaults(&mut doc);
    super::trust::screen(&doc)?;
    // Defaults like `${env:PORT}` resolve before binding, as a real run does.
    crate::interpolate::interpolate_value_with_env(&mut doc, &Default::default())?;
    crate::params::declared(&doc)
}

fn parse_template_text(text: &str, what: &str) -> CliResult<Value> {
    crate::yaml::from_str(text)
        .map_err(|e| CliError::Config(format!("template test: parsing the {what}: {e}")))
}

/// The pipeline document the cases run against: a `pipeline` template's body
/// as-is, or a `source-template` composed with its sink. Composition here is
/// exactly what a trigger does, so a suite tests the real thing.
///
/// A `for_each` stream (#952) repeats per item of a list param: with
/// `supplied` (one case's params) it expands over those items, else over
/// placeholder items — enough to read the declared params.
async fn effective_document(
    target: &Target<'_>,
    supplied: Option<&SuppliedParams>,
) -> CliResult<Value> {
    let expand = |source: &crate::hub::SourceTemplate| match supplied {
        Some(p) => crate::hub::for_each::expand(
            source,
            p,
            crate::params::BindMode::Strict,
            Some(&Default::default()),
        ),
        None => crate::hub::for_each::expand_placeholders(source),
    };
    match target {
        Target::Document {
            body,
            sink_body,
            overlay,
        } => {
            let doc = parse_template_text(body, "template")?;
            match crate::hub::detect_kind(&doc) {
                Some(crate::hub::TemplateKind::SourceTemplate) => {
                    let sink_text = sink_body.as_deref().ok_or_else(|| {
                        CliError::Config(
                            "template test: the template is a source-template — set `sink:` to the \
                             sink template (a path here) it should compose with"
                                .into(),
                        )
                    })?;
                    let source: crate::hub::SourceTemplate =
                        serde_json::from_value(doc).map_err(|e| {
                            CliError::Config(format!("template test: source-template: {e}"))
                        })?;
                    let sink: crate::hub::SinkTemplate =
                        serde_json::from_value(parse_template_text(sink_text, "sink template")?)
                            .map_err(|e| {
                                CliError::Config(format!("template test: sink-template: {e}"))
                            })?;
                    let c = crate::hub::compose(&expand(&source)?, &sink)?;
                    Ok(match overlay {
                        Some(v) => {
                            c.apply_overlay(&crate::hub::DeploymentTemplate::from_value(
                                v.clone(),
                            )?)?
                            .document
                        }
                        None => c.document,
                    })
                }
                Some(crate::hub::TemplateKind::SinkTemplate) => Err(CliError::Config(
                    "template test: a sink-template has no streams to test on its own — point \
                     `template:` at a source template and name this one under `sink:`"
                        .into(),
                )),
                Some(crate::hub::TemplateKind::TestSuite) => Err(CliError::Config(
                    "template test: a test-suite is not a template — it runs as part of the \
                     bundle of a template that requires it"
                        .into(),
                )),
                _ => Ok(doc),
            }
        }
        #[cfg(feature = "templates")]
        Target::Registered {
            store,
            id,
            version,
            sink,
            overlay,
        } => {
            let rec = store
                .template_get(id, Some(*version))
                .await
                .map_err(|e| crate::templates::store::registry_err("template registry read", e))?
                .ok_or_else(|| CliError::UnknownPipelineTemplate {
                    id: (*id).to_string(),
                    version: Some(*version),
                })?;
            match rec.kind {
                crate::hub::TemplateKind::Pipeline => parse_template_text(&rec.body, "template"),
                crate::hub::TemplateKind::SourceTemplate => {
                    let (sink_id, sink_version) = sink.ok_or_else(|| {
                        CliError::Config(format!(
                            "template test: '{id}' is a source-template — set `sink:` to the registered \
                             sink template it should compose with"
                        ))
                    })?;
                    let sink_rec = store
                        .template_get(sink_id, Some(sink_version))
                        .await
                        .map_err(|e| {
                            crate::templates::store::registry_err("template registry read", e)
                        })?
                        .ok_or_else(|| CliError::UnknownPipelineTemplate {
                            id: sink_id.to_string(),
                            version: Some(sink_version),
                        })?;
                    let source: crate::hub::SourceTemplate =
                        serde_json::from_value(parse_template_text(&rec.body, "source-template")?)
                            .map_err(|e| {
                                CliError::Internal(format!("stored source-template '{id}': {e}"))
                            })?;
                    let sink_t: crate::hub::SinkTemplate = serde_json::from_value(
                        parse_template_text(&sink_rec.body, "sink-template")?,
                    )
                    .map_err(|e| {
                        CliError::Internal(format!("stored sink-template '{sink_id}': {e}"))
                    })?;
                    let c = crate::hub::compose(&expand(&source)?, &sink_t)?;
                    Ok(match overlay {
                        Some(choice) => {
                            let (t, _, _) =
                                crate::templates::store::resolve_overlay(store, choice).await?;
                            c.apply_overlay(&t)?.document
                        }
                        None => c.document,
                    })
                }
                crate::hub::TemplateKind::SinkTemplate => Err(CliError::Config(format!(
                    "template test: '{id}' is a sink-template and has no streams to test on its own"
                ))),
                crate::hub::TemplateKind::Deployment => Err(CliError::Config(format!(
                    "template test: '{id}' is a deployment overlay — name it under `overlay:` of a source template's suite"
                ))),
                crate::hub::TemplateKind::TestSuite => Err(CliError::Config(format!(
                    "template test: '{id}' is a test-suite — it runs as part of the bundle of a template that requires it"
                ))),
            }
        }
        #[cfg(not(feature = "templates"))]
        Target::Never(n, _) => match *n {},
    }
}

/// Materialize one combination and check it expands and compiles.
async fn run_validation_case(case: &GeneratedCase, target: &Target<'_>) -> CaseOutcome {
    let supplied: SuppliedParams = case.params.clone().into_iter().collect();
    let (failure, attempts) = attempt(case.retries, || async {
        let result = materialize_and_check(&supplied, target).await;
        Ok(validation_verdict(&result, &case.expect))
    })
    .await;
    CaseOutcome {
        name: case.name.clone(),
        origin: case.origin.as_str(),
        params: case.params.clone(),
        passed: failure.is_none(),
        failure,
        attempts,
        duration_ms: 0,
    }
}

/// `None` when the case's expectation holds for `result`, else why not.
fn validation_verdict(result: &CliResult<()>, expect: &super::spec::Expect) -> Option<String> {
    match (result, expect.expects_failure()) {
        // Expected to work, and did.
        (Ok(()), false) => None,
        // Expected to work, didn't.
        (Err(e), false) => Some(e.to_string()),
        // Expected to fail, and did — check the message when one was named.
        (Err(e), true) => match &expect.error {
            Some(want) if !e.to_string().contains(want.as_str()) => Some(format!(
                "failed as expected, but the error did not mention '{want}': {e}"
            )),
            _ => None,
        },
        // Expected to fail, didn't. This is the direction that matters most:
        // a negative case silently turning green means the guard it pins is
        // gone.
        (Ok(()), true) => {
            Some("expected this combination to fail, but it materialized cleanly".into())
        }
    }
}

/// Materialize for `supplied`, then expand + compile.
async fn materialize_and_check(supplied: &SuppliedParams, target: &Target<'_>) -> CliResult<()> {
    let body = materialize_body(supplied, target).await?;

    let cfg = crate::config::PipelineConfig::from_text(&body, std::path::Path::new("suite.json"))?;
    // Topology mode has no matrix to expand — its graph checks are the
    // equivalent gate, and skipping them would let a broken graph pass.
    if cfg.pipeline.nodes.is_empty() {
        let nodes = crate::expand::expand(&crate::partition::offline(&cfg))?;
        for n in &nodes {
            if !n.transforms.is_empty() {
                crate::transforms::compile_transforms(&n.transforms).map_err(|e| {
                    CliError::Config(format!("row '{}': transform chain: {e}", n.id))
                })?;
            }
        }
        // Each connector config into its typed struct, as `faucet validate`
        // does — a param type the connector rejects fails the case (#823).
        crate::commands::validate::check_connector_configs(&nodes)?;
    } else {
        crate::topology::validate_topology_spec(&cfg)?;
    }
    Ok(())
}

/// Run one behavioural case through the fixture harness.
async fn run_behavioral_case(
    b: &Behavioral,
    target: &Target<'_>,
    base_dir: Option<&std::path::Path>,
) -> CaseOutcome {
    let supplied: SuppliedParams = b.params.clone().into_iter().collect();
    let (failure, attempts) = attempt(b.retries, || {
        behavioral_inner(b, &supplied, target, base_dir)
    })
    .await;
    CaseOutcome {
        name: b.name.clone(),
        origin: "behavioral",
        params: b.params.clone(),
        passed: failure.is_none(),
        failure,
        attempts,
        duration_ms: 0,
    }
}

async fn behavioral_inner(
    b: &Behavioral,
    supplied: &SuppliedParams,
    target: &Target<'_>,
    base_dir: Option<&std::path::Path>,
) -> CliResult<Option<String>> {
    // Materialize first so the case tests the *combination*, not an unbound
    // template — which is the whole point of attaching fixtures to a param
    // set rather than to the template as a whole.
    let node = template_row(supplied, target, &b.name, b.row.as_deref()).await?;
    let input = crate::pipeline_test::fixtures::load_input(
        base_dir.unwrap_or(std::path::Path::new(".")),
        &parse_input(&b.input)?,
    )?;
    let expect: crate::pipeline_test::spec::Expectation = serde_json::from_value(b.expect.clone())
        .map_err(|e| CliError::Config(format!("behavioral case '{}': `expect`: {e}", b.name)))?;
    if !expect.has_any() {
        return Err(CliError::Config(format!(
            "behavioral case '{}': `expect` must set at least one of records / dlq / \
             records_written / dlq_count / error",
            b.name
        )));
    }
    let resolved = resolved_from_node(
        b.name.clone(),
        &node,
        input,
        b.page_size.unwrap_or(0),
        super::trust::pinned_clock(),
    );
    evaluate(&resolved, &expect).await
}

async fn fixture_inner(f: &Fixture, target: &Target<'_>) -> CliResult<Option<String>> {
    let input = crate::pipeline_test::fixtures::load_input(std::path::Path::new("."), &f.input)?;
    let clock = match &f.clock {
        Some(s) => crate::commands::run::resolve_run_clock(Some(s))
            .map_err(|e| CliError::Config(format!("fixture '{}': clock: {e}", f.name)))?,
        None => super::trust::pinned_clock(),
    };
    let resolved = match &f.pipeline {
        Some(p) => crate::pipeline_test::runner::ResolvedCase {
            name: f.name.clone(),
            transforms: p.transforms.clone(),
            #[cfg(feature = "quality")]
            quality: p.quality.clone(),
            #[cfg(feature = "contract")]
            contract: p.contract.clone(),
            #[cfg(feature = "masking")]
            masking: p.masking.clone(),
            input,
            page_size: f.page_size,
            clock,
        },
        None => {
            let supplied: SuppliedParams = f.params.clone().into_iter().collect();
            let node = template_row(&supplied, target, &f.name, f.row.as_deref()).await?;
            resolved_from_node(f.name.clone(), &node, input, f.page_size, clock)
        }
    };
    evaluate(&resolved, &f.expect).await
}

/// The materialized template's row a fixture runs.
async fn template_row(
    supplied: &SuppliedParams,
    target: &Target<'_>,
    case: &str,
    row: Option<&str>,
) -> CliResult<crate::expand::ExpandedNode> {
    let body = materialize_body(supplied, target).await?;
    let cfg = crate::config::PipelineConfig::from_text(&body, std::path::Path::new("suite.json"))?;
    let nodes = crate::expand::expand(&crate::partition::offline(&cfg))?;
    pick_row(&nodes, case, row).cloned()
}

/// The same resolved-case shape `faucet test` runs, so the matchers and
/// their semantics are shared rather than reimplemented here.
fn resolved_from_node(
    name: String,
    node: &crate::expand::ExpandedNode,
    input: Vec<Value>,
    page_size: usize,
    clock: chrono::DateTime<chrono::FixedOffset>,
) -> crate::pipeline_test::runner::ResolvedCase {
    crate::pipeline_test::runner::ResolvedCase {
        name,
        transforms: node.transforms.clone(),
        #[cfg(feature = "quality")]
        quality: node.quality.clone(),
        #[cfg(feature = "contract")]
        contract: node.contract.clone(),
        #[cfg(feature = "masking")]
        masking: masking_for_destination(node),
        input,
        page_size,
        clock,
    }
}

/// The row's masking spec narrowed to the rules its destination applies, as
/// a real run compiles it (`compile_for_sink` over the sink template name and
/// kind). A fixture for a named row is evidence of that row's behaviour, so it
/// must not mask with rules scoped to another sink (#1168 R420). `None` when
/// no rule applies, as the run then skips the pass.
#[cfg(feature = "masking")]
fn masking_for_destination(node: &crate::expand::ExpandedNode) -> Option<faucet_core::MaskingSpec> {
    let spec = node.masking.as_ref()?;
    let ids = [node.sink_ref.as_str(), node.sink.kind.as_str()];
    let mut scoped = spec.clone();
    scoped.rules.retain(|r| {
        r.applies_to.is_empty() || r.applies_to.iter().any(|t| ids.contains(&t.as_str()))
    });
    (!scoped.rules.is_empty()).then_some(scoped)
}

async fn evaluate(
    resolved: &crate::pipeline_test::runner::ResolvedCase,
    expect: &crate::pipeline_test::spec::Expectation,
) -> CliResult<Option<String>> {
    let run = crate::pipeline_test::runner::run_case(resolved).await?;
    Ok(crate::pipeline_test::diff::evaluate(expect, &run)
        .first()
        .cloned())
}

/// The row a fixture runs: the one it names, or the only root row.
fn pick_row<'a>(
    nodes: &'a [crate::expand::ExpandedNode],
    case: &str,
    row: Option<&str>,
) -> CliResult<&'a crate::expand::ExpandedNode> {
    if let Some(row) = row {
        return nodes.iter().find(|n| n.id == row).ok_or_else(|| {
            let ids: Vec<&str> = nodes.iter().map(|n| n.id.as_str()).collect();
            CliError::Config(format!(
                "behavioral case '{case}': no row '{row}' (rows: {})",
                ids.join(", ")
            ))
        });
    }
    let roots: Vec<&crate::expand::ExpandedNode> = nodes
        .iter()
        .filter(|n| matches!(n.role, crate::expand::NodeRole::Root))
        .collect();
    match roots.as_slice() {
        [one] => Ok(one),
        [] => Err(CliError::Config(format!(
            "behavioral case '{case}': the materialized config expands to no rows"
        ))),
        many => Err(CliError::Config(format!(
            "behavioral case '{case}': the config has {} rows ({}) — name one with `row:`",
            many.len(),
            many.iter()
                .map(|n| n.id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ))),
    }
}

/// Materialize the template body for one param combination.
async fn materialize_body(supplied: &SuppliedParams, target: &Target<'_>) -> CliResult<String> {
    // A secret param's default is never resolved: an unset one that has a
    // default gets a placeholder (one without stays missing, and fails by
    // name as a real trigger would). A value the case itself names is used,
    // and recorded as `***` (see `redact_secret_params`).
    let mut owned = supplied.clone();
    let defaulted = secret_params_with_default(&effective_document(target, None).await?);
    for (name, p) in declared_params(target).await? {
        if defaulted.contains(&name) && !owned.contains_key(&name) {
            owned.insert(name, p.placeholder());
        }
    }
    let supplied = &owned;
    match target {
        // Materialized without resolving load-time directives, so a secret
        // param's default never resolves and a server can screen the result;
        // the rest then resolve here, as on a `faucet template run`.
        #[cfg(feature = "templates")]
        Target::Registered {
            store,
            id,
            version,
            sink,
            overlay,
        } => {
            let choice = crate::templates::SinkChoice {
                id: sink.map(|(s, _)| s.to_string()),
                version: match sink {
                    Some((_, v)) => crate::serve::history::templates::VersionSelector::Pinned(*v),
                    None => Default::default(),
                },
                overlay: overlay.clone(),
                allow_untested: true,
            };
            let body = crate::templates::materialize_for_run(
                store,
                id,
                *version,
                &choice,
                supplied,
                &BTreeMap::new(),
                crate::templates::Materialize::Persisted,
            )
            .await?
            .body;
            let mut doc: Value = serde_json::from_str(&body)
                .or_else(|_| crate::yaml::from_str(&body))
                .map_err(|e| CliError::Internal(format!("template test: {e}")))?;
            super::trust::screen(&doc)?;
            crate::interpolate::interpolate_value_with_env(&mut doc, &Default::default())?;
            serde_json::to_string(&doc)
                .map_err(|e| CliError::Internal(format!("template test: {e}")))
        }
        Target::Document { .. } => {
            let mut doc = effective_document(target, Some(supplied)).await?;
            neutralize_secret_defaults(&mut doc);
            super::trust::screen(&doc)?;
            // The env/file/secret pass a local materialization runs first (CLI-121).
            crate::interpolate::interpolate_value_with_env(&mut doc, &Default::default())?;
            crate::params::bind_document(&mut doc, supplied, crate::params::BindMode::Strict)?;
            if let Some(map) = doc.as_object_mut() {
                map.remove("params");
                map.remove("tests");
            }
            serde_json::to_string(&doc)
                .map_err(|e| CliError::Internal(format!("template test: {e}")))
        }
        #[cfg(not(feature = "templates"))]
        Target::Never(n, _) => match *n {},
    }
}

/// Drop the default of every `secret: true` param (and mark it required), so
/// a test never resolves one: the run supplies a placeholder instead.
/// The secret params a document declares with a `default:`.
fn secret_params_with_default(doc: &Value) -> std::collections::BTreeSet<String> {
    doc.get("params")
        .and_then(Value::as_object)
        .map(|params| {
            params
                .iter()
                .filter(|(_, spec)| {
                    spec.get("secret").and_then(Value::as_bool) == Some(true)
                        && spec.get("default").is_some()
                })
                .map(|(name, _)| name.clone())
                .collect()
        })
        .unwrap_or_default()
}

fn neutralize_secret_defaults(doc: &mut Value) {
    let Some(params) = doc.get_mut("params").and_then(Value::as_object_mut) else {
        return;
    };
    for spec in params.values_mut() {
        if let Some(obj) = spec.as_object_mut()
            && obj.get("secret").and_then(Value::as_bool) == Some(true)
            && obj.remove("default").is_some()
        {
            obj.insert("required".into(), Value::Bool(true));
        }
    }
}

/// Accept the same `input:` shapes `faucet test` does — an inline array or a
/// path — by round-tripping through its own spec type.
fn parse_input(v: &Value) -> CliResult<crate::pipeline_test::spec::InputSpec> {
    serde_json::from_value(v.clone())
        .map_err(|e| CliError::Config(format!("behavioral case `input`: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_matches_exactly_or_by_glob() {
        assert!(name_matches("auto:defaults", None));
        assert!(name_matches("auto:defaults", Some("auto:defaults")));
        assert!(!name_matches("auto:defaults", Some("auto:missing")));
        assert!(name_matches("auto:missing-tenant", Some("auto:*")));
        assert!(name_matches("sink=jsonl,object=A", Some("*object=A")));
        assert!(name_matches("sink=jsonl,object=A", Some("sink=*,object=A")));
        assert!(name_matches("abxb", Some("a*b")));
        assert!(name_matches("auto:region=eu-west=eu", Some("auto:*=eu")));
        assert!(!name_matches("auto:region=eu-west", Some("auto:*=eu")));
        assert!(!name_matches("ab", Some("ab*b")));
        assert!(name_matches("abb", Some("ab*b")));
        assert!(name_matches("a-x-y-b", Some("a*x*b")));
        assert!(!name_matches("a-y-b", Some("a*x*b")));
        assert!(!name_matches("sink=bigquery", Some("sink=jsonl*")));
    }

    /// A row's fixture masks with the rules its own destination applies,
    /// not every rule of the spec (#1168 R420).
    #[cfg(feature = "masking")]
    #[test]
    fn a_row_fixture_masks_with_its_destination_rules() {
        let cfg = crate::config::PipelineConfig::from_text(
            r#"version: 1
name: m
pipeline:
  sources:
    rows: { type: csv, config: { path: in.csv } }
  sinks:
    files: { type: jsonl, config: { path: out.jsonl } }
    other: { type: jsonl, config: { path: other.jsonl } }
  masking:
    rules:
      - { name: everywhere, match: { fields: [ssn] }, action: { type: redact } }
      - { name: only-files, match: { fields: [email] }, action: { type: redact }, applies_to: [files] }
      - { name: only-other, match: { fields: [phone] }, action: { type: redact }, applies_to: [other] }
matrix:
  - id: a
    source: { ref: rows }
    sink: { ref: files }
"#,
            std::path::Path::new("m.yaml"),
        )
        .unwrap();
        let nodes = crate::expand::expand(&cfg).unwrap();
        let scoped = masking_for_destination(&nodes[0]).expect("rules apply");
        let names: Vec<Option<&str>> = scoped.rules.iter().map(|r| r.name.as_deref()).collect();
        assert_eq!(names, [Some("everywhere"), Some("only-files")]);

        let mut node = nodes[0].clone();
        node.masking
            .as_mut()
            .unwrap()
            .rules
            .retain(|r| r.name.as_deref() == Some("only-other"));
        assert!(masking_for_destination(&node).is_none());
    }

    /// A case the run's budget ran out on before its first attempt reports
    /// zero attempts (#1168 R422).
    #[tokio::test]
    async fn a_case_the_budget_never_started_reports_zero_attempts() {
        let limits = crate::template_tests::trust::TestLimits {
            run_budget: std::time::Duration::ZERO,
            ..crate::template_tests::trust::limits()
        };
        let (failure, attempts) =
            with_run_limits(limits, async { attempt(2, || async { Ok(None) }).await }).await;
        assert_eq!(attempts, 0);
        assert!(failure.unwrap().contains("time budget ran out"));
        let (failure, attempts) = attempt(0, || async { Ok(None) }).await;
        assert_eq!((failure, attempts), (None, 1));
    }

    #[test]
    fn a_bare_prefix_is_not_a_prefix_match() {
        // Without this, `--filter auto` would silently run every auto case
        // when the author meant one named `auto`.
        assert!(!name_matches("auto:defaults", Some("auto")));
    }

    // ── the runner against a document target ──────────────────────────────
    //
    // `Target::Document` needs no registry, so the whole materialize → expand
    // → compile path is exercised here with nothing but a config string.

    /// A template with one required param, one defaulted, and one closed set.
    fn template() -> String {
        r#"version: 1
name: suite-fixture
params:
  tenant:
    type: string
    required: true
  region:
    type: string
    default: us
    values: [us, eu]
  page_size:
    type: int
    default: 100
pipeline:
  source:
    type: rest
    config:
      base_url: "https://${param.region}.example.com"
      path: "/t/${param.tenant}"
  sink:
    type: jsonl
    config:
      path: "./out/${param.tenant}.jsonl"
"#
        .to_string()
    }

    fn doc() -> Target<'static> {
        Target::Document {
            body: template(),
            sink_body: None,
            overlay: None,
        }
    }

    fn suite_from(yaml: &str) -> SuiteFile {
        SuiteFile::parse(yaml).expect("suite parses")
    }

    #[tokio::test]
    async fn an_explicit_case_that_materializes_cleanly_passes() {
        let file = suite_from(
            r#"
version: 1
template: ignored-for-document-targets
suite:
  cases:
    - name: eu
      params: { tenant: acme, region: eu }
"#,
        );
        let out = run(&file, doc(), None).await.expect("runs");
        assert_eq!(out.passed(), 1, "{:?}", out.cases);
        assert_eq!(out.failed(), 0);
        assert_eq!(out.cases[0].origin, "explicit");
        assert!(out.cases[0].failure.is_none());
    }

    #[tokio::test]
    async fn a_value_outside_the_closed_set_fails_the_case() {
        let file = suite_from(
            r#"
version: 1
template: t
suite:
  cases:
    - name: bad-region
      params: { tenant: acme, region: antarctica }
"#,
        );
        let out = run(&file, doc(), None).await.expect("runs");
        assert_eq!(out.failed(), 1);
        let msg = out.cases[0].failure.as_deref().unwrap_or_default();
        assert!(msg.contains("region"), "{msg}");
    }

    #[tokio::test]
    async fn a_negative_case_passes_when_the_error_matches_and_fails_when_it_does_not() {
        let file = suite_from(
            r#"
version: 1
template: t
suite:
  cases:
    - name: names-the-param
      params: { tenant: acme, region: antarctica }
      expect: { error: region }
    - name: names-the-wrong-thing
      params: { tenant: acme, region: antarctica }
      expect: { error: "some unrelated phrase" }
"#,
        );
        let out = run(&file, doc(), None).await.expect("runs");
        assert!(out.cases[0].passed, "{:?}", out.cases[0]);
        assert!(!out.cases[1].passed, "a wrong `error:` must not pass");
        let msg = out.cases[1].failure.as_deref().unwrap_or_default();
        assert!(msg.contains("did not mention"), "{msg}");
    }

    /// The direction that matters most: a negative case going green means the
    /// guard it pins is gone.
    #[tokio::test]
    async fn a_case_expected_to_fail_that_succeeds_is_reported() {
        let file = suite_from(
            r#"
version: 1
template: t
suite:
  cases:
    - name: should-have-failed
      params: { tenant: acme }
      expect: { valid: false }
"#,
        );
        let out = run(&file, doc(), None).await.expect("runs");
        assert_eq!(out.failed(), 1);
        let msg = out.cases[0].failure.as_deref().unwrap_or_default();
        assert!(msg.contains("expected this combination to fail"), "{msg}");
    }

    /// A missing required param is a materialize failure, not a panic.
    #[tokio::test]
    async fn omitting_a_required_param_fails_the_case_naming_it() {
        let file = suite_from(
            r#"
version: 1
template: t
suite:
  cases:
    - name: no-tenant
      params: { region: eu }
"#,
        );
        let out = run(&file, doc(), None).await.expect("runs");
        assert_eq!(out.failed(), 1);
        assert!(
            out.cases[0]
                .failure
                .as_deref()
                .unwrap_or_default()
                .contains("tenant"),
            "{:?}",
            out.cases[0].failure
        );
    }

    #[tokio::test]
    async fn auto_cases_are_derived_from_the_templates_own_params() {
        let file = suite_from(
            r#"
version: 1
template: t
suite:
  auto:
    enum_coverage: true
    required_omitted: true
    defaults_baseline: true
"#,
        );
        let out = run(&file, doc(), None).await.expect("runs");
        let names: Vec<&str> = out.cases.iter().map(|c| c.name.as_str()).collect();
        assert!(names.contains(&"auto:defaults"), "{names:?}");
        assert!(names.contains(&"auto:region=us"), "{names:?}");
        assert!(names.contains(&"auto:region=eu"), "{names:?}");
        assert!(names.contains(&"auto:missing-tenant"), "{names:?}");
        assert_eq!(out.failed(), 0, "{:?}", out.cases);
        assert!(out.cases.iter().all(|c| c.origin == "auto"));
    }

    #[tokio::test]
    async fn combine_sweeps_the_axes_and_fills_the_required_params() {
        let file = suite_from(
            r#"
version: 1
template: t
suite:
  combine:
    params:
      region: [us, eu]
      page_size: [1, 50]
"#,
        );
        let out = run(&file, doc(), None).await.expect("runs");
        assert_eq!(out.cases.len(), 4, "2 x 2");
        assert_eq!(out.failed(), 0, "{:?}", out.cases);
        assert!(out.cases.iter().all(|c| c.origin == "combine"));
    }

    #[tokio::test]
    async fn the_filter_selects_a_subset_by_glob() {
        let file = suite_from(
            r#"
version: 1
template: t
suite:
  cases:
    - name: keep-me
      params: { tenant: a }
    - name: drop-me
      params: { tenant: b }
"#,
        );
        let out = run(&file, doc(), Some("keep-*")).await.expect("runs");
        assert_eq!(out.cases.len(), 1);
        assert_eq!(out.cases[0].name, "keep-me");
    }

    /// The behavioural tier runs fixture records through the real pipeline and
    /// reports a mismatch as a case failure rather than an error.
    #[tokio::test]
    async fn a_behavioural_case_runs_fixtures_and_reports_a_mismatch() {
        let file = suite_from(
            r#"
version: 1
template: t
suite:
  behavioral:
    - name: counts-the-rows
      params: { tenant: acme }
      input: [{ "id": "1" }, { "id": "2" }]
      expect: { records_written: 2 }
    - name: wrong-count
      params: { tenant: acme }
      input: [{ "id": "1" }]
      expect: { records_written: 99 }
"#,
        );
        let out = run(&file, doc(), None).await.expect("runs");
        assert_eq!(out.cases.len(), 2);
        assert!(out.cases[0].passed, "{:?}", out.cases[0].failure);
        assert_eq!(out.cases[0].origin, "behavioral");
        assert!(!out.cases[1].passed, "a wrong expectation must fail");
    }

    /// A config with several rows needs `row:`; the named row's transforms
    /// are what runs (#789 CLI-69), and a fixture path resolves against the
    /// suite file's directory (#789 CLI-120).
    #[tokio::test]
    async fn a_behavioural_case_runs_the_row_it_names_with_suite_relative_fixtures() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("in.jsonl"), "{\"id\": \"1\", \"x\": 1}\n").unwrap();
        let body = r#"
version: 1
name: multi
pipeline:
  source: { type: csv, config: { path: in.csv } }
  sink: { type: jsonl, config: { path: out.jsonl } }
matrix:
  - id: first
    sink: { config: { path: first.jsonl } }
    transforms: [{ type: drop, config: { fields: [x] } }]
  - id: second
    sink: { config: { path: second.jsonl } }
"#
        .to_string();
        let target = || Target::Document {
            body: body.clone(),
            sink_body: None,
            overlay: None,
        };
        let suite_path = dir.path().join("suite.yaml");
        std::fs::write(
            &suite_path,
            r#"
version: 1
template: t
suite:
  behavioral:
    - name: unnamed
      input: in.jsonl
      expect: { records_written: 1 }
    - name: keeps-x
      row: second
      input: in.jsonl
      expect: { records: [{ "id": "1", "x": 1 }] }
    - name: drops-x
      row: first
      input: in.jsonl
      expect: { records: [{ "id": "1" }] }
    - name: no-such-row
      row: third
      input: in.jsonl
      expect: { records_written: 1 }
"#,
        )
        .unwrap();
        let file = SuiteFile::from_path(&suite_path).unwrap();
        let out = run(&file, target(), None).await.expect("runs");
        let by = |n: &str| out.cases.iter().find(|c| c.name == n).unwrap();
        let unnamed = by("unnamed").failure.clone().unwrap_or_default();
        assert!(unnamed.contains("name one with `row:`"), "{unnamed}");
        assert!(by("keeps-x").passed, "{:?}", by("keeps-x").failure);
        assert!(by("drops-x").passed, "{:?}", by("drops-x").failure);
        let missing = by("no-such-row").failure.clone().unwrap_or_default();
        assert!(missing.contains("no row 'third'"), "{missing}");
    }

    #[tokio::test]
    async fn a_malformed_behavioural_expectation_fails_the_case_not_the_run() {
        let file = suite_from(
            r#"
version: 1
template: t
suite:
  behavioral:
    - name: bad-expect
      params: { tenant: acme }
      input: []
      expect: { not_a_real_key: 1 }
"#,
        );
        let out = run(&file, doc(), None)
            .await
            .expect("the run itself survives");
        assert_eq!(out.failed(), 1);
        assert!(out.cases[0].failure.is_some());
    }

    /// A template that is not parseable is a run-level error, not a silent
    /// zero-case pass.
    #[tokio::test]
    async fn an_unparseable_template_is_an_error() {
        let file = suite_from(
            r#"
version: 1
template: t
suite:
  cases:
    - name: a
      params: {}
"#,
        );
        let target = Target::Document {
            body: "this: is: not: valid: yaml:
"
            .into(),
            sink_body: None,
            overlay: None,
        };
        assert!(run(&file, target, None).await.is_err());
    }

    /// A behavioral case whose `expect` asserts nothing fails when it runs,
    /// not only when its file loads: a suite assembled in code skips the
    /// load check (#1168 R418).
    #[tokio::test]
    async fn a_behavioral_case_with_an_empty_expect_fails_when_run() {
        let b: Behavioral = serde_json::from_value(serde_json::json!({
            "name": "empty",
            "params": {"tenant": "acme"},
            "input": [{"id": 1}],
            "expect": {}
        }))
        .unwrap();
        let out = run_behavioral_case(&b, &doc(), None).await;
        assert!(!out.passed);
        let why = out.failure.unwrap_or_default();
        assert!(why.contains("`expect` must set at least one"), "{why}");
    }

    // ── the registry target ───────────────────────────────────────────────

    /// Register the same fixture into an in-process store so the
    /// `Target::Registered` path — version resolution and the registry read —
    /// is exercised without a database.
    #[cfg(feature = "templates")]
    async fn registered() -> crate::templates::TemplateStore {
        let store = crate::templates::resolve_store_url("memory")
            .await
            .expect("memory store");
        crate::templates::register(
            &store,
            crate::templates::RegisterRequest {
                id: Some("suite-fixture".into()),
                body: crate::templates::bundle::smoke(&template()),
                format: crate::serve::load::ConfigFormat::Yaml,
                description: None,
                tags: Vec::new(),
                launch: true,
                created_by: None,
            },
        )
        .await
        .expect("register");
        store
    }

    #[cfg(feature = "templates")]
    #[tokio::test]
    async fn a_registered_template_resolves_and_runs() {
        let store = registered().await;
        let version = resolve_target_version(&store, "suite-fixture", None)
            .await
            .expect("stable resolves after a launch");
        assert_eq!(version, 1);

        let file = suite_from(
            r#"
version: 1
template: suite-fixture
suite:
  cases:
    - name: eu
      params: { tenant: acme, region: eu }
"#,
        );
        let out = run(
            &file,
            Target::Registered {
                store: &store,
                id: "suite-fixture",
                version,
                sink: None,
                overlay: None,
            },
            None,
        )
        .await
        .expect("runs");
        assert_eq!(out.passed(), 1, "{:?}", out.cases);
    }

    #[cfg(feature = "templates")]
    #[tokio::test]
    async fn an_explicit_selector_is_honoured() {
        let store = registered().await;
        assert_eq!(
            resolve_target_version(&store, "suite-fixture", Some("1"))
                .await
                .expect("pinned"),
            1
        );
        assert_eq!(
            resolve_target_version(&store, "suite-fixture", Some("newest"))
                .await
                .expect("channel"),
            1
        );
        assert!(
            resolve_target_version(&store, "suite-fixture", Some("latest"))
                .await
                .is_err(),
            "`latest` is deliberately not a channel"
        );
    }

    #[cfg(feature = "templates")]
    #[tokio::test]
    async fn an_unknown_registered_template_is_an_error() {
        let store = registered().await;
        let file = suite_from(
            "version: 1\ntemplate: nope\nsuite:\n  cases:\n    - name: a\n      params: {}\n",
        );
        let err = run(
            &file,
            Target::Registered {
                store: &store,
                id: "nope",
                version: 1,
                sink: None,
                overlay: None,
            },
            None,
        )
        .await
        .expect_err("unknown id");
        assert!(err.to_string().contains("nope"), "{err}");
    }

    // ── source × sink suites ────────────────────────────────────────────────

    fn hub_pair(dir: &std::path::Path) -> (String, String) {
        std::fs::write(dir.join("orders.csv"), "id,total\n1,10\n").unwrap();
        let source = format!(
            "kind: source-template\nname: acme-exports\ndescription: Acme exports\nparams:\n  data_dir: {{ type: string, default: {} }}\n  region: {{ type: string, values: [eu, us], default: eu }}\nsource:\n  type: csv\n  config:\n    path: \"${{param.data_dir}}/orders.csv\"\nstreams:\n  - {{ name: orders, primary_keys: [id], write: [overwrite, upsert] }}\n",
            dir.display()
        );
        let sink = "kind: sink-template\nname: local-jsonl\ndescription: Local files\nparams:\n  out_dir: { type: string, required: true }\nsink:\n  type: jsonl\n  config: { append: false }\nper_stream:\n  path: \"${param.out_dir}/${source}/${stream}.jsonl\"\nwrite_mode_aliases: { overwrite: append }\n".to_string();
        (source, sink)
    }

    #[tokio::test]
    async fn a_source_template_file_composes_with_a_sink_file() {
        let dir = tempfile::tempdir().unwrap();
        let (source, sink) = hub_pair(dir.path());
        // The composed param surface is the union: `out_dir` comes from the sink.
        let file = suite_from(
            r#"
version: 1
template: acme-exports
suite:
  cases:
    - name: eu
      params: { region: eu, out_dir: ./out }
    - name: missing-sink-param
      params: { region: eu }
      expect: { error: "out_dir" }
"#,
        );
        let out = run(
            &file,
            Target::Document {
                body: source.clone(),
                sink_body: Some(sink.clone()),
                overlay: None,
            },
            None,
        )
        .await
        .expect("runs");
        assert_eq!(out.passed(), 2, "{:?}", out.cases);

        // Without a sink the file is not testable, and the message says which key to set.
        let err = run(
            &file,
            Target::Document {
                body: source,
                sink_body: None,
                overlay: None,
            },
            None,
        )
        .await
        .expect_err("needs a sink")
        .to_string();
        assert!(err.contains("`sink:`"), "{err}");

        // A sink template has no streams to test.
        let err = run(
            &file,
            Target::Document {
                body: sink,
                sink_body: None,
                overlay: None,
            },
            None,
        )
        .await
        .expect_err("sink alone")
        .to_string();
        assert!(err.contains("no streams"), "{err}");
    }

    #[cfg(feature = "templates")]
    #[tokio::test]
    async fn suites_apply_a_deployment_overlay_to_the_composition() {
        // #679: the overlay's params join the swept surface, and its blocks
        // land on every case's document.
        let dir = tempfile::tempdir().unwrap();
        let (source, sink) = hub_pair(dir.path());
        let overlay = serde_json::json!({
            "kind": "deployment", "name": "ops",
            "params": { "state_dir": { "type": "string", "required": true } },
            "state": { "type": "file", "config": { "path": "${param.state_dir}" } }
        });
        let file = suite_from(
            r#"
version: 1
template: acme-exports
suite:
  cases:
    - name: with-state
      params: { region: eu, out_dir: ./out, state_dir: ./state }
    - name: missing-overlay-param
      params: { region: eu, out_dir: ./out }
      expect: { error: "state_dir" }
"#,
        );
        let out = run(
            &file,
            Target::Document {
                body: source.clone(),
                sink_body: Some(sink.clone()),
                overlay: Some(overlay),
            },
            None,
        )
        .await
        .expect("runs");
        assert_eq!(out.passed(), 2, "{:?}", out.cases);

        // Registered: source, sink and overlay all come from the store.
        let store = crate::templates::resolve_store_url("memory").await.unwrap();
        for body in [
            source,
            sink,
            "kind: deployment\nname: ops\nstate: { type: memory }\n".to_string(),
        ] {
            crate::templates::register(
                &store,
                crate::templates::RegisterRequest {
                    id: None,
                    body: crate::templates::bundle::smoke(&body),
                    format: crate::serve::load::ConfigFormat::Yaml,
                    description: None,
                    tags: Vec::new(),
                    launch: false,
                    created_by: None,
                },
            )
            .await
            .expect("register");
        }
        let file = suite_from(
            "version: 1\ntemplate: acme-exports\nsink: local-jsonl\noverlay: ops\nsuite:\n  cases:\n    - name: eu\n      params: { region: eu, out_dir: ./out }\n",
        );
        assert_eq!(file.overlay.as_deref(), Some("ops"));
        let registered = || Target::Registered {
            store: &store,
            id: "acme-exports",
            version: 1,
            sink: Some(("local-jsonl", 1)),
            overlay: Some(crate::templates::OverlayChoice::Registered {
                id: "ops".into(),
                version: crate::serve::history::templates::VersionSelector::newest(),
            }),
        };
        let out = run(&file, registered(), None).await.expect("runs");
        assert_eq!(out.failed(), 0, "{:?}", out.cases);
        // A deployment is not a suite target of its own.
        let err = run(
            &file,
            Target::Registered {
                store: &store,
                id: "ops",
                version: 1,
                sink: None,
                overlay: None,
            },
            None,
        )
        .await
        .expect_err("deployment as a target")
        .to_string();
        assert!(err.contains("deployment overlay"), "{err}");
    }

    #[cfg(feature = "templates")]
    #[tokio::test]
    async fn a_registered_source_template_composes_with_a_registered_sink() {
        let dir = tempfile::tempdir().unwrap();
        let (source, sink) = hub_pair(dir.path());
        let store = crate::templates::resolve_store_url("memory").await.unwrap();
        for body in [source, sink] {
            crate::templates::register(
                &store,
                crate::templates::RegisterRequest {
                    id: None,
                    body: crate::templates::bundle::smoke(&body),
                    format: crate::serve::load::ConfigFormat::Yaml,
                    description: None,
                    tags: Vec::new(),
                    launch: false,
                    created_by: None,
                },
            )
            .await
            .expect("register");
        }
        let file = suite_from(
            r#"
version: 1
template: acme-exports
sink: local-jsonl
suite:
  auto: { enum_coverage: true }
  cases:
    - name: eu
      params: { region: eu, out_dir: ./out }
"#,
        );
        let out = run(
            &file,
            Target::Registered {
                store: &store,
                id: "acme-exports",
                version: 1,
                sink: Some(("local-jsonl", 1)),
                overlay: None,
            },
            None,
        )
        .await
        .expect("runs");
        // auto enum coverage fills `out_dir` (required, from the sink) with a placeholder.
        assert!(out.passed() >= 1, "{:?}", out.cases);
        assert_eq!(out.failed(), 0, "{:?}", out.cases);

        let err = run(
            &file,
            Target::Registered {
                store: &store,
                id: "acme-exports",
                version: 1,
                sink: None,
                overlay: None,
            },
            None,
        )
        .await
        .expect_err("needs a sink")
        .to_string();
        assert!(err.contains("`sink:`"), "{err}");

        let err = run(
            &file,
            Target::Registered {
                store: &store,
                id: "local-jsonl",
                version: 1,
                sink: None,
                overlay: None,
            },
            None,
        )
        .await
        .expect_err("sink alone")
        .to_string();
        assert!(err.contains("no streams"), "{err}");
    }

    #[test]
    fn a_secret_params_value_is_recorded_redacted() {
        let mut params = crate::params::ParamsSpec::new();
        for (name, secret) in [("token", true), ("region", false)] {
            params.insert(
                name.into(),
                serde_json::from_value(serde_json::json!({ "type": "string", "secret": secret }))
                    .unwrap(),
            );
        }
        let mut outcome = SuiteOutcome {
            cases: vec![CaseOutcome {
                name: "c".into(),
                origin: "explicit",
                params: [
                    ("token".to_string(), Value::from("hunter2-runner")),
                    ("region".to_string(), Value::from("eu")),
                ]
                .into(),
                passed: false,
                failure: Some("bad token hunter2-runner".into()),
                attempts: 1,
                duration_ms: 0,
            }],
        };
        redact_secret_params(&mut outcome, &params);
        let c = &outcome.cases[0];
        assert_eq!(c.params["token"], Value::from("***"));
        assert_eq!(c.params["region"], Value::from("eu"));
        assert!(!c.failure.as_deref().unwrap().contains("hunter2-runner"));
    }

    #[test]
    fn outcome_counts_split_passed_and_failed() {
        let outcome = SuiteOutcome {
            cases: vec![
                CaseOutcome {
                    name: "a".into(),
                    origin: "explicit",
                    params: BTreeMap::new(),
                    passed: true,
                    failure: None,
                    attempts: 1,
                    duration_ms: 0,
                },
                CaseOutcome {
                    name: "b".into(),
                    origin: "auto",
                    params: BTreeMap::new(),
                    passed: false,
                    failure: Some("nope".into()),
                    attempts: 1,
                    duration_ms: 0,
                },
            ],
        };
        assert_eq!(outcome.passed(), 1);
        assert_eq!(outcome.failed(), 1);
    }
}
