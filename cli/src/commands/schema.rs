//! `faucet schema` — print the JSON Schema for a connector's config.

use crate::cli::{SchemaArgs, SchemaTarget};
use crate::error::{CliError, CliResult};
use crate::registry::{sink_schema, source_schema};
use crate::transforms::transform_schema;

/// Every valid `faucet schema <target>` keyword compiled into this binary, in a
/// stable order. Feature-gated targets appear only when their feature is on, so
/// the listing matches what this build can actually emit. `source`, `sink`,
/// `transform` and `state` additionally take a NAME argument; [`all_targets`]
/// lists each of those by name.
pub fn schema_targets() -> Vec<&'static str> {
    let mut targets = vec![
        "config",
        "source",
        "sink",
        "transform",
        "dlq",
        "usage",
        "budget",
        "mirror",
        "backfill",
        "partition",
        "execution",
        "resilience",
        "sla",
        "profiling",
        "verify",
        "rollback",
    ];
    #[cfg(feature = "quality")]
    targets.push("quality");
    #[cfg(feature = "contract")]
    targets.push("contract");
    #[cfg(feature = "policy")]
    targets.push("policy");
    #[cfg(feature = "masking")]
    targets.push("masking");
    targets.push("test");
    targets.push("source-template");
    targets.push("sink-template");
    targets.push("deployment");
    targets.push("template-tests");
    targets.push("test-suite");
    #[cfg(feature = "templates")]
    targets.push("template-test");
    #[cfg(feature = "templates-sync")]
    targets.push("templates-sync");
    targets.push("secrets");
    #[cfg(feature = "schedule")]
    targets.push("schedule");
    #[cfg(feature = "lineage")]
    targets.push("lineage");
    #[cfg(feature = "triggers")]
    targets.push("triggers");
    #[cfg(all(feature = "schedule", feature = "templates"))]
    targets.push("schedules");
    #[cfg(feature = "feeds")]
    targets.push("feed");
    #[cfg(feature = "feeds")]
    targets.push("feeds");
    #[cfg(feature = "notify")]
    targets.push("notifications");
    #[cfg(feature = "catalog")]
    targets.push("catalog");
    #[cfg(feature = "catalog")]
    targets.push("local-outputs");
    targets.push("params");
    targets.push("state");
    targets.push("delivery");
    targets.push("schema");
    targets
}

/// Which kind of thing a schema target describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum TargetClass {
    /// The composed schema of a whole config document.
    Config,
    /// A source connector's `config`.
    Source,
    /// A sink connector's `config`.
    Sink,
    /// A transform's inline config.
    Transform,
    /// A state store's `config`.
    State,
    /// A config block or a file `faucet` reads.
    Block,
    /// A grammar reference that is not a JSON Schema.
    Grammar,
}

impl TargetClass {
    /// The class name, as `faucet schema --list --json` prints it.
    pub fn as_str(self) -> &'static str {
        match self {
            TargetClass::Config => "config",
            TargetClass::Source => "source",
            TargetClass::Sink => "sink",
            TargetClass::Transform => "transform",
            TargetClass::State => "state",
            TargetClass::Block => "block",
            TargetClass::Grammar => "grammar",
        }
    }
}

/// One concrete `faucet schema` target: a class and, inside it, a name.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SchemaTargetId {
    pub class: TargetClass,
    pub name: String,
}

impl SchemaTargetId {
    pub fn new(class: TargetClass, name: impl Into<String>) -> Self {
        SchemaTargetId {
            class,
            name: name.into(),
        }
    }

    /// The arguments that select it: `source rest`, `state file`, `sla`.
    pub fn target(&self) -> String {
        match self.class {
            TargetClass::Source
            | TargetClass::Sink
            | TargetClass::Transform
            | TargetClass::State => format!("{} {}", self.class.as_str(), self.name),
            TargetClass::Config | TargetClass::Block | TargetClass::Grammar => self.name.clone(),
        }
    }

    /// A stable id: `source:rest`, `block:sla`.
    pub fn id(&self) -> String {
        format!("{}:{}", self.class.as_str(), self.name)
    }
}

const PARAMETRISED: &[&str] = &["source", "sink", "transform", "state"];
const CONFIG_TARGET: &str = "config";
const GRAMMAR_TARGETS: &[&str] = &["secrets"];

/// Every concrete schema target compiled into this binary: the composed
/// config, each source, sink, transform and state store, each block, and the
/// grammar references. The one enumeration `faucet schema`, the quality gate
/// and the per-target snapshots share.
pub fn all_targets() -> Vec<SchemaTargetId> {
    let named = |class, names: Vec<&'static str>| {
        names
            .into_iter()
            .map(move |n| SchemaTargetId::new(class, n))
    };
    let mut out = vec![SchemaTargetId::new(TargetClass::Config, CONFIG_TARGET)];
    out.extend(named(TargetClass::Source, crate::registry::source_kinds()));
    out.extend(named(TargetClass::Sink, crate::registry::sink_kinds()));
    out.extend(named(
        TargetClass::Transform,
        crate::transforms::available_transforms(),
    ));
    out.extend(named(
        TargetClass::State,
        crate::state::available_state_kinds(),
    ));
    let keywords = schema_targets();
    let is_block =
        |t: &&str| *t != CONFIG_TARGET && !PARAMETRISED.contains(t) && !GRAMMAR_TARGETS.contains(t);
    out.extend(named(
        TargetClass::Block,
        keywords.iter().copied().filter(is_block).collect(),
    ));
    out.extend(named(
        TargetClass::Grammar,
        keywords
            .into_iter()
            .filter(|t| GRAMMAR_TARGETS.contains(t))
            .collect(),
    ));
    out
}

/// The schema one target emits. An unknown or uncompiled name is an error.
pub fn target_schema(id: &SchemaTargetId) -> CliResult<serde_json::Value> {
    let unknown = || {
        CliError::Config(format!(
            "no schema target `{}` is compiled into this binary (see `faucet schema --list`)",
            id.target()
        ))
    };
    match id.class {
        TargetClass::Config if id.name == CONFIG_TARGET => {
            Ok(crate::schema_compose::config_schema())
        }
        TargetClass::Source => source_schema(&id.name),
        TargetClass::Sink => sink_schema(&id.name),
        TargetClass::Transform => transform_schema(&id.name),
        TargetClass::State => crate::state::state_store_schema(&id.name).ok_or_else(unknown),
        TargetClass::Block => block_target_schema(&id.name).ok_or_else(unknown),
        TargetClass::Grammar if id.name == "secrets" => Ok(secrets_grammar()),
        TargetClass::Config | TargetClass::Grammar => Err(unknown()),
    }
}

fn schema_of<T: faucet_core::JsonSchema>() -> serde_json::Value {
    faucet_core::schema_for!(T).to_value()
}

fn block_target_schema(name: &str) -> Option<serde_json::Value> {
    Some(match name {
        "dlq" => schema_of::<crate::config::DlqSpec>(),
        "delivery" => schema_of::<faucet_core::DeliveryMode>(),
        "schema" => schema_of::<faucet_core::SchemaDriftSpec>(),
        "usage" => schema_of::<crate::usage::UsageSpec>(),
        "budget" => schema_of::<faucet_core::BudgetSpec>(),
        "mirror" => schema_of::<crate::replication::spec::ReplicationSpec>(),
        "backfill" => schema_of::<crate::backfill::BackfillSpec>(),
        "partition" => schema_of::<crate::partition::PartitionSpec>(),
        "execution" => schema_of::<crate::config::ExecutionSpec>(),
        "resilience" => schema_of::<crate::config::ResilienceSpec>(),
        "sla" => schema_of::<crate::sla::SlaSpec>(),
        "profiling" => schema_of::<faucet_core::ProfilingSpec>(),
        "verify" => schema_of::<crate::verify::VerifySpec>(),
        "rollback" => schema_of::<crate::rollback::RollbackSpec>(),
        #[cfg(feature = "quality")]
        "quality" => schema_of::<faucet_core::QualitySpec>(),
        #[cfg(feature = "contract")]
        "contract" => schema_of::<faucet_core::ContractSpec>(),
        #[cfg(feature = "policy")]
        "policy" => schema_of::<faucet_core::PolicySpec>(),
        #[cfg(feature = "masking")]
        "masking" => schema_of::<faucet_core::MaskingSpec>(),
        "test" => schema_of::<crate::pipeline_test::spec::TestSpecFile>(),
        "source-template" => schema_of::<crate::hub::spec::SourceTemplate>(),
        "sink-template" => schema_of::<crate::hub::spec::SinkTemplate>(),
        "deployment" => schema_of::<crate::hub::spec::DeploymentTemplate>(),
        "template-tests" => schema_of::<crate::template_tests::TestBundle>(),
        "test-suite" => schema_of::<crate::template_tests::TestSuiteTemplate>(),
        #[cfg(feature = "templates")]
        "template-test" => schema_of::<crate::templates::suite::spec::SuiteFile>(),
        #[cfg(feature = "templates-sync")]
        "templates-sync" => schema_of::<crate::templates::sync::spec::SyncFile>(),
        #[cfg(feature = "schedule")]
        "schedule" => schema_of::<crate::schedule::spec::ScheduleSpec>(),
        #[cfg(feature = "lineage")]
        "lineage" => lineage_schema(),
        #[cfg(feature = "triggers")]
        "triggers" => schema_of::<crate::serve::triggers::spec::TriggersFile>(),
        #[cfg(all(feature = "schedule", feature = "templates"))]
        "schedules" => schema_of::<crate::serve::schedules::SchedulesFile>(),
        #[cfg(feature = "feeds")]
        "feed" => schema_of::<crate::serve::history::feeds::FeedSpec>(),
        #[cfg(feature = "feeds")]
        "feeds" => schema_of::<crate::serve::feeds::spec::FeedsFile>(),
        #[cfg(feature = "notify")]
        "notifications" => schema_of::<crate::notify::NotificationSpec>(),
        #[cfg(feature = "catalog")]
        "catalog" => schema_of::<crate::catalog::CatalogSpec>(),
        #[cfg(feature = "catalog")]
        "local-outputs" => schema_of::<crate::local_outputs::LocalOutputsSpec>(),
        "params" => schema_of::<crate::params::ParamSpec>(),
        _ => return None,
    })
}

fn secrets_grammar() -> serde_json::Value {
    serde_json::json!({
        "title": "Secrets-manager interpolation grammar",
        "schemes": {
            "vault":    { "syntax": "${vault:<path>[#field]}", "auth": ["VAULT_ADDR", "VAULT_TOKEN", "VAULT_NAMESPACE (optional)"] },
            "aws-sm":   { "syntax": "${aws-sm:<name-or-ARN>[#field]}", "auth": ["aws-config default credential chain"] },
            "gcp-sm":   { "syntax": "${gcp-sm:projects/<p>/secrets/<s>/versions/<v>}", "auth": ["Application Default Credentials"] },
            "azure-kv": { "syntax": "${azure-kv:<vault>/<secret>[/<version>]}", "auth": ["AZURE_* env / managed identity / az login"] }
        },
        "notes": [
            "#field parses the secret as JSON and extracts one key (vault, aws-sm).",
            "Resolved at config load; fetched concurrently and de-duplicated; never persisted.",
            "Build with --features secrets (or per-backend secrets-vault / secrets-aws-sm / ...)."
        ]
    })
}

fn block(name: &str) -> SchemaTargetId {
    SchemaTargetId::new(TargetClass::Block, name)
}

/// The concrete target a parsed `faucet schema <target>` names.
pub fn target_id(target: &SchemaTarget) -> SchemaTargetId {
    match target {
        SchemaTarget::Config => SchemaTargetId::new(TargetClass::Config, CONFIG_TARGET),
        SchemaTarget::Source { name } => SchemaTargetId::new(TargetClass::Source, name),
        SchemaTarget::Sink { name } => SchemaTargetId::new(TargetClass::Sink, name),
        SchemaTarget::Transform { name } => SchemaTargetId::new(TargetClass::Transform, name),
        SchemaTarget::State { name } => SchemaTargetId::new(TargetClass::State, name),
        SchemaTarget::Secrets => SchemaTargetId::new(TargetClass::Grammar, "secrets"),
        SchemaTarget::Dlq => block("dlq"),
        SchemaTarget::Delivery => block("delivery"),
        SchemaTarget::SchemaDrift => block("schema"),
        SchemaTarget::Verify => block("verify"),
        SchemaTarget::Rollback => block("rollback"),
        SchemaTarget::Usage => block("usage"),
        SchemaTarget::Budget => block("budget"),
        SchemaTarget::Replication => block("mirror"),
        SchemaTarget::Backfill => block("backfill"),
        SchemaTarget::Partition => block("partition"),
        SchemaTarget::Execution => block("execution"),
        SchemaTarget::Resilience => block("resilience"),
        SchemaTarget::Sla => block("sla"),
        SchemaTarget::Profiling => block("profiling"),
        #[cfg(feature = "policy")]
        SchemaTarget::Policy => block("policy"),
        #[cfg(feature = "quality")]
        SchemaTarget::Quality => block("quality"),
        #[cfg(feature = "contract")]
        SchemaTarget::Contract => block("contract"),
        #[cfg(feature = "masking")]
        SchemaTarget::Masking => block("masking"),
        SchemaTarget::Test => block("test"),
        SchemaTarget::SourceTemplate => block("source-template"),
        SchemaTarget::SinkTemplate => block("sink-template"),
        SchemaTarget::Deployment => block("deployment"),
        SchemaTarget::TemplateTests => block("template-tests"),
        SchemaTarget::TestSuite => block("test-suite"),
        #[cfg(feature = "templates")]
        SchemaTarget::TemplateTest => block("template-test"),
        #[cfg(feature = "templates-sync")]
        SchemaTarget::TemplatesSync => block("templates-sync"),
        #[cfg(feature = "schedule")]
        SchemaTarget::Schedule => block("schedule"),
        #[cfg(feature = "lineage")]
        SchemaTarget::Lineage => block("lineage"),
        #[cfg(feature = "triggers")]
        SchemaTarget::Triggers => block("triggers"),
        #[cfg(all(feature = "schedule", feature = "templates"))]
        SchemaTarget::Schedules => block("schedules"),
        #[cfg(feature = "feeds")]
        SchemaTarget::Feed => block("feed"),
        #[cfg(feature = "feeds")]
        SchemaTarget::Feeds => block("feeds"),
        #[cfg(feature = "notify")]
        SchemaTarget::Notifications => block("notifications"),
        #[cfg(feature = "catalog")]
        SchemaTarget::Catalog => block("catalog"),
        #[cfg(feature = "catalog")]
        SchemaTarget::LocalOutputs => block("local-outputs"),
        SchemaTarget::Params => block("params"),
    }
}

/// A config block the web console's submit form can add beside the source,
/// sink, and transforms: its name, a one-line description, and whether it
/// lives under `pipeline:` or at the top level of the config.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct PipelineBlock {
    pub name: &'static str,
    pub description: &'static str,
    pub placement: &'static str,
}

/// Every [`PipelineBlock`] compiled into this binary, in form order.
pub fn pipeline_blocks() -> Vec<PipelineBlock> {
    let block = |name, description, placement| PipelineBlock {
        name,
        description,
        placement,
    };
    let mut blocks = vec![
        block(
            "state",
            "Where bookmarks are kept so the next run resumes where this one stopped",
            "pipeline",
        ),
        block(
            "dlq",
            "A sink for records that fail to write or are quarantined",
            "pipeline",
        ),
        block(
            "delivery",
            "At-least-once, or exactly-once where the source and sink support it",
            "top",
        ),
        block(
            "resilience",
            "Retries, circuit breaker, and poison-record handling for sink writes",
            "top",
        ),
        block(
            "sla",
            "Freshness and volume expectations checked after every run",
            "top",
        ),
        block(
            "profiling",
            "Learn each column's profile per run and flag statistically significant drift — no thresholds",
            "top",
        ),
        block(
            "verify",
            "Compare the destination to the source by content after every run; repair differences",
            "top",
        ),
        #[cfg(feature = "policy")]
        block(
            "policy",
            "Data-flow policy: label columns and say which sinks they may reach",
            "top",
        ),
        block(
            "rollback",
            "Make every run undoable with `faucet rollback` (journal, kept previous table, run-id column)",
            "top",
        ),
    ];
    #[cfg(feature = "quality")]
    blocks.push(block(
        "quality",
        "Per-record and per-batch data-quality checks",
        "pipeline",
    ));
    #[cfg(feature = "contract")]
    blocks.push(block(
        "contract",
        "A versioned promise about the output's fields and types",
        "pipeline",
    ));
    #[cfg(feature = "masking")]
    blocks.push(block(
        "masking",
        "Detect and mask PII before it reaches any sink",
        "pipeline",
    ));
    blocks.push(block(
        "schema",
        "What to do when incoming records drift from the destination schema",
        "pipeline",
    ));
    blocks
}

/// The `state:` block as a discriminated union over the compiled backends,
/// each variant carrying that backend's own `config` schema.
fn state_block_schema() -> serde_json::Value {
    use serde_json::json;
    let mut defs = serde_json::Map::new();
    let mut variants = Vec::new();
    for kind in ["file", "memory", "redis", "postgres"] {
        let Some(mut config) = crate::state::state_store_schema(kind) else {
            continue;
        };
        if let Some(obj) = config.as_object_mut() {
            obj.remove("$schema");
            if let Some(serde_json::Value::Object(d)) = obj.remove("$defs") {
                defs.extend(d);
            }
        }
        variants.push(json!({
            "type": "object",
            "properties": { "type": { "const": kind }, "config": config },
            "required": ["type"],
        }));
    }
    let mut schema = json!({ "title": "State store", "oneOf": variants });
    if !defs.is_empty() {
        schema["$defs"] = serde_json::Value::Object(defs);
    }
    schema
}

/// The JSON Schema for one [`PipelineBlock`], or `None` for an unknown or
/// uncompiled block.
pub fn block_schema(name: &str) -> Option<serde_json::Value> {
    if name == "state" {
        return Some(state_block_schema());
    }
    pipeline_blocks()
        .iter()
        .any(|b| b.name == name)
        .then(|| block_target_schema(name))
        .flatten()
}

fn list_json() -> serde_json::Value {
    all_targets()
        .iter()
        .map(|t| {
            serde_json::json!({
                "target": t.target(),
                "class": t.class,
                "name": t.name,
            })
        })
        .collect()
}

/// Execute the `schema` subcommand.
pub async fn run(args: SchemaArgs) -> CliResult<()> {
    if args.list && args.json {
        println!("{:#}", list_json());
        return Ok(());
    }
    if args.list {
        println!("Valid `faucet schema <target>` targets:");
        for t in schema_targets() {
            if PARAMETRISED.contains(&t) {
                println!("  {t} <name>");
            } else {
                println!("  {t}");
            }
        }
        return Ok(());
    }
    let target = args.target.ok_or_else(|| {
        CliError::Config(
            "no schema target given — pass one (e.g. `faucet schema source rest`) or \
             `faucet schema --list` to see them all"
                .to_owned(),
        )
    })?;
    println!("{:#}", target_schema(&target_id(&target))?);
    Ok(())
}

/// JSON Schema for the `lineage:` config block (`faucet schema lineage`).
#[cfg(feature = "lineage")]
pub fn lineage_schema() -> serde_json::Value {
    faucet_lineage::schemars_schema().to_value()
}

#[cfg(test)]
mod tests {
    use crate::cli::{SchemaArgs, SchemaTarget};

    #[test]
    fn all_targets_name_every_keyword_and_each_emits_a_schema() {
        use super::{TargetClass, all_targets, target_schema};
        let targets = all_targets();
        let mut ids: Vec<String> = targets.iter().map(|t| t.id()).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), targets.len(), "duplicate targets");
        for id in [
            "config:config",
            "state:file",
            "state:memory",
            "block:delivery",
        ] {
            assert!(ids.iter().any(|i| i == id), "{id}: {ids:?}");
        }
        for id in [
            "block:schema",
            "block:dlq",
            "block:mirror",
            "grammar:secrets",
        ] {
            assert!(ids.iter().any(|i| i == id), "{id}: {ids:?}");
        }
        for class in [
            TargetClass::Source,
            TargetClass::Sink,
            TargetClass::Transform,
        ] {
            assert!(targets.iter().any(|t| t.class == class), "{class:?}");
        }
        let mut keywords: Vec<String> = targets
            .iter()
            .map(|t| t.target().split(' ').next().unwrap().to_string())
            .collect();
        keywords.sort();
        keywords.dedup();
        let mut listed: Vec<String> = super::schema_targets()
            .into_iter()
            .map(str::to_string)
            .collect();
        listed.sort();
        assert_eq!(keywords, listed);
        for t in &targets {
            let schema = target_schema(t).unwrap_or_else(|e| panic!("{}: {e}", t.id()));
            assert!(schema.is_object(), "{}", t.id());
        }
    }

    #[test]
    fn every_target_parses_from_its_own_arguments() {
        use clap::Parser;
        for t in super::all_targets() {
            let mut argv = vec!["faucet".to_string(), "schema".to_string()];
            argv.extend(t.target().split(' ').map(str::to_string));
            let cli =
                crate::cli::Cli::try_parse_from(&argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            let crate::cli::Command::Schema(args) = cli.command else {
                panic!("{argv:?}");
            };
            assert_eq!(super::target_id(&args.target.unwrap()), t, "{argv:?}");
        }
    }

    #[test]
    fn unknown_targets_are_errors_not_empty_schemas() {
        use super::{SchemaTargetId, TargetClass, target_schema};
        for (class, name) in [
            (TargetClass::Config, "other"),
            (TargetClass::Source, "definitely-not-a-source"),
            (TargetClass::Sink, "definitely-not-a-sink"),
            (TargetClass::Transform, "definitely-not-a-transform"),
            (TargetClass::State, "definitely-not-a-store"),
            (TargetClass::Block, "definitely-not-a-block"),
            (TargetClass::Grammar, "definitely-not-a-grammar"),
        ] {
            let id = SchemaTargetId::new(class, name);
            assert!(target_schema(&id).is_err(), "{}", id.id());
        }
        let err = target_schema(&SchemaTargetId::new(TargetClass::State, "nope"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("no schema target `state nope`"), "{err}");
    }

    #[test]
    fn list_json_names_each_target_with_its_class() {
        let listed = super::list_json();
        let rows = listed.as_array().unwrap();
        assert_eq!(rows.len(), super::all_targets().len());
        assert_eq!(
            rows[0],
            serde_json::json!({ "target": "config", "class": "config", "name": "config" })
        );
        assert!(rows.contains(&serde_json::json!({
            "target": "state file", "class": "state", "name": "file"
        })));
        assert!(rows.contains(&serde_json::json!({
            "target": "secrets", "class": "grammar", "name": "secrets"
        })));
        assert!(rows.contains(&serde_json::json!({
            "target": "sla", "class": "block", "name": "sla"
        })));
    }

    #[tokio::test]
    async fn list_json_and_the_new_targets_print() {
        let r = super::run(SchemaArgs {
            target: None,
            list: true,
            json: true,
        })
        .await;
        assert!(r.is_ok(), "{r:?}");
        for target in [
            SchemaTarget::State {
                name: "file".into(),
            },
            SchemaTarget::Delivery,
            SchemaTarget::SchemaDrift,
            SchemaTarget::Secrets,
            SchemaTarget::Config,
        ] {
            let r = super::run(SchemaArgs {
                target: Some(target),
                list: false,
                json: false,
            })
            .await;
            assert!(r.is_ok(), "{r:?}");
        }
        let r = super::run(SchemaArgs {
            target: Some(SchemaTarget::State {
                name: "nope".into(),
            }),
            list: false,
            json: false,
        })
        .await;
        assert!(r.is_err());
    }

    #[test]
    fn json_needs_list() {
        use clap::Parser;
        assert!(crate::cli::Cli::try_parse_from(["faucet", "schema", "--json", "dlq"]).is_err());
        assert!(crate::cli::Cli::try_parse_from(["faucet", "schema", "--list", "--json"]).is_ok());
    }

    #[test]
    fn console_blocks_stay_the_form_blocks() {
        assert!(super::block_schema("schema").is_some());
        assert!(super::block_schema("triggers").is_none());
        assert!(super::block_schema("params").is_none());
    }

    #[test]
    fn every_pipeline_block_has_a_schema_and_a_known_placement() {
        let blocks = super::pipeline_blocks();
        assert!(blocks.iter().any(|b| b.name == "dlq"));
        for b in &blocks {
            assert!(matches!(b.placement, "pipeline" | "top"), "{}", b.name);
            assert!(!b.description.is_empty(), "{}", b.name);
            assert!(super::block_schema(b.name).is_some(), "{}", b.name);
        }
        assert!(super::block_schema("nope").is_none());
    }

    #[test]
    fn state_block_offers_each_backend_with_its_own_fields() {
        let v = super::block_schema("state").unwrap();
        let variants = v["oneOf"].as_array().unwrap();
        let kinds: Vec<&str> = variants
            .iter()
            .map(|v| v["properties"]["type"]["const"].as_str().unwrap())
            .collect();
        assert_eq!(&kinds[..2], ["file", "memory"]);
        assert_eq!(
            variants[0]["properties"]["config"]["required"],
            serde_json::json!(["path"])
        );
        let mut offered = kinds.clone();
        offered.sort_unstable();
        let mut compiled = crate::state::available_state_kinds();
        compiled.sort_unstable();
        assert_eq!(
            offered, compiled,
            "the form must offer exactly the compiled backends"
        );
    }

    #[test]
    fn state_block_refs_resolve_at_the_root() {
        let v = super::block_schema("state").unwrap();
        let text = v.to_string();
        let defs = v.get("$defs").and_then(|d| d.as_object());
        for part in text.split("\"$ref\":\"#/$defs/").skip(1) {
            let name = &part[..part.find('"').unwrap()];
            assert!(defs.is_some_and(|d| d.contains_key(name)), "{name}");
        }
        assert!(!text.contains("\"$schema\""));
    }

    #[cfg(feature = "lineage")]
    #[test]
    fn schema_lineage_returns_object_schema() {
        let v = super::lineage_schema();
        assert_eq!(v["type"], "object");
        assert!(v["properties"].get("transport").is_some());
        assert!(v["properties"].get("namespace").is_some());
    }

    #[test]
    fn schema_targets_match_every_subcommand() {
        use clap::Subcommand;
        let cmd = crate::cli::SchemaTarget::augment_subcommands(clap::Command::new("schema"));
        let mut from_clap: Vec<String> = cmd
            .get_subcommands()
            .map(|c| c.get_name().to_string())
            .collect();
        from_clap.sort();
        let mut listed: Vec<String> = super::schema_targets()
            .into_iter()
            .map(str::to_string)
            .collect();
        listed.sort();
        assert_eq!(listed, from_clap);
    }

    #[test]
    fn schema_targets_includes_known_targets() {
        let targets = super::schema_targets();
        for known in ["config", "source", "sink", "dlq", "params"] {
            assert!(
                targets.contains(&known),
                "missing target {known}: {targets:?}"
            );
        }
        // No duplicates.
        let mut sorted = targets.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(
            sorted.len(),
            targets.len(),
            "duplicate targets: {targets:?}"
        );
    }

    #[tokio::test]
    async fn schema_list_flag_returns_ok() {
        let r = super::run(SchemaArgs {
            target: None,
            list: true,
            json: false,
        })
        .await;
        assert!(r.is_ok(), "{r:?}");
    }

    #[cfg(feature = "feeds")]
    #[tokio::test]
    async fn schema_prints_a_feed_and_the_feeds_file() {
        for target in [SchemaTarget::Feed, SchemaTarget::Feeds] {
            let r = super::run(SchemaArgs {
                target: Some(target),
                list: false,
                json: false,
            })
            .await;
            assert!(r.is_ok(), "{r:?}");
        }
    }

    #[cfg(all(feature = "schedule", feature = "templates"))]
    #[tokio::test]
    async fn schema_prints_the_schedules_file() {
        let r = super::run(SchemaArgs {
            target: Some(SchemaTarget::Schedules),
            list: false,
            json: false,
        })
        .await;
        assert!(r.is_ok(), "{r:?}");
    }

    #[tokio::test]
    async fn schema_no_target_without_list_errors() {
        let r = super::run(SchemaArgs {
            target: None,
            list: false,
            json: false,
        })
        .await;
        assert!(
            r.is_err(),
            "expected an error when neither target nor --list given"
        );
    }

    #[tokio::test]
    async fn schema_replication_target_ok() {
        // Covers the `SchemaTarget::Replication` arm — it serializes the
        // ReplicationSpec JSON Schema to stdout and returns Ok.
        let r = super::run(SchemaArgs {
            target: Some(SchemaTarget::Replication),
            list: false,
            json: false,
        })
        .await;
        assert!(r.is_ok(), "{r:?}");
    }

    #[tokio::test]
    async fn schema_execution_target_ok() {
        let r = super::run(SchemaArgs {
            target: Some(SchemaTarget::Execution),
            list: false,
            json: false,
        })
        .await;
        assert!(r.is_ok(), "{r:?}");
    }

    #[test]
    fn execution_schema_includes_adaptive_batch_size() {
        let schema = faucet_core::schema_for!(crate::config::ExecutionSpec);
        let value = serde_json::to_value(schema).expect("execution schema serializes");
        assert!(value["properties"].get("adaptive_batch_size").is_some());
    }

    #[tokio::test]
    async fn schema_sla_target_ok() {
        let r = super::run(SchemaArgs {
            target: Some(SchemaTarget::Sla),
            list: false,
            json: false,
        })
        .await;
        assert!(r.is_ok(), "{r:?}");
    }

    #[tokio::test]
    async fn schema_profiling_target_ok() {
        let r = super::run(SchemaArgs {
            target: Some(SchemaTarget::Profiling),
            list: false,
            json: false,
        })
        .await;
        assert!(r.is_ok(), "{r:?}");
        let s = serde_json::to_string(&super::block_schema("profiling").unwrap()).unwrap();
        assert!(s.contains("on_drift") && s.contains("min_history"), "{s}");
        assert!(
            super::pipeline_blocks()
                .iter()
                .any(|b| b.name == "profiling")
        );
    }

    #[test]
    fn sla_schema_exposes_the_three_checks() {
        let schema = faucet_core::schema_for!(crate::sla::SlaSpec);
        let out = serde_json::to_string(&schema).expect("sla schema serializes");
        assert!(out.contains("max_staleness_secs"), "{out}");
        assert!(out.contains("min_rows_per_run"), "{out}");
        assert!(out.contains("volume_anomaly"), "{out}");
    }

    #[tokio::test]
    async fn schema_resilience_target_ok() {
        let r = super::run(SchemaArgs {
            target: Some(SchemaTarget::Resilience),
            list: false,
            json: false,
        })
        .await;
        assert!(r.is_ok(), "{r:?}");
    }

    #[test]
    fn schema_resilience_emits_json_schema() {
        // Mirrors `faucet schema resilience`: the serialized ResilienceSpec
        // schema must expose the retry `max_attempts` knob and the
        // `circuit_breaker` sub-block.
        let schema = faucet_core::schema_for!(crate::config::ResilienceSpec);
        let out = serde_json::to_string(&schema).expect("resilience schema serializes");
        assert!(out.contains("max_attempts"), "{out}");
        assert!(out.contains("circuit_breaker"), "{out}");
    }

    /// `faucet schema template-test` is the only way to discover the suite
    /// file's grammar, so the target must actually resolve to a schema rather
    /// than falling through the dispatch match.
    #[cfg(feature = "templates")]
    #[tokio::test]
    async fn schema_template_test_target_renders() {
        let r = super::run(SchemaArgs {
            target: Some(SchemaTarget::TemplateTest),
            list: false,
            json: false,
        })
        .await;
        assert!(r.is_ok(), "{r:?}");
        // The target must also be discoverable from `--list`.
        assert!(super::schema_targets().contains(&"template-test"));
    }

    #[tokio::test]
    async fn template_tests_and_test_suite_targets_render() {
        for target in [SchemaTarget::TemplateTests, SchemaTarget::TestSuite] {
            let r = super::run(SchemaArgs {
                target: Some(target),
                list: false,
                json: false,
            })
            .await;
            assert!(r.is_ok(), "{r:?}");
        }
        assert!(super::schema_targets().contains(&"template-tests"));
        assert!(super::schema_targets().contains(&"test-suite"));
    }

    #[tokio::test]
    async fn usage_and_budget_targets_print_their_schemas() {
        for target in [SchemaTarget::Usage, SchemaTarget::Budget] {
            let r = super::run(SchemaArgs {
                target: Some(target),
                list: false,
                json: false,
            })
            .await;
            assert!(r.is_ok(), "{r:?}");
        }
    }
}
