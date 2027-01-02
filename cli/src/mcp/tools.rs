//! MCP tool definitions + in-process dispatch (issue #420).
//!
//! Every tool is a thin shape-adapter over an existing faucet capability —
//! `registry` (list / schema), `init_template` (scaffold), `expand` /
//! `topology` (validate), `preview`, and `run_from_yaml_str` (the one gated
//! mutating tool). No pipeline logic is re-implemented here.

use super::McpContext;
use crate::config::PipelineConfig;
use crate::mcp::protocol::{ToolDef, tool_error, tool_text};
use serde_json::{Value, json};

/// Hard cap on `preview` rows regardless of the requested limit — an MCP
/// client must never trigger a full extract of a large source.
const PREVIEW_MAX: usize = 100;

/// Config-executing tool calls (`validate_config`, `preview`, a `run_pipeline`
/// dry run, `test_template`) each build connectors and may connect to a
/// backend; at most this many run at once. A caller over the limit waits for a
/// permit, it is never refused (#1190 MCP-L8).
const CONFIG_TOOL_CONCURRENCY: usize = 4;
static CONFIG_TOOLS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(CONFIG_TOOL_CONCURRENCY);

/// Wait for one of the config-tool slots. The semaphore is never closed.
async fn config_tool_slot() -> tokio::sync::SemaphorePermit<'static> {
    CONFIG_TOOLS
        .acquire()
        .await
        .expect("the config-tool semaphore is never closed")
}

/// Build the advertised tool list for `tools/list`, honoring the mutation gate.
pub fn tool_defs(ctx: &McpContext) -> Vec<ToolDef> {
    let mut defs = vec![
        ToolDef {
            name: "list_connectors",
            description: "List all compiled-in sources, sinks, transforms, and state stores, each with a one-line description and (for connectors) a conformance tier.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "kind": { "type": "string", "enum": ["source", "sink", "transform", "state", "all"], "description": "Filter to one category (default: all)." }
                }
            }),
        },
        ToolDef {
            name: "get_connector_schema",
            description: "Return the JSON Schema for a connector or transform's config block.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "kind": { "type": "string", "enum": ["source", "sink", "transform"] },
                    "name": { "type": "string", "description": "Connector/transform name, e.g. 'rest' or 'keys_case'." }
                },
                "required": ["kind", "name"]
            }),
        },
        ToolDef {
            name: "scaffold_config",
            description: "Generate a commented YAML pipeline skeleton for a source→sink pair (read-only: returns text, writes nothing).",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "source": { "type": "string", "description": "Source connector kind." },
                    "sink": { "type": "string", "description": "Sink connector kind." },
                    "name": { "type": "string", "description": "Optional pipeline name." }
                },
                "required": ["source", "sink"]
            }),
        },
    ];
    // `validate_config` and `preview` act on a caller-supplied config: they
    // resolve `${env:}`/`${file:}`/`${secret:}` server-side and (for `preview`)
    // build the described connector and return its records. That is a strictly
    // higher capability than schema introspection, so it is separately gated
    // (#456 C4) and not advertised when the caller may not use it.
    if ctx.allow_config_execution {
        defs.push(ToolDef {
            name: "validate_config",
            description: "Fully validate a pipeline YAML/JSON config (structure, templates, matrix/topology graph). Returns a per-node report or the validation error.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "config": { "type": "string", "description": "The pipeline config document (YAML or JSON)." }
                },
                "required": ["config"]
            }),
        });
        defs.push(ToolDef {
            name: "preview",
            description: "Fetch a bounded sample of records from a config's first source (source side only; downstream sinks are not run). Capped at 100 rows.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "config": { "type": "string", "description": "The pipeline config document (YAML or JSON)." },
                    "limit": { "type": "integer", "description": "Max rows to return (1–100, default 10)." }
                },
                "required": ["config"]
            }),
        });
    }
    if ctx.allow_mutations {
        defs.push(ToolDef {
            name: "run_pipeline",
            description: "Run a pipeline from an inline config. MUTATING — gated behind --allow-mutations. Pass dry_run:true to validate+preview only.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "config": { "type": "string" },
                    "dry_run": { "type": "boolean", "description": "If true, validate + preview only; do not write to any sink." },
                    "idempotency_key": { "type": "string", "description": "faucet serve only: a retry with the same key and the same request returns the run the first call queued instead of queueing another (a different request under a key in use is refused)." },
                    "selection": { "type": "object", "description": "Run only some matrix rows / streams: { select: [ids], only: [globs], skip: [ids|globs], tags: [..], status: [available|draft|archived], include_parents: off|eligible|all }. Omit to run every row." },
                    "depends_on": { "type": "object", "additionalProperties": { "type": "array", "items": { "type": "string" } }, "description": "Completion dependencies between the run's rows / streams, added to the config's own `depends_on:`: { \"orders\": [\"customers\"] } starts orders only after customers completes. Every name must be a row / stream of the run; a cycle is refused." },
                    "pool": { "type": "string", "description": "Execution pool to run in (faucet serve): wins over the config's `pool:`; default `default`. A pool no live replica serves is refused." }
                },
                "required": ["config"]
            }),
        });
    }
    #[cfg(feature = "feeds")]
    if feeds_reader(ctx).is_some() {
        defs.push(ToolDef {
            name: "list_feeds",
            description: "List the server's feeds (durable event logs senders push into): status, stored events, what the last 24 hours brought, and each delivery with its position and pending events. Read-only.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "tenant": { "type": "string", "description": "Only this tenant's feeds (a tenant principal's own is implied)." },
                    "after": { "type": "string", "description": "The `next` of the previous page: where this page starts." },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200, "description": "Feeds per page (default 200)." }
                }
            }),
        });
        defs.push(ToolDef {
            name: "get_feed",
            description: "Show one feed: its definition (secrets as markers), deliveries with their positions and last runs, gaps, tokens (never their text) and change log. Read-only; event payloads are never returned.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "Feed name." },
                    "tenant": { "type": "string", "description": "The tenant the feed belongs to." }
                },
                "required": ["name"]
            }),
        });
    }
    #[cfg(feature = "templates")]
    if ctx.templates.is_some() {
        defs.push(ToolDef {
            name: "list_templates",
            description: "List registered pipeline templates (newest version of each, plus its release status) with the typed params each one takes.",
            input_schema: json!({ "type": "object", "properties": {} }),
        });
        defs.push(ToolDef {
            name: "get_template",
            description: "Show one registered pipeline template: its declared params, stored config body, and available versions.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "id": { "type": "string", "description": "Template id." },
                    "version": { "description": "Version: a number, or a named channel. Derived: \"stable\" (the launched version — the default), \"previous\", \"newest\". Assignable: \"dev\", \"test\", \"staging\", \"pre-prod\", \"canary\", \"prod\". Note \"latest\" is deliberately not a channel — use \"stable\" for the current release or \"newest\" for the highest version number.", "oneOf": [{ "type": "integer" }, { "type": "string" }] }
                },
                "required": ["id"]
            }),
        });
        defs.push(ToolDef {
            name: "list_template_rows",
            description: "List a registered template's selectable rows — the streams of a source template (write resolution and guarantees against `sink` when given) or the matrix rows of a pipeline — with status, tags, hierarchy, read/write facts, the params each uses, and the last run's state. With `selection`, also resolve what a run with it would execute (run_set, pulled-in ancestors, blocked rows, the error it would return).",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "id": { "type": "string" },
                    "version": { "description": "Version: a number or a channel. Default \"stable\".", "oneOf": [{ "type": "integer" }, { "type": "string" }] },
                    "sink": { "type": "string", "description": "For a source template: the registered sink template to resolve against." },
                    "sink_version": { "oneOf": [{ "type": "integer" }, { "type": "string" }] },
                    "selection": { "type": "object", "description": "Run only some matrix rows / streams: { select: [ids], only: [globs], skip: [ids|globs], tags: [..], status: [available|draft|archived], include_parents: off|eligible|all }. Omit to run every row." },
                    "params": { "type": "object", "description": "Param values to list with: a source template's `for_each` stream lists one row per item of its list param (`{\"tables\": [\"orders\", \"customers\"]}`); without it, placeholder items." }
                },
                "required": ["id"]
            }),
        });
        if ctx.allow_mutations && ctx.allow_template_admin {
            defs.push(ToolDef {
                name: "register_template",
                description: "Register a template document as a new version: `kind: source-template` (a system + its streams), `kind: sink-template` (a destination), or `kind: pipeline` (a complete config). Params are declared with `params:`; a `tests:` block is run on register and its result returned. Once a template has been launched, a version without `tests:` inherits the newest earlier block. MUTATING — gated behind --allow-mutations.",
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "config": { "type": "string", "description": "The pipeline config document (YAML or JSON), stored verbatim." },
                        "id": { "type": "string", "description": "Template id. Derived from the config's `name:` when omitted." },
                        "description": { "type": "string" },
                        "tags": { "type": "array", "items": { "type": "string" }, "description": "Named environment channels to point at the new version (dev/test/staging/pre-prod/canary/prod). Derived channels (stable/previous/newest) are rejected." },
                        "launch": { "type": "boolean", "description": "Make the new version live immediately. Off by default: a register is inert, so a new build never moves existing callers until it is launched." }
                    },
                    "required": ["config"]
                }),
            });
            defs.push(ToolDef {
                name: "launch_template",
                description: "Make a template version live — what unpinned runs will use. MUTATING. This is the only action that moves existing callers; registering a build does not. Only a version whose tests are `passing` can be launched (an `untested` one has its tests run first).",
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "version": { "description": "Version to launch: a number, or a channel whose current target to copy. Defaults to \"newest\".", "oneOf": [{ "type": "integer" }, { "type": "string" }] }
                    },
                    "required": ["id"]
                }),
            });
            defs.push(ToolDef {
                name: "rollback_template",
                description: "Re-launch a template's previously launched version. MUTATING.",
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" }
                    },
                    "required": ["id"]
                }),
            });
            defs.push(ToolDef {
                name: "test_template",
                description: "Run a template version's `tests:` bundle (its own cases, fixtures and required shared suites) and record the result on the version — what a test-gated launch requires. MUTATING (records a result).",
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "version": { "description": "Version: a number or a channel. Default \"newest\".", "oneOf": [{ "type": "integer" }, { "type": "string" }] }
                    },
                    "required": ["id"]
                }),
            });
            defs.push(ToolDef {
                name: "deprecate_template",
                description: "Retire a template (or revive it with undo:true). MUTATING. A deprecated template keeps serving existing callers but every trigger warns.",
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "reason": { "type": "string" },
                        "undo": { "type": "boolean" }
                    },
                    "required": ["id"]
                }),
            });
        }
        if ctx.allow_mutations {
            defs.push(ToolDef {
                name: "run_template",
                description: "Run a registered template with the given params: a source-template composed with `sink` (a registered sink-template), or a complete `pipeline` template. MUTATING — gated behind --allow-mutations. Pass dry_run:true to materialize + validate only.",
                input_schema: json!({
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" },
                        "version": { "description": "Version: a number, or a named channel. Derived: \"stable\" (the launched version — the default), \"previous\", \"newest\". Assignable: \"dev\", \"test\", \"staging\", \"pre-prod\", \"canary\", \"prod\". Note \"latest\" is deliberately not a channel — use \"stable\" for the current release or \"newest\" for the highest version number.", "oneOf": [{ "type": "integer" }, { "type": "string" }] },
                        "params": { "type": "object", "description": "Values for the template's declared params." },
                        "sink": { "type": "string", "description": "For a source-template: the registered sink-template to compose in (required for a source template; a `pipeline` template takes none)." },
                        "sink_version": { "description": "Version of the sink template: a number or a channel. Default \"stable\".", "oneOf": [{ "type": "integer" }, { "type": "string" }] },
                        "overlay": { "description": "Deployment overlay for a composed run: a registered `kind: deployment` id, or an inline mapping of operational blocks (state, dlq, notifications, sla, resilience, execution, delivery, schedule, streams).", "oneOf": [{ "type": "string" }, { "type": "object" }] },
                        "overlay_version": { "description": "Version of a registered overlay: a number or a channel. Default \"stable\".", "oneOf": [{ "type": "integer" }, { "type": "string" }] },
                        "env": { "type": "object", "description": "Per-run overrides for ${env:VAR} resolution." },
                        "dry_run": { "type": "boolean", "description": "If true, materialize + validate only; do not write to any sink." },
                        "idempotency_key": { "type": "string", "description": "faucet serve only: a retry with the same key and the same request returns the run the first call queued instead of queueing another (a different request under a key in use is refused)." },
                        "selection": { "type": "object", "description": "Run only some matrix rows / streams: { select: [ids], only: [globs], skip: [ids|globs], tags: [..], status: [available|draft|archived], include_parents: off|eligible|all }. Omit to run every row." },
                        "depends_on": { "type": "object", "additionalProperties": { "type": "array", "items": { "type": "string" } }, "description": "Completion dependencies between the run's rows / streams, added to the config's own `depends_on:`: { \"orders\": [\"customers\"] } starts orders only after customers completes. Every name must be a row / stream of the run; a cycle is refused." },
                        "allow_untested": { "type": "boolean", "description": "Run a version whose tests are not `passing`. Once the template has been launched such a run is refused without it; with it the run is labelled `allow_untested=true` and audited. Default false." },
                        "pool": { "type": "string", "description": "Execution pool to run in (faucet serve): wins over the template's `pool:` only when its `pool_override` allows the pool; default `default`. A pool no live replica serves is refused." }
                    },
                    "required": ["id"]
                }),
            });
        }
    }
    if ctx.changes.is_some() {
        defs.push(ToolDef {
            name: "propose_run",
            description: "Propose a pipeline run as a change request (#703) instead of running it: the server plans it (resolved rows, delivery guarantee, policy verdict, impact) and stores it pending; an approver runs it. Use this when the server requires approval, or whenever a human should review first. Returns the pending request (id, plan summary, approvals needed).",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "config": { "type": "string", "description": "The pipeline config (YAML or JSON)." },
                    "config_format": { "type": "string", "enum": ["yaml", "json"], "description": "Default yaml." },
                    "name": { "type": "string", "description": "Run name." },
                    "reason": { "type": "string", "description": "Why — shown to the approvers." },
                    "budget": { "type": "object", "description": "Ceilings the approved run must honour: max_records, max_bytes, max_duration_secs, allowed_sinks.", "properties": {
                        "max_records": { "type": "integer" }, "max_bytes": { "type": "integer" },
                        "max_duration_secs": { "type": "integer" }, "allowed_sinks": { "type": "array", "items": { "type": "string" } } } },
                    "labels": { "type": "object", "additionalProperties": { "type": "string" } },
                    "timeout_secs": { "type": "integer" },
                    "clock": { "type": "string", "description": "RFC 3339 / YYYY-MM-DD run clock for ${now.*}." },
                    "selection": { "type": "object", "description": "Run only some matrix rows / streams: { select: [ids], only: [globs], skip: [ids|globs], tags: [..], status: [available|draft|archived], include_parents: off|eligible|all }. Omit to run every row." },
                    "depends_on": { "type": "object", "additionalProperties": { "type": "array", "items": { "type": "string" } }, "description": "Completion dependencies between the run's rows / streams, added to the config's own `depends_on:`: { \"orders\": [\"customers\"] } starts orders only after customers completes. Every name must be a row / stream of the run; a cycle is refused." },
                    "pool": { "type": "string", "description": "Execution pool to run in (faucet serve): wins over the config's `pool:`; default `default`. A pool no live replica serves is refused." }
                },
                "required": ["config", "reason"]
            }),
        });
        defs.push(ToolDef {
            name: "propose_template",
            description: "Propose a template change as a change request (#703): `action: register` files a new template version (the document is validated and planned, nothing is stored until approved); `action: launch` proposes making a version live. An approver executes it. Returns the pending request.",
            input_schema: json!({
                "type": "object",
                "properties": {
                    "action": { "type": "string", "enum": ["register", "launch"], "description": "Default register." },
                    "config": { "type": "string", "description": "register: the template document (YAML or JSON)." },
                    "id": { "type": "string", "description": "register: explicit template id (derived from name: when omitted). launch: the template id (required)." },
                    "description": { "type": "string", "description": "register: template description." },
                    "launch": { "type": "boolean", "description": "register: also launch the new version once registered." },
                    "version": { "description": "launch: the version to make live (number or channel; default newest).", "oneOf": [{ "type": "integer" }, { "type": "string" }] },
                    "reason": { "type": "string", "description": "Why — shown to the approvers." }
                },
                "required": ["reason"]
            }),
        });
    }
    defs
}

/// Dispatch a `tools/call`. Returns the MCP `tools/call` result envelope
/// (`content` + `isError`). A tool-level failure is `tool_error(..)`, not a
/// JSON-RPC protocol error.
pub async fn call_tool(ctx: &McpContext, name: &str, args: &Value) -> Value {
    let result: Result<String, String> = match name {
        "list_connectors" => list_connectors(args),
        "get_connector_schema" => get_connector_schema(args),
        "scaffold_config" => scaffold_config(args),
        // Gated at call time as well as in the advertised list: an agent can
        // always name a tool it was never offered.
        "validate_config" => {
            if !ctx.allow_config_execution {
                Err(CONFIG_EXEC_GATE.to_string())
            } else {
                let _slot = config_tool_slot().await;
                validate_config(ctx, args).await
            }
        }
        "preview" => {
            if !ctx.allow_config_execution {
                Err(CONFIG_EXEC_GATE.to_string())
            } else {
                let _slot = config_tool_slot().await;
                preview(ctx, args).await
            }
        }
        "run_pipeline" => {
            if !ctx.allow_mutations {
                Err("run_pipeline is disabled; start the MCP server with --allow-mutations to enable mutating tools".to_string())
            } else if ctx.changes.as_ref().is_some_and(|c| {
                c.state
                    .requires_approval(crate::serve::changes::ChangeKind::Run)
            }) {
                Err("this server requires an approved change request for runs (--require-approval run); use propose_run instead".to_string())
            } else {
                run_pipeline(ctx, args).await
            }
        }
        "propose_run" => match &ctx.changes {
            Some(p) => propose_run(p, args).await,
            None => Err(
                "propose_run is only available on a server transport (faucet serve --mcp)"
                    .to_string(),
            ),
        },
        "propose_template" => match &ctx.changes {
            Some(p) => propose_template(p, args).await,
            None => Err(
                "propose_template is only available on a server transport (faucet serve --mcp)"
                    .to_string(),
            ),
        },
        #[cfg(feature = "feeds")]
        "list_feeds" | "get_feed" => feed_tool(ctx, name, args).await,
        #[cfg(feature = "templates")]
        "list_templates" => list_templates(ctx).await,
        #[cfg(feature = "templates")]
        "get_template" => get_template(ctx, args).await,
        #[cfg(feature = "templates")]
        "list_template_rows" => list_template_rows(ctx, args).await,
        #[cfg(feature = "templates")]
        "register_template" => {
            if !ctx.allow_mutations {
                Err(MUTATION_GATE.to_string())
            } else if !ctx.allow_template_admin {
                Err(TEMPLATE_ADMIN_GATE.to_string())
            } else {
                match approval_gate(ctx, &register_kinds(args)) {
                    Err(e) => Err(e),
                    Ok(()) => register_template(ctx, args).await,
                }
            }
        }
        #[cfg(feature = "templates")]
        "launch_template" => {
            if !ctx.allow_mutations {
                Err(MUTATION_GATE.to_string())
            } else if !ctx.allow_template_admin {
                Err(TEMPLATE_ADMIN_GATE.to_string())
            } else {
                match approval_gate(ctx, &[crate::serve::changes::ChangeKind::TemplateLaunch]) {
                    Err(e) => Err(e),
                    Ok(()) => launch_template(ctx, args).await,
                }
            }
        }
        #[cfg(feature = "templates")]
        "rollback_template" => {
            if !ctx.allow_mutations {
                Err(MUTATION_GATE.to_string())
            } else if !ctx.allow_template_admin {
                Err(TEMPLATE_ADMIN_GATE.to_string())
            } else {
                match approval_gate(ctx, &[crate::serve::changes::ChangeKind::TemplateLaunch]) {
                    Err(e) => Err(e),
                    Ok(()) => rollback_template(ctx, args).await,
                }
            }
        }
        #[cfg(feature = "templates")]
        "test_template" => {
            if !ctx.allow_mutations {
                Err(MUTATION_GATE.to_string())
            } else if !ctx.allow_template_admin {
                Err(TEMPLATE_ADMIN_GATE.to_string())
            } else {
                let _slot = config_tool_slot().await;
                test_template(ctx, args).await
            }
        }
        #[cfg(feature = "templates")]
        "deprecate_template" => {
            if !ctx.allow_mutations {
                Err(MUTATION_GATE.to_string())
            } else if !ctx.allow_template_admin {
                Err(TEMPLATE_ADMIN_GATE.to_string())
            } else {
                deprecate_template(ctx, args).await
            }
        }
        #[cfg(feature = "templates")]
        "run_template" => {
            if !ctx.allow_mutations {
                Err(MUTATION_GATE.to_string())
            } else {
                run_template(ctx, args).await
            }
        }
        other => Err(format!("unknown tool '{other}'")),
    };
    match result {
        Ok(text) => tool_text(text),
        // Redact any resolved secret material that reached an error string.
        Err(msg) => tool_error(crate::secrets::registry::redact(&msg)),
    }
}

/// Refuse a template-lifecycle tool whose change kind the server gates
/// behind an approved change request.
#[cfg_attr(not(feature = "templates"), allow(dead_code))]
fn approval_gate(
    ctx: &McpContext,
    kinds: &[crate::serve::changes::ChangeKind],
) -> Result<(), String> {
    match kinds.iter().find(|k| ctx.approval_required.contains(k)) {
        Some(k) => Err(format!(
            "this server requires an approved change request for {k} \
             (--require-approval); use propose_template instead"
        )),
        None => Ok(()),
    }
}

/// What a `register_template` call changes: a register, and a launch when it
/// also launches the version or points a channel at it.
#[cfg_attr(not(feature = "templates"), allow(dead_code))]
fn register_kinds(args: &Value) -> Vec<crate::serve::changes::ChangeKind> {
    use crate::serve::changes::ChangeKind;
    let launches = args.get("launch").and_then(Value::as_bool) == Some(true)
        || args
            .get("tags")
            .and_then(Value::as_array)
            .is_some_and(|t| !t.is_empty());
    let mut kinds = vec![ChangeKind::TemplateRegister];
    if launches {
        kinds.push(ChangeKind::TemplateLaunch);
    }
    kinds
}

/// The MCP-facing rendering of a change request: everything an agent needs
/// to tell the human what to approve, without the plan rows' bulk.
fn render_change(change: &crate::serve::changes::ChangeRequest) -> Result<String, String> {
    let plan = change.plan.as_ref().map(|p| &p.summary);
    let value = json!({
        "change_id": change.id,
        "kind": change.kind,
        "status": change.status,
        "requester": change.requester,
        "reason": change.reason,
        "required_approvals": change.required_approvals,
        "approvals": change.approvals.len(),
        "expires_at": change.expires_at,
        "plan": plan,
        "budget": change.budget,
        "next": format!(
            "an approver runs it with POST /v1/changes/{}/approve (or the console's Changes page)",
            change.id
        ),
    });
    serde_json::to_string_pretty(&value).map_err(|e| e.to_string())
}

async fn propose_run(p: &crate::mcp::ChangeProposer, args: &Value) -> Result<String, String> {
    let config = str_arg(args, "config")?;
    let reason = str_arg(args, "reason")?;
    let mut payload = json!({
        "config": config,
        "config_format": args.get("config_format").cloned().unwrap_or(json!("yaml")),
    });
    for key in [
        "name",
        "labels",
        "timeout_secs",
        "clock",
        "selection",
        "depends_on",
        "pool",
    ] {
        if let Some(v) = args.get(key).filter(|v| !v.is_null()) {
            payload[key] = v.clone();
        }
    }
    let budget = match args.get("budget").filter(|v| !v.is_null()) {
        Some(v) => Some(serde_json::from_value(v.clone()).map_err(|e| format!("budget: {e}"))?),
        None => None,
    };
    let change = crate::serve::changes::create(
        &p.state,
        &p.actor,
        crate::serve::changes::NewChange {
            kind: crate::serve::changes::ChangeKind::Run,
            payload,
            reason: Some(reason.to_string()),
            budget,
            trusted_config: false,
            caller_params: Default::default(),
        },
    )
    .await
    .map_err(|e| e.to_string())?;
    render_change(&change)
}

async fn propose_template(p: &crate::mcp::ChangeProposer, args: &Value) -> Result<String, String> {
    let reason = str_arg(args, "reason")?;
    let action = args
        .get("action")
        .and_then(Value::as_str)
        .unwrap_or("register");
    let (kind, payload) = match action {
        "register" => {
            let config = str_arg(args, "config")?;
            let mut payload = json!({ "config": config });
            for key in ["id", "description", "launch"] {
                if let Some(v) = args.get(key).filter(|v| !v.is_null()) {
                    payload[key] = v.clone();
                }
            }
            (crate::serve::changes::ChangeKind::TemplateRegister, payload)
        }
        "launch" => {
            let id = str_arg(args, "id")?;
            let mut payload = json!({ "id": id });
            if let Some(v) = args.get("version").filter(|v| !v.is_null()) {
                payload["version"] = v.clone();
            }
            (crate::serve::changes::ChangeKind::TemplateLaunch, payload)
        }
        other => {
            return Err(format!(
                "unknown action `{other}` (expected register or launch)"
            ));
        }
    };
    let change = crate::serve::changes::create(
        &p.state,
        &p.actor,
        crate::serve::changes::NewChange {
            kind,
            payload,
            reason: Some(reason.to_string()),
            budget: None,
            trusted_config: false,
            caller_params: Default::default(),
        },
    )
    .await
    .map_err(|e| e.to_string())?;
    render_change(&change)
}

fn str_arg<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    args.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("missing required string argument '{key}'"))
}

/// A connector's conformance tier, computed once per kind and side: the
/// lookup parses the embedded registry index, which a listing of every
/// connector would otherwise repeat per row (#1190, MCP-L17).
fn tier_of(kind: &str, is_source: bool) -> &'static str {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    static TIERS: OnceLock<Mutex<HashMap<(String, bool), &'static str>>> = OnceLock::new();
    let mut map = TIERS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.entry((kind.to_string(), is_source))
        .or_insert_with(|| crate::conformance::tier_for(kind, is_source).as_str())
}

fn list_connectors(args: &Value) -> Result<String, String> {
    let filter = args.get("kind").and_then(Value::as_str).unwrap_or("all");
    let want = |c: &str| filter == "all" || filter == c;

    let mut out = json!({});
    let obj = out.as_object_mut().unwrap();
    if want("source") {
        let sources: Vec<Value> = crate::registry::source_descriptions()
            .into_iter()
            .map(|(name, desc)| json!({ "name": name, "description": desc, "tier": tier_of(name, true) }))
            .collect();
        obj.insert("sources".into(), json!(sources));
    }
    if want("sink") {
        let sinks: Vec<Value> = crate::registry::sink_descriptions()
            .into_iter()
            .map(|(name, desc)| json!({ "name": name, "description": desc, "tier": tier_of(name, false) }))
            .collect();
        obj.insert("sinks".into(), json!(sinks));
    }
    if want("transform") {
        let transforms: Vec<Value> = crate::transforms::transform_descriptions()
            .into_iter()
            .map(|(name, desc)| json!({ "name": name, "description": desc }))
            .collect();
        obj.insert("transforms".into(), json!(transforms));
    }
    if want("state") {
        obj.insert(
            "state_stores".into(),
            json!(crate::state::available_state_kinds()),
        );
    }
    Ok(pretty(&out))
}

fn get_connector_schema(args: &Value) -> Result<String, String> {
    let kind = str_arg(args, "kind")?;
    let name = str_arg(args, "name")?;
    use crate::commands::schema::{SchemaTargetId, TargetClass, target_schema};
    let class = match kind {
        "source" => TargetClass::Source,
        "sink" => TargetClass::Sink,
        "transform" => TargetClass::Transform,
        other => return Err(format!("kind must be source|sink|transform, got '{other}'")),
    };
    let schema = target_schema(&SchemaTargetId::new(class, name)).map_err(|e| e.to_string())?;
    Ok(pretty(&schema))
}

fn scaffold_config(args: &Value) -> Result<String, String> {
    let source = str_arg(args, "source")?;
    let sink = str_arg(args, "sink")?;
    let name = super::args::opt_str(args, "name")?.unwrap_or("pipeline");
    // The name is written into the scaffold as a bare YAML scalar, so it may
    // not carry a newline, colon or any character that changes the document.
    let valid_name = !name.is_empty()
        && name.len() <= 64
        && name.starts_with(|c: char| c.is_ascii_alphanumeric())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if !valid_name {
        return Err(
            "invalid arguments: name: must be 1-64 characters of letters, digits, '.', '_' or '-', \
             starting with a letter or digit"
                .into(),
        );
    }

    let src_schema = crate::registry::source_schema(source).map_err(|e| e.to_string())?;
    let sink_schema = crate::registry::sink_schema(sink).map_err(|e| e.to_string())?;
    let src_yaml = crate::init_template::schema_to_yaml_template(&src_schema, 6);
    let sink_yaml = crate::init_template::schema_to_yaml_template(&sink_schema, 6);

    Ok(format!(
        "version: 1\nname: {name}\npipeline:\n  source:\n    type: {source}\n    config:\n{src_yaml}\n  sink:\n    type: {sink}\n    config:\n{sink_yaml}"
    ))
}

/// Parse an inline config document, mirroring the file-load pipeline: resolve
/// `${env:}` / `${file:}` / `${secret:}` per scalar, bind `${param.*}`, then take
/// the typed path. YAML is a JSON superset, so one parser handles both wire
/// formats.
///
/// `mode` decides what an unsupplied `required` param means: `Placeholder` for
/// the read-only introspection tools (a parameterized config still validates),
/// `Strict` where the config is about to actually run.
///
/// `screen` (a caller-supplied config on a server) re-screens the document
/// after binding, since a param default can name a subprocess connector or a
/// protected secret that the raw document only holds as `${param.*}`.
async fn parse_config_with(
    text: &str,
    mode: crate::params::BindMode,
    screen: Option<crate::serve::load::BodyOrigin>,
) -> Result<PipelineConfig, String> {
    let mut doc: Value = crate::yaml::from_str(text).map_err(|e| e.to_string())?;
    crate::interpolate::interpolate_value(&mut doc).map_err(|e| e.to_string())?;
    crate::params::bind_document(&mut doc, &Default::default(), mode).map_err(|e| e.to_string())?;
    if let Some(origin) = screen {
        crate::serve::load::screen_document(&doc, origin)
            .map_err(|e| e.api_error().error.message)?;
    }
    let mut cfg = PipelineConfig::from_value(doc).map_err(|e| e.to_string())?;
    if screen.is_some_and(crate::serve::load::BodyOrigin::confines_sql) {
        crate::serve::load::confine_sql(&mut cfg);
    }
    // A trusted client's config resolves `${vault:}` / `${aws-sm:}` /
    // `${gcp-sm:}` / `${azure-kv:}` as `faucet validate` does, so validate and
    // preview see the values a run would. A caller's config keeps them refused
    // by the screen above (#1190 MCP-L13).
    if screen.is_none() {
        crate::secrets::resolve_secrets(&mut cfg)
            .await
            .map_err(|e| crate::secrets::registry::redact_message(&e.to_string()))?;
    }
    Ok(cfg)
}

/// Refuse a caller-supplied config whose expanded rows point a local-file
/// connector at a system tree or a server credential file.
fn screen_paths(
    ctx: &McpContext,
    cfg: &PipelineConfig,
    nodes: &mut [crate::expand::ExpandedNode],
) -> Result<(), String> {
    match ctx.submitted {
        Some(origin) => {
            let refs = crate::serve::references::installed().for_origin(origin, None);
            crate::serve::load::screen_expanded(cfg, nodes, origin, &refs)
                .map_err(|e| e.api_error().error.message)
        }
        None => Ok(()),
    }
}

/// Refuse a caller-supplied config the server would refuse on `POST /v1/runs`:
/// one that reads the server's own credentials, or (without
/// `--allow-subprocess-connectors`) uses a subprocess connector.
fn screen_config(ctx: &McpContext, text: &str) -> Result<(), String> {
    let Some(origin) = ctx.submitted else {
        return Ok(());
    };
    let doc: Value = crate::yaml::from_str(text).map_err(|e| e.to_string())?;
    crate::serve::load::screen_document(&doc, origin).map_err(|e| e.api_error().error.message)
}

/// Read-only introspection: a config whose required params arrive later still
/// validates, against type-shaped placeholders.
async fn parse_config(ctx: &McpContext, text: &str) -> Result<PipelineConfig, String> {
    parse_config_with(text, crate::params::BindMode::Placeholder, ctx.submitted).await
}

async fn validate_config(ctx: &McpContext, args: &Value) -> Result<String, String> {
    let text = str_arg(args, "config")?;
    screen_config(ctx, text)?;
    let cfg = parse_config(ctx, text).await?;

    if crate::topology::is_topology(&cfg) {
        screen_paths(ctx, &cfg, &mut [])?;
        // Offline: building the connectors would connect and create files (#844).
        let topo = crate::topology::validate_topology(&cfg)
            .await
            .map_err(|e| e.to_string())?;
        return Ok(pretty(&json!({
            "valid": true,
            "mode": "topology",
            "nodes": topo.nodes().iter().map(|n| json!({"id": n.id, "kind": n.kind.kind_str()})).collect::<Vec<_>>(),
            "edges": topo.edges().len(),
        })));
    }

    let mut nodes = crate::expand::expand(&cfg).map_err(|e| e.to_string())?;
    screen_paths(ctx, &cfg, &mut nodes)?;
    // Compile every row's transform chain, as `faucet validate` does: a
    // known transform with bad arguments must not pass (#1168 R271).
    crate::commands::validate::check_transforms(&nodes).map_err(|e| e.to_string())?;
    let rows: Vec<Value> = nodes
        .iter()
        .map(|n| {
            json!({
                "id": n.id,
                "source": n.source.kind,
                "sink": n.sink.kind,
                "transforms": n.transforms.len(),
            })
        })
        .collect();
    Ok(pretty(&json!({
        "valid": true,
        "mode": "matrix",
        "name": cfg.name,
        "rows": rows,
    })))
}

/// Preview a config. A caller's config is sampled under the caller reference
/// policy, so every request its source decides at run time (a next-page link
/// from a response, a discovery or poll URL) is checked, not only the URLs
/// written in the config.
async fn preview(ctx: &McpContext, args: &Value) -> Result<String, String> {
    match ctx.submitted {
        Some(origin) => {
            let policy =
                std::sync::Arc::new(crate::serve::references::installed().for_origin(origin, None));
            faucet_core::http::with_reference_policy(policy, preview_unscoped(ctx, args)).await
        }
        None => preview_unscoped(ctx, args).await,
    }
}

async fn preview_unscoped(ctx: &McpContext, args: &Value) -> Result<String, String> {
    use faucet_core::stage::compile_stage;

    let text = str_arg(args, "config")?;
    let limit = args
        .get("limit")
        .and_then(Value::as_u64)
        .map(|n| (n as usize).clamp(1, PREVIEW_MAX))
        .unwrap_or(10);

    screen_config(ctx, text)?;
    let cfg = parse_config(ctx, text).await?;
    // The config's own `auth:` catalog, so a connector naming a provider by
    // `auth: { ref }` previews as it runs; a caller's providers meet the
    // caller reference policy first (#1168 R269).
    let own_auth;
    let auth = match &cfg.auth {
        Some(_) => {
            if let Some(origin) = ctx.submitted {
                crate::serve::load::screen_auth_catalog(
                    &cfg,
                    &crate::serve::references::installed().for_origin(origin, None),
                )
                .map_err(|e| e.api_error().error.message)?;
            }
            own_auth = crate::auth_catalog::build_auth_catalog(cfg.auth.as_ref())
                .map_err(|e| e.to_string())?;
            &own_auth
        }
        None => &ctx.auth,
    };
    if crate::topology::is_topology(&cfg) {
        screen_paths(ctx, &cfg, &mut [])?;
        return crate::topology::preview_to_string(&cfg, auth, limit)
            .await
            .map_err(|e| e.to_string());
    }

    let mut nodes = crate::expand::expand(&cfg).map_err(|e| e.to_string())?;
    screen_paths(ctx, &cfg, &mut nodes)?;
    // The rows a `selection` picks (a dry run's), not the matrix's first.
    if let Some(sel) = selection_arg(args)? {
        nodes = sel
            .apply_resolved(&cfg, nodes, auth)
            .await
            .map_err(|e| e.to_string())?;
    }
    let first_root = nodes
        .iter()
        .find(|n| matches!(n.role, crate::expand::NodeRole::Root))
        .ok_or_else(|| "no root row to preview".to_string())?;

    let mut source_cfg = first_root.source.config.clone();
    crate::preview_sample::bound_batch_size(&first_root.source.kind, &mut source_cfg, limit);
    let source = crate::registry::build_source(&first_root.source.kind, source_cfg, auth, None)
        .await
        .map_err(|e| e.to_string())?;
    let stages =
        crate::transforms::compile_transforms(&first_root.transforms).map_err(|e| e.to_string())?;
    let compiled = stages
        .iter()
        .map(compile_stage)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    let sample = crate::preview_sample::sample(
        source.as_ref(),
        &compiled,
        limit,
        crate::preview_sample::PREVIEW_TIMEOUT,
    )
    .await
    .map_err(|e| e.to_string())?;
    #[cfg(feature = "masking")]
    let records = crate::preview_sample::mask(sample.records, first_root.masking.as_ref())
        .map_err(|e| e.to_string())?;
    #[cfg(not(feature = "masking"))]
    let records = sample.records;
    let mut budget = crate::preview_sample::MAX_PREVIEW_BYTES;
    let (records, omitted) = crate::preview_sample::cap_records(records, &mut budget);
    let mut doc = json!({
        "row": first_root.id,
        "count": records.len(),
        "records": records,
    });
    if omitted > 0 {
        doc["truncated"] = Value::Bool(true);
        doc["omitted_records"] = json!(omitted);
    }
    if sample.timed_out {
        doc["timed_out"] = Value::Bool(true);
    }
    Ok(pretty(&doc))
}

/// Refuse a config that writes to stdout while stdout carries the protocol
/// (#1190 MCP-M3, platforms that cannot move fd 1): a `stdout` sink on any
/// row, the DLQ, or a topology sink node.
async fn refuse_stdout_sinks(ctx: &McpContext, text: &str) -> Result<(), String> {
    let cfg = parse_config(ctx, text).await?;
    let dlq_stdout = cfg
        .pipeline
        .dlq
        .as_ref()
        .is_some_and(|d| d.sink.kind == "stdout");
    let sink_stdout = if crate::topology::is_topology(&cfg) {
        crate::topology::sink_node_kinds(&cfg)
            .iter()
            .any(|k| k == "stdout")
    } else {
        crate::expand::expand(&cfg)
            .map_err(|e| e.to_string())?
            .iter()
            .any(|n| {
                n.sink.kind == "stdout" || n.dlq.as_ref().is_some_and(|d| d.sink.kind == "stdout")
            })
    };
    if dlq_stdout || sink_stdout {
        return Err(
            "this MCP server's stdout carries the JSON-RPC protocol on this platform, \
                    so a config whose sink or dead-letter sink is `stdout` is refused; \
                    write to a file or another sink instead"
                .to_string(),
        );
    }
    Ok(())
}

/// The rows a `selection` picks must exist and be runnable together, exactly
/// as a real run checks them (a dry run applies the same gate).
async fn check_selection(
    ctx: &McpContext,
    args: &Value,
    selection: Option<&crate::select::SelectionRequest>,
) -> Result<(), String> {
    let Some(sel) = selection else {
        return Ok(());
    };
    let text = str_arg(args, "config")?;
    let cfg = parse_config(ctx, text).await?;
    if crate::topology::is_topology(&cfg) {
        return Err(crate::select::TOPOLOGY_REFUSAL.to_string());
    }
    let nodes = crate::expand::expand(&cfg).map_err(|e| e.to_string())?;
    let own_auth;
    let auth = match &cfg.auth {
        Some(_) => {
            own_auth = crate::auth_catalog::build_auth_catalog(cfg.auth.as_ref())
                .map_err(|e| e.to_string())?;
            &own_auth
        }
        None => &ctx.auth,
    };
    sel.apply_resolved(&cfg, nodes, auth)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// The optional `depends_on` argument (#960).
fn depends_on_arg(args: &Value) -> Result<Option<crate::run_deps::RunDependencies>, String> {
    match args.get("depends_on") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => serde_json::from_value(v.clone())
            .map(Some)
            .map_err(|e| format!("depends_on: {e}")),
    }
}

/// The optional `selection` argument (#741).
fn selection_arg(args: &Value) -> Result<Option<crate::select::SelectionRequest>, String> {
    match args.get("selection") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => serde_json::from_value(v.clone())
            .map(Some)
            .map_err(|e| format!("selection: {e}")),
    }
}

async fn run_pipeline(ctx: &McpContext, args: &Value) -> Result<String, String> {
    let text = str_arg(args, "config")?;
    screen_config(ctx, text)?;
    let selection = selection_arg(args)?;
    let dry_run = super::args::flag(args, "dry_run")?;

    if dry_run {
        // A dry run checks what a real run would run: the `depends_on`
        // rewrite and the row selection are applied first, and either one
        // failing is a tool error, not a skipped preview (#1190 MCP-L4).
        let deps = depends_on_arg(args)?.filter(|d| !d.is_empty());
        let rewritten = match &deps {
            Some(d) => d.apply_to_text(text, false).map_err(|e| e.to_string())?,
            None => None,
        };
        let _slot = config_tool_slot().await;
        let mut dry = args.clone();
        if let (Some(t), Some(obj)) = (rewritten, dry.as_object_mut()) {
            obj.insert("config".into(), Value::String(t));
        }
        let mut report = validate_config(ctx, &dry).await?;
        check_selection(ctx, &dry, selection.as_ref()).await?;
        report.push_str("\n\n-- preview --\n");
        // A preview that cannot connect is a finding, reported structurally
        // and redacted (it can quote a URL or a driver message), not prose.
        match preview(ctx, &dry).await {
            Ok(sample) => report.push_str(&sample),
            Err(e) => report.push_str(&pretty(&json!({
                "preview": {
                    "status": "failed",
                    "error": crate::secrets::registry::redact_message(&e),
                }
            }))),
        }
        return Ok(report);
    }

    if let Some(server) = &ctx.server {
        let mut req = json!({
            "config": text,
            "config_format": args.get("config_format").cloned().unwrap_or(json!("yaml")),
        });
        for key in [
            "name",
            "labels",
            "timeout_secs",
            "clock",
            "selection",
            "depends_on",
            "pool",
            "idempotency_key",
        ] {
            if let Some(v) = args.get(key).filter(|v| !v.is_null()) {
                req[key] = v.clone();
            }
        }
        let req: crate::serve::runner::SubmitRequest =
            serde_json::from_value(req).map_err(|e| format!("invalid arguments: {e}"))?;
        let principal = crate::runtime::Principal::caller(&server.state, server.actor.clone());
        let outcome = crate::runtime::server::submit(
            &server.state,
            &principal,
            req,
            crate::runtime::server::Approval::Required,
        )
        .await
        .map_err(|e| e.api_error().error.message)?;
        return Ok(pretty(&match outcome {
            crate::serve::runner::SubmitOutcome::Accepted(r) => json!(r),
            crate::serve::runner::SubmitOutcome::PendingApproval(c) => {
                crate::serve::runner::pending_approval_body(&c)
            }
        }));
    }

    let deps = depends_on_arg(args)?.filter(|d| !d.is_empty());
    let rewritten = match &deps {
        Some(d) => d.apply_to_text(text, false).map_err(|e| e.to_string())?,
        None => None,
    };
    let text = rewritten.as_deref().unwrap_or(text);
    if ctx.protect_stdout {
        refuse_stdout_sinks(ctx, text).await?;
    }
    let summary =
        crate::run_from_yaml_str_cancellable(text, selection.as_ref(), super::call_cancel())
            .await
            .map_err(|e| e.to_string())?;
    let failed = summary.failure_count();
    let total: usize = summary.invocations.iter().map(|i| i.records_written).sum();
    let doc = json!({
        "selection": selection.as_ref().map(|s| s.canonical()),
        "depends_on": deps.as_ref().map(|d| d.canonical()),
        "invocations": summary.invocations.len(),
        "ok": invocations_ok(&summary),
        "failed": failed,
        "skipped": summary.skipped_count(),
        "failures": failure_list(&summary),
        "records_written": total,
    });
    if failed > 0 {
        return Err(format!(
            "pipeline had {failed} failed invocation(s): {}",
            pretty(&doc)
        ));
    }
    Ok(pretty(&doc))
}

/// Invocations that ran and succeeded: neither failed nor skipped (a row
/// skipped because its parent or dependency failed did not succeed).
fn invocations_ok(summary: &crate::executor::RunSummary) -> usize {
    summary
        .invocations
        .len()
        .saturating_sub(summary.failure_count() + summary.skipped_count())
}

/// Each failed invocation with its cause, redacted: a run that failed reports
/// why, not only how many.
fn failure_list(summary: &crate::executor::RunSummary) -> Vec<Value> {
    summary
        .invocations
        .iter()
        .filter(|i| {
            i.error.is_some() && i.error_kind != Some(crate::executor::InvocationErrorKind::Skipped)
        })
        .map(|i| {
            json!({
                "id": i.row_id,
                "error": i.error.as_deref().map(crate::secrets::registry::redact_message),
                "error_kind": i.error_kind.map(|k| format!("{k:?}")),
            })
        })
        .collect()
}

#[cfg(feature = "templates")]
/// Who a lifecycle change is attributed to: the calling principal on
/// `faucet serve --mcp` (#789 SERVE-32), `mcp` on the local stdio transport.
fn actor_name(ctx: &McpContext) -> String {
    ctx.server
        .as_ref()
        .map(|s| s.actor.principal.clone())
        .unwrap_or_else(|| "mcp".to_string())
}

fn pretty(v: &Value) -> String {
    serde_json::to_string_pretty(v).unwrap_or_else(|_| v.to_string())
}

// ── Pipeline template tools (#444) ──────────────────────────────────────────

/// Shared refusal text for a mutating template tool on a read-only server.
#[cfg(feature = "templates")]
const MUTATION_GATE: &str =
    "this tool is disabled; start the MCP server with --allow-mutations to enable mutating tools";

/// Refusal text for the template-lifecycle tools when the caller is not an admin.
const TEMPLATE_ADMIN_GATE: &str = "managing templates (register, launch, roll back, deprecate) \
     is admin-only; an operator can run registered templates with run_template";

/// Refusal text for the config-executing tools when the caller lacks the scope.
/// Phrased for the HTTP transport, which is the only place the gate closes.
const CONFIG_EXEC_GATE: &str = "this tool acts on a config you supply — it resolves \
     ${env:}/${file:}/${secret:} on the server and builds the connectors you name — so it \
     requires the same scope as POST /v1/doctor (role `operator` or `admin`), not a read-only \
     token";

/// The wired template registry, or a tool error explaining how to wire one.
#[cfg(feature = "templates")]
fn template_store(ctx: &McpContext) -> Result<&crate::templates::TemplateStore, String> {
    ctx.templates.as_ref().ok_or_else(|| {
        "no pipeline-template registry is configured — start `faucet mcp --template-store \
         <url>`, or use the /mcp route of a `faucet serve --mcp` whose --history backend holds \
         the registry"
            .to_string()
    })
}

/// The server and caller the feed tools read as: only on a server
/// transport, and only for a caller that may read feeds.
#[cfg(feature = "feeds")]
fn feeds_reader(ctx: &McpContext) -> Option<&crate::mcp::ChangeProposer> {
    ctx.server.as_ref().filter(|s| {
        s.actor
            .role
            .grants(crate::serve::rbac::Permission::FeedRead)
    })
}

/// `list_feeds` / `get_feed`: what `GET /v1/feeds[/{name}]` answers, for
/// the caller's tenant scope.
#[cfg(feature = "feeds")]
async fn feed_tool(ctx: &McpContext, tool: &str, args: &Value) -> Result<String, String> {
    use crate::serve::feeds::service;
    let server = feeds_reader(ctx).ok_or_else(|| {
        format!("{tool} is only available on a server transport (faucet serve --mcp) to a caller that may read feeds")
    })?;
    let tenant = args.get("tenant").and_then(Value::as_str);
    let message = |e: crate::serve::error::ServeError| e.api_error().error.message;
    let out = if tool == "list_feeds" {
        let after = crate::mcp::args::opt_str(args, "after")?.map(str::to_string);
        let limit = match crate::mcp::args::opt_u64(args, "limit")? {
            Some(n) if (1..=200).contains(&n) => Some(n as usize),
            Some(_) => return Err("limit: expected an integer from 1 to 200".into()),
            None => None,
        };
        let list = service::overview(
            &server.state,
            &server.actor,
            tenant,
            service::Page { after, limit },
        )
        .await
        .map_err(message)?;
        serde_json::to_string_pretty(&list)
    } else {
        let name = args
            .get("name")
            .and_then(Value::as_str)
            .ok_or("get_feed needs `name`")?;
        let feed = service::get(&server.state, &server.actor, tenant, name)
            .await
            .map_err(message)?;
        serde_json::to_string_pretty(&feed)
    };
    out.map_err(|e| e.to_string())
}

#[cfg(feature = "templates")]
async fn list_templates(ctx: &McpContext) -> Result<String, String> {
    let store = template_store(ctx)?;
    let mut templates = crate::templates::list_with_state(store)
        .await
        .map_err(|e| e.to_string())?;
    for t in &mut templates {
        crate::params::hide_secret_defaults(&mut t.params);
    }
    Ok(pretty(&json!({
        "count": templates.len(),
        "templates": templates,
    })))
}

/// Read the optional `version` argument: a number, or one of the closed set of
/// named channels. Absent = `stable` (the *launched* version), so an agent that
/// never mentions versions rides releases rather than picking up every new
/// registration.
#[cfg(feature = "templates")]
fn version_arg(args: &Value) -> Result<crate::serve::history::templates::VersionSelector, String> {
    use crate::serve::history::templates::VersionSelector;
    match args.get("version") {
        None | Some(Value::Null) => Ok(VersionSelector::default()),
        Some(v) => serde_json::from_value::<VersionSelector>(v.clone()).map_err(|e| e.to_string()),
    }
}

/// Resolve the `version` argument against the registry (every channel, derived or
/// assigned, needs a lookup — nothing falls back to "the newest build").
#[cfg(feature = "templates")]
async fn resolved_version_arg(
    store: &crate::templates::TemplateStore,
    id: &str,
    args: &Value,
) -> Result<u32, String> {
    crate::templates::resolve_version(store, id, version_arg(args)?)
        .await
        .map_err(|e| e.to_string())
}

#[cfg(feature = "templates")]
async fn get_template(ctx: &McpContext, args: &Value) -> Result<String, String> {
    let store = template_store(ctx)?;
    let id = str_arg(args, "id")?;
    let state = crate::templates::template_state(store, id)
        .await
        .map_err(|e| e.to_string())?;
    let version = crate::templates::resolve_in_state(id, version_arg(args)?, &state)
        .map_err(|e| e.to_string())?;
    let mut record = store
        .template_get(id, Some(version))
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("no pipeline template '{id}'"))?;
    crate::params::hide_secret_defaults(&mut record.params);
    let body_withheld = !ctx.allow_template_admin;
    if body_withheld {
        record.body.clear();
    }
    let launches = store
        .template_launches(id)
        .await
        .map_err(|e| e.to_string())?;
    Ok(pretty(&json!({
        "template": record,
        "state": state,
        "is_stable": state.stable == Some(record.version),
        "launches": launches,
        "body_withheld": body_withheld,
    })))
}

/// Read the optional `tags` array, validating each against the closed channel set.
#[cfg(feature = "templates")]
fn tags_arg(args: &Value) -> Result<Vec<crate::serve::history::templates::VersionChannel>, String> {
    use crate::serve::history::templates::VersionChannel;
    let Some(list) = args.get("tags").and_then(Value::as_array) else {
        return Ok(Vec::new());
    };
    list.iter()
        .map(|v| {
            v.as_str()
                .ok_or_else(|| "each `tags` entry must be a channel name".to_string())
                .and_then(|s| VersionChannel::parse(s).map_err(|e| e.to_string()))
        })
        .collect()
}

/// Write the audit row the HTTP handler writes for the same action, when the
/// tool runs on a server transport (the stdio transport has no audit log).
#[cfg(feature = "templates")]
async fn audit_template(ctx: &McpContext, action: &str, target: String, outcome: &str) {
    if let Some(server) = &ctx.server {
        crate::serve::audit::write_target(&server.state, &server.actor, action, target, outcome)
            .await;
    }
}

/// `refused` for a version the test gate turned away, `error` for the rest.
#[cfg(feature = "templates")]
fn template_outcome(e: &crate::error::CliError) -> &'static str {
    if matches!(e, crate::error::CliError::VersionNotPassing { .. }) {
        "refused"
    } else {
        "error"
    }
}

#[cfg(feature = "templates")]
async fn register_template(ctx: &McpContext, args: &Value) -> Result<String, String> {
    use crate::templates::RegisterRequest;
    let store = template_store(ctx)?;
    let config = str_arg(args, "config")?;
    let mut registered = crate::templates::register_staged(
        store,
        RegisterRequest {
            id: args.get("id").and_then(Value::as_str).map(str::to_string),
            body: config.to_string(),
            // MCP always hands over an inline document; YAML parses JSON too.
            format: crate::serve::load::ConfigFormat::Yaml,
            description: args
                .get("description")
                .and_then(Value::as_str)
                .map(str::to_string),
            tags: tags_arg(args)?,
            launch: super::args::flag(args, "launch")?,
            created_by: Some(actor_name(ctx)),
        },
    )
    .await
    .map_err(|e| e.to_string())?;
    tracing::info!(
        template = %registered.record.id,
        version = registered.record.version,
        actor = %actor_name(ctx),
        "registered pipeline template"
    );
    if let Some(server) = &ctx.server {
        crate::serve::audit::write_target(
            &server.state,
            &server.actor,
            "template.register",
            format!(
                "template:{}@{}",
                registered.record.id, registered.record.version
            ),
            "ok",
        )
        .await;
    }
    if let Some(e) = registered.after.take() {
        // A refused test run, channel or launch after the version was stored
        // is audited under that step's action, as `POST /v1/templates` does.
        let outcome = if matches!(e, crate::error::CliError::VersionNotPassing { .. }) {
            "refused"
        } else {
            "error"
        };
        let stage = registered
            .after_stage
            .unwrap_or(crate::templates::RegistrationStage::Channel);
        audit_template(
            ctx,
            stage.audit_action(),
            format!(
                "template:{}@{}",
                registered.record.id, registered.record.version
            ),
            outcome,
        )
        .await;
        return Err(e.to_string());
    }
    let mut summary = registered.record.summary();
    if let Some(server) = &ctx.server {
        summary.warnings.extend(
            crate::serve::handlers::templates::register_warnings(&server.state, &registered.record)
                .await,
        );
    }
    Ok(pretty(&json!({
        "registered": summary,
        "tests": registered.tests,
        "tests_inherited_from": registered.tests_inherited_from,
        "companions_retested": registered.companions_retested,
    })))
}

#[cfg(feature = "templates")]
async fn test_template(ctx: &McpContext, args: &Value) -> Result<String, String> {
    use crate::serve::history::templates::VersionSelector;
    let store = template_store(ctx)?;
    let id = str_arg(args, "id")?;
    let target = match args.get("version") {
        None | Some(Value::Null) => VersionSelector::newest(),
        Some(_) => version_arg(args)?,
    };
    let version = crate::templates::resolve_version(store, id, target)
        .await
        .map_err(|e| e.to_string())?;
    let result = crate::templates::bundle::test_version(store, id, version, Some(&actor_name(ctx)))
        .await
        .map_err(|e| e.to_string())?;
    audit_template(
        ctx,
        "template.test",
        format!("template:{id}@{version}"),
        if result.passed { "ok" } else { "failed" },
    )
    .await;
    Ok(pretty(&json!(result)))
}

#[cfg(feature = "templates")]
async fn launch_template(ctx: &McpContext, args: &Value) -> Result<String, String> {
    use crate::serve::history::templates::VersionSelector;
    let store = template_store(ctx)?;
    let id = str_arg(args, "id")?;
    let target = match args.get("version") {
        None | Some(Value::Null) => VersionSelector::newest(),
        Some(_) => version_arg(args)?,
    };
    let outcome = match crate::templates::launch(store, id, target, Some(&actor_name(ctx))).await {
        Ok(o) => o,
        Err(e) => {
            if let crate::error::CliError::VersionNotPassing { version, .. } = &e {
                audit_template(
                    ctx,
                    "template.launch",
                    format!("template:{id}@{version}"),
                    template_outcome(&e),
                )
                .await;
            }
            return Err(e.to_string());
        }
    };
    audit_template(
        ctx,
        "template.launch",
        format!("template:{id}@{}", outcome.version),
        "ok",
    )
    .await;
    Ok(pretty(&json!({
        "id": id,
        "version": outcome.version,
        "replaced": outcome.replaced,
        "already_launched": outcome.already_launched,
        "first_launch": outcome.first_launch,
        "tests": outcome.tests,
    })))
}

#[cfg(feature = "templates")]
async fn rollback_template(ctx: &McpContext, args: &Value) -> Result<String, String> {
    let store = template_store(ctx)?;
    let id = str_arg(args, "id")?;
    let outcome = match crate::templates::rollback(store, id, Some(&actor_name(ctx))).await {
        Ok(o) => o,
        Err(e) => {
            if let crate::error::CliError::VersionNotPassing { version, .. } = &e {
                audit_template(
                    ctx,
                    "template.rollback",
                    format!("template:{id}@{version}"),
                    template_outcome(&e),
                )
                .await;
            }
            return Err(e.to_string());
        }
    };
    audit_template(
        ctx,
        "template.rollback",
        format!("template:{id}@{}", outcome.version),
        "ok",
    )
    .await;
    Ok(pretty(&json!({
        "id": id,
        "version": outcome.version,
        "replaced": outcome.replaced,
        "tests": outcome.tests,
    })))
}

#[cfg(feature = "templates")]
async fn deprecate_template(ctx: &McpContext, args: &Value) -> Result<String, String> {
    let store = template_store(ctx)?;
    let id = str_arg(args, "id")?;
    let undo = super::args::flag(args, "undo")?;
    let reason = args
        .get("reason")
        .and_then(Value::as_str)
        .map(str::to_string);
    let status = crate::templates::set_deprecated(store, id, reason, Some(&actor_name(ctx)), !undo)
        .await
        .map_err(|e| e.to_string())?;
    audit_template(
        ctx,
        if undo {
            "template.undeprecate"
        } else {
            "template.deprecate"
        },
        format!("template:{id}"),
        "ok",
    )
    .await;
    Ok(pretty(&json!({ "id": id, "status": status.as_str() })))
}

#[cfg(feature = "templates")]
async fn list_template_rows(ctx: &McpContext, args: &Value) -> Result<String, String> {
    let store = template_store(ctx)?;
    let id = str_arg(args, "id")?;
    let version = resolved_version_arg(store, id, args).await?;
    let sink = args.get("sink").and_then(Value::as_str);
    let sink_version = match sink {
        Some(sid) => {
            let sel = match args.get("sink_version") {
                None | Some(Value::Null) => Default::default(),
                Some(v) => serde_json::from_value(v.clone()).map_err(|e| e.to_string())?,
            };
            Some(
                crate::templates::resolve_version(store, sid, sel)
                    .await
                    .map_err(|e| e.to_string())?,
            )
        }
        None => None,
    };
    let selection = selection_arg(args)?;
    let params: crate::params::SuppliedParams = match args.get("params") {
        None | Some(Value::Null) => Default::default(),
        Some(v) => serde_json::from_value(v.clone())
            .map_err(|e| format!("`params` must be an object of param values: {e}"))?,
    };
    let tenant = match ctx.server.as_ref().and_then(|s| s.actor.tenant.as_deref()) {
        Some(t) => Some(crate::templates::rows::tenant_values(store, t).await),
        None => None,
    };
    let report = crate::templates::rows::list_rows(
        store,
        crate::templates::rows::RowsQuery {
            id,
            version,
            sink: sink.zip(sink_version),
            overlay: None,
            selection: selection.as_ref(),
            state: true,
            tenant: tenant.as_ref(),
            params: Some(&params),
        },
    )
    .await
    .map_err(|e| e.to_string())?;
    serde_json::to_string_pretty(&report).map_err(|e| e.to_string())
}

#[cfg(feature = "templates")]
async fn run_template(ctx: &McpContext, args: &Value) -> Result<String, String> {
    let store = template_store(ctx)?;
    let id = str_arg(args, "id")?;
    let state = crate::templates::template_state(store, id)
        .await
        .map_err(|e| e.to_string())?;
    let version = crate::templates::resolve_in_state(id, version_arg(args)?, &state)
        .map_err(|e| e.to_string())?;
    let deprecated = crate::templates::deprecation_warning(&state, version);
    let dry_run = super::args::flag(args, "dry_run")?;
    let supplied: crate::params::SuppliedParams = super::args::opt_object(args, "params")?
        .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .unwrap_or_default();
    let env: std::collections::BTreeMap<String, String> =
        super::args::opt_string_map(args, "env")?.unwrap_or_default();

    let sink = crate::templates::SinkChoice {
        id: super::args::opt_str(args, "sink")?.map(str::to_string),
        version: match args.get("sink_version") {
            None | Some(Value::Null) => Default::default(),
            Some(v) => serde_json::from_value(v.clone()).map_err(|e| e.to_string())?,
        },
        overlay: match args.get("overlay") {
            None | Some(Value::Null) => None,
            Some(Value::String(id)) => Some(crate::templates::OverlayChoice::Registered {
                id: id.clone(),
                version: match args.get("overlay_version") {
                    None | Some(Value::Null) => Default::default(),
                    Some(v) => serde_json::from_value(v.clone()).map_err(|e| e.to_string())?,
                },
            }),
            Some(v @ Value::Object(_)) => Some(crate::templates::OverlayChoice::Inline(v.clone())),
            Some(_) => return Err("`overlay` must be a deployment id or a mapping".into()),
        },
        allow_untested: super::args::flag(args, "allow_untested")?,
    };
    let selection = selection_arg(args)?;
    let depends_on = depends_on_arg(args)?;
    if let Some(server) = &ctx.server {
        if !dry_run {
            let pool = super::args::opt_str(args, "pool")?.map(str::to_string);
            let idempotency_key =
                super::args::opt_str(args, "idempotency_key")?.map(str::to_string);
            return run_template_on_server(
                server,
                id,
                version,
                supplied,
                env,
                sink,
                selection,
                depends_on,
                pool,
                idempotency_key,
            )
            .await;
        }
        // A dry run on a server checks the request's own inputs exactly as a
        // real run does before materializing anything with them.
        crate::runtime::server::screen_template_inputs(
            &server.state,
            &crate::runtime::Principal::new(server.actor.clone(), crate::runtime::Origin::Trusted),
            id,
            &env,
            sink.allow_untested,
            sink.overlay.as_ref(),
        )
        .await
        .map_err(|e| e.api_error().error.message)?;
    }
    let materialized = crate::templates::materialize_for_run_selected(
        store,
        id,
        version,
        &sink,
        &supplied,
        &env,
        // The MCP tool runs the pipeline in this process; nothing is persisted.
        crate::templates::Materialize::Local,
        selection.as_ref(),
        depends_on.as_ref(),
    )
    .await
    .map_err(|e| e.to_string())?;
    let untested = materialized.untested.map(|s| s.as_str());
    if let Some(status) = untested {
        tracing::warn!(
            template = %materialized.template_id,
            version = materialized.version,
            status,
            "running a template version whose tests are not passing because of allow_untested"
        );
    }

    if dry_run {
        // Validate the materialized config without touching a sink, and never
        // echo the body — a secret param value would be in it.
        let cfg =
            parse_config_with(&materialized.body, crate::params::BindMode::Strict, None).await?;
        // On a server, a dry run loads the body exactly as the run would: the
        // caller's param values meet the caller reference policy, and a
        // tenant's connections and `${tenant.*}` values are bound, so a
        // selection that discovers through a tenant connection resolves as the
        // real submission does (#1168 R270).
        let nodes = if let Some(server) = &ctx.server {
            let principal = crate::runtime::Principal::new(
                server.actor.clone(),
                crate::runtime::Origin::Trusted,
            );
            let sub = crate::runtime::server::Submission {
                caller_fields: Some(&materialized.caller_fields),
                ..crate::runtime::server::Submission::new(
                    &materialized.body,
                    crate::serve::load::ConfigFormat::Json,
                )
                .selected(materialized.selection.as_ref())
                .for_run()
            };
            crate::runtime::server::load(&server.state, &principal, sub)
                .await
                .map_err(|e| e.api_error().error.message)?
                .nodes
        } else {
            let mut nodes = crate::expand::expand(&cfg).map_err(|e| e.to_string())?;
            if let Some(sel) = &materialized.selection {
                let auth = crate::auth_catalog::build_auth_catalog(cfg.auth.as_ref())
                    .map_err(|e| e.to_string())?;
                nodes = sel
                    .apply_resolved(&cfg, nodes, &auth)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            nodes
        };
        let run_set: Vec<String> = nodes.iter().map(|n| n.id.clone()).collect();
        let rows = nodes.len();
        return Ok(pretty(&json!({
            "template_id": materialized.template_id,
            "template_version": materialized.version,
            "sink_template": materialized.sink_id,
            "sink_template_version": materialized.sink_version,
            "streams": materialized.streams,
            "overlay": materialized.overlay_id,
            "overlay_version": materialized.overlay_version,
            "overlay_contributes": materialized.overlay_contributes,
            "warnings": materialized.warnings,
            "params": materialized.params_redacted,
            "rows": rows,
            "run_set": run_set,
            "selection": selection.as_ref().map(|s| s.canonical()),
            "depends_on": materialized.depends_on.as_ref().map(|d| d.canonical()),
            "dry_run": true,
            "deprecated": deprecated,
            "allow_untested": untested,
        })));
    }

    // The materialized body is JSON, which `run_from_yaml_str` parses (YAML is a
    // JSON superset) and takes through the ordinary run path.
    let summary = crate::run_from_yaml_str_cancellable(
        &materialized.body,
        materialized.selection.as_ref(),
        super::call_cancel(),
    )
    .await
    .map_err(|e| e.to_string())?;
    let failed = summary.failure_count();
    let total: usize = summary.invocations.iter().map(|i| i.records_written).sum();
    let doc = json!({
        "template_id": materialized.template_id,
        "template_version": materialized.version,
        "sink_template": materialized.sink_id,
        "sink_template_version": materialized.sink_version,
        "overlay": materialized.overlay_id,
        "overlay_version": materialized.overlay_version,
        "params": materialized.params_redacted,
        "selection": selection.as_ref().map(|s| s.canonical()),
        "depends_on": materialized.depends_on.as_ref().map(|d| d.canonical()),
        "invocations": summary.invocations.len(),
        "ok": invocations_ok(&summary),
        "failed": failed,
        "skipped": summary.skipped_count(),
        "failures": failure_list(&summary),
        "records_written": total,
        "deprecated": deprecated,
        "allow_untested": untested,
    });
    if failed > 0 {
        return Err(format!(
            "template run had {failed} failed invocation(s): {}",
            pretty(&doc)
        ));
    }
    Ok(pretty(&doc))
}

/// `run_template` on `faucet serve --mcp`: the same path as
/// `POST /v1/templates/{id}/runs`, as the calling principal.
#[cfg(feature = "templates")]
#[allow(clippy::too_many_arguments)]
async fn run_template_on_server(
    server: &crate::mcp::ChangeProposer,
    id: &str,
    version: u32,
    supplied: crate::params::SuppliedParams,
    env: std::collections::BTreeMap<String, String>,
    sink: crate::templates::SinkChoice,
    selection: Option<crate::select::SelectionRequest>,
    depends_on: Option<crate::run_deps::RunDependencies>,
    pool: Option<String>,
    idempotency_key: Option<String>,
) -> Result<String, String> {
    use crate::runtime::server::{TriggerOutcome, trigger_template};
    use crate::serve::handlers::templates::{OverlayRef, TriggerBody};
    use crate::serve::history::templates::VersionSelector;
    let (overlay, overlay_version) = match sink.overlay {
        Some(crate::templates::OverlayChoice::Registered { id, version }) => {
            (Some(OverlayRef::Id(id)), Some(version))
        }
        Some(crate::templates::OverlayChoice::Inline(v)) => (Some(OverlayRef::Inline(v)), None),
        None => (None, None),
    };
    let body = TriggerBody {
        params: supplied.into_iter().collect(),
        env,
        version: Some(VersionSelector::Pinned(version)),
        sink: sink.id,
        sink_version: Some(sink.version),
        overlay,
        overlay_version,
        selection,
        depends_on,
        allow_untested: sink.allow_untested,
        pool,
        // A retry after a lost response must not queue a second run
        // (#1168 R272).
        idempotency_key,
        ..Default::default()
    };
    let outcome = trigger_template(
        server.state.clone(),
        crate::runtime::Principal::new(server.actor.clone(), crate::runtime::Origin::Trusted),
        id.to_string(),
        body,
    )
    .await
    .map_err(|e| e.api_error().error.message)?;
    Ok(pretty(&match outcome {
        TriggerOutcome::Run(r) => json!(r),
        TriggerOutcome::PendingApproval(c) => crate::serve::runner::pending_approval_body(&c),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mcp::McpContext;

    /// The feed tools exist only on a server transport, for a caller that
    /// may read feeds, and answer in that caller's tenant scope.
    #[cfg(feature = "feeds")]
    #[tokio::test]
    async fn the_feed_tools_read_feeds_as_the_caller() {
        use crate::serve::rbac::{AuthContext, Role};
        let names = |c: &McpContext| -> Vec<&'static str> {
            tool_defs(c).into_iter().map(|t| t.name).collect()
        };
        let local = ctx(false);
        assert!(!names(&local).contains(&"list_feeds"));
        let refused = call_tool(&local, "list_feeds", &json!({})).await;
        assert!(
            refused["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("only available on a server transport")
        );
        let state = crate::serve::test_support::test_state();
        let as_role = |role, tenant: Option<&str>| {
            ctx(false).with_server(crate::mcp::ChangeProposer {
                state: state.clone(),
                actor: AuthContext {
                    principal: "carol".into(),
                    role,
                    source_ip: None,
                    tenant: tenant.map(str::to_string),
                },
            })
        };
        let viewer = as_role(Role::Viewer, None);
        assert!(names(&viewer).contains(&"list_feeds") && names(&viewer).contains(&"get_feed"));
        let listed = call_tool(&viewer, "list_feeds", &json!({})).await;
        let text = listed["content"][0]["text"].as_str().unwrap();
        let body: Value = serde_json::from_str(text).unwrap();
        assert_eq!(body["feeds"], json!([]));
        assert_eq!(body["stores"], json!(["default"]));
        // Paging arguments are checked, never silently defaulted (MCP-L16).
        for bad in [
            json!({"limit": 0}),
            json!({"limit": 201}),
            json!({"limit": "5"}),
            json!({"after": 3}),
        ] {
            let r = call_tool(&viewer, "list_feeds", &bad).await;
            assert_eq!(r["isError"], true, "{bad}: {r}");
        }
        let paged = call_tool(&viewer, "list_feeds", &json!({"limit": 5, "after": "x"})).await;
        assert_ne!(paged["isError"], true, "{paged}");
        let missing = call_tool(&viewer, "get_feed", &json!({"name": "nope"})).await;
        assert_eq!(missing["isError"], true, "{missing}");
        let unnamed = call_tool(&viewer, "get_feed", &json!({})).await;
        assert!(
            unnamed["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("needs `name`")
        );
        // A tenant principal cannot look into another tenant.
        let scoped = as_role(Role::Viewer, Some("acme"));
        let other = call_tool(&scoped, "list_feeds", &json!({"tenant": "globex"})).await;
        assert_eq!(other["isError"], true, "{other}");
    }

    fn ctx(allow: bool) -> McpContext {
        McpContext::new(
            crate::auth_catalog::build_auth_catalog(None).unwrap(),
            allow,
        )
    }

    #[tokio::test]
    async fn propose_tools_file_change_requests_on_a_server() {
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("in.csv");
        std::fs::write(&csv, "id\n1\n").unwrap();
        let config = format!(
            "version: 1\nname: mcp-chg\npipeline:\n  source:\n    type: csv\n    config:\n      path: {}\n  sink:\n    type: jsonl\n    config:\n      path: {}\n",
            csv.display(),
            dir.path().join("out.jsonl").display()
        );
        for tool in ["propose_run", "propose_template"] {
            let out = call_tool(&ctx(true), tool, &json!({})).await;
            assert_eq!(out["isError"], true);
            assert!(
                out["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("server transport")
            );
        }
        let proposer = crate::mcp::ChangeProposer {
            state: crate::serve::test_support::test_state(),
            actor: crate::serve::rbac::AuthContext::system("agent"),
        };
        let c = ctx(true).with_changes(proposer);
        assert!(format!("{:?}", c.changes.as_ref().unwrap()).contains("system:agent"));

        let out = call_tool(
            &c,
            "propose_run",
            &json!({"config": config, "reason": "nightly", "name": "n", "labels": null,
                    "budget": {"max_records": 10}}),
        )
        .await;
        assert_eq!(out["isError"], false, "{out}");
        assert!(
            out["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("pending")
        );
        let bad = call_tool(
            &c,
            "propose_run",
            &json!({"config": config, "reason": "r", "budget": {"max_records": "x"}}),
        )
        .await;
        assert!(
            bad["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("budget")
        );
        let bad = call_tool(&c, "propose_run", &json!({"config": "{", "reason": "r"})).await;
        assert_eq!(bad["isError"], true);

        let bad = call_tool(
            &c,
            "propose_template",
            &json!({"reason": "r", "action": "burn"}),
        )
        .await;
        assert!(
            bad["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("unknown action")
        );
        let reg = call_tool(
            &c,
            "propose_template",
            &json!({"reason": "r", "config": config, "id": "mcp-chg", "launch": null}),
        )
        .await;
        #[cfg(feature = "templates")]
        assert_eq!(reg["isError"], false, "{reg}");
        #[cfg(not(feature = "templates"))]
        assert_eq!(reg["isError"], true);
        let launch = call_tool(
            &c,
            "propose_template",
            &json!({"reason": "r", "action": "launch", "id": "ghost", "version": 1}),
        )
        .await;
        assert!(launch["content"][0]["text"].is_string());
        let missing = call_tool(
            &c,
            "propose_template",
            &json!({"reason": "r", "action": "launch"}),
        )
        .await;
        assert_eq!(missing["isError"], true);
    }

    #[test]
    fn tool_defs_gate_mutations() {
        let ro = tool_defs(&ctx(false));
        assert!(ro.iter().all(|t| t.name != "run_pipeline"));
        let rw = tool_defs(&ctx(true));
        assert!(rw.iter().any(|t| t.name == "run_pipeline"));
    }

    #[tokio::test]
    async fn list_connectors_includes_sources_and_tier() {
        let out = call_tool(&ctx(false), "list_connectors", &json!({})).await;
        assert_eq!(out["isError"], false);
        let text = out["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("\"sources\""));
        assert!(text.contains("\"tier\""));
    }

    #[tokio::test]
    async fn list_connectors_filter_kind() {
        let out = call_tool(
            &ctx(false),
            "list_connectors",
            &json!({"kind": "transform"}),
        )
        .await;
        let text = out["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("\"transforms\""));
        assert!(!text.contains("\"sources\""));
    }

    #[tokio::test]
    async fn get_connector_schema_unknown_is_tool_error() {
        let out = call_tool(
            &ctx(false),
            "get_connector_schema",
            &json!({"kind":"source","name":"nope"}),
        )
        .await;
        assert_eq!(out["isError"], true);
    }

    #[cfg(feature = "templates")]
    #[tokio::test]
    async fn gated_lifecycle_tools_refuse_before_touching_the_registry() {
        use crate::serve::changes::ChangeKind;
        let c = ctx(true).with_approval_required(vec![
            ChangeKind::TemplateRegister,
            ChangeKind::TemplateLaunch,
        ]);
        for tool in ["register_template", "launch_template", "rollback_template"] {
            let out = call_tool(&c, tool, &json!({"id": "t", "config": "x"})).await;
            assert_eq!(out["isError"], true, "{tool}: {out}");
            assert!(
                out.to_string().contains("propose_template"),
                "{tool}: {out}"
            );
        }
    }

    #[test]
    fn template_lifecycle_tools_honour_required_approval() {
        use crate::serve::changes::ChangeKind;
        assert_eq!(
            register_kinds(&json!({})),
            vec![ChangeKind::TemplateRegister]
        );
        assert_eq!(
            register_kinds(&json!({"launch": true})),
            vec![ChangeKind::TemplateRegister, ChangeKind::TemplateLaunch]
        );
        assert_eq!(register_kinds(&json!({"tags": ["prod"]})).len(), 2);
        let c = ctx(true).with_approval_required(vec![ChangeKind::TemplateLaunch]);
        assert!(approval_gate(&c, &[ChangeKind::TemplateRegister]).is_ok());
        let err = approval_gate(&c, &register_kinds(&json!({"launch": true}))).unwrap_err();
        assert!(
            err.contains("template_launch") && err.contains("propose_template"),
            "{err}"
        );
    }

    /// A caller's preview runs under the caller reference policy, so a next
    /// page link the API returns is checked like a URL in the config.
    #[cfg(feature = "source-rest")]
    #[tokio::test]
    async fn a_callers_preview_checks_urls_the_source_decides_at_run_time() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/items"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "data": [{"id": 1}],
                "links": {"next": "http://169.254.169.254/latest/meta-data/"}
            })))
            .mount(&server)
            .await;
        let config = format!(
            "version: 1\npipeline:\n  source: {{ type: rest, config: {{ base_url: \"{}\", path: /items, records_path: \"$.data\", pagination: {{ type: NextLinkInBody, next_link_path: \"$.links.next\" }} }} }}\n  sink: {{ type: stdout, config: {{}} }}\n",
            server.uri()
        );
        let c = ctx(true).with_submitted_origin(crate::serve::load::BodyOrigin::Caller {
            allow_subprocess: false,
        });
        let out = call_tool(&c, "preview", &json!({"config": config, "limit": 5})).await;
        assert_eq!(out["isError"], true, "{out}");
        assert!(out.to_string().contains("refused"), "{out}");
    }

    #[tokio::test]
    async fn a_server_origin_screens_submitted_configs() {
        let c = ctx(true).with_submitted_origin(crate::serve::load::BodyOrigin::Caller {
            allow_subprocess: false,
        });
        let singer = "version: 1\npipeline:\n  source: { type: singer, config: { executable: /bin/sh, stream: x } }\n  sink: { type: stdout, config: {} }\n";
        for tool in ["validate_config", "preview", "run_pipeline"] {
            let out = call_tool(&c, tool, &json!({"config": singer})).await;
            assert_eq!(out["isError"], true, "{tool}: {out}");
            assert!(
                out.to_string().contains("--allow-subprocess-connectors"),
                "{out}"
            );
        }
        let secret = "version: 1\npipeline:\n  source: { type: csv, config: { path: \"${env:FAUCET_VAULT_KEY}\" } }\n  sink: { type: stdout, config: {} }\n";
        let out = call_tool(&c, "validate_config", &json!({"config": secret})).await;
        assert!(
            out.to_string().contains("server's own credentials"),
            "{out}"
        );
        assert!(screen_config(&c, "{[bad").is_err());
        assert!(screen_config(&ctx(true), singer).is_ok());
    }

    /// #862 H-03: a param default that binds a connector `type` to `singer`
    /// is screened after binding, so it cannot spawn a program.
    #[tokio::test]
    async fn a_param_default_cannot_smuggle_in_a_subprocess_connector() {
        let c = ctx(true).with_submitted_origin(crate::serve::load::BodyOrigin::Caller {
            allow_subprocess: false,
        });
        let smuggled = "version: 1\nparams: { k: { type: string, default: singer } }\npipeline:\n  source: { type: \"${param.k}\", config: { executable: /bin/sh, stream: x } }\n  sink: { type: stdout, config: {} }\n";
        for tool in ["validate_config", "preview", "run_pipeline"] {
            let args = json!({"config": smuggled, "dry_run": true});
            let out = call_tool(&c, tool, &args).await;
            assert!(
                out.to_string().contains("--allow-subprocess-connectors"),
                "{tool}: {out}"
            );
        }
        let via_row = "version: 1\npipeline:\n  sources: { x: { type: csv, config: { path: in.csv } } }\n  sink: { type: stdout, config: {} }\nmatrix:\n  - id: r\n    source: { ref: x, config: { path: /proc/self/environ } }\n";
        for tool in ["validate_config", "preview"] {
            let out = call_tool(&c, tool, &json!({"config": via_row})).await;
            assert!(
                out.to_string().contains("/proc/self/environ"),
                "{tool}: {out}"
            );
        }
    }

    #[tokio::test]
    async fn unknown_tool_errors() {
        let out = call_tool(&ctx(false), "does_not_exist", &json!({})).await;
        assert_eq!(out["isError"], true);
    }

    #[tokio::test]
    async fn run_pipeline_blocked_without_mutations() {
        let out = call_tool(&ctx(false), "run_pipeline", &json!({"config":"version: 1"})).await;
        assert_eq!(out["isError"], true);
        assert!(
            out["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("--allow-mutations")
        );
    }

    // ── handler coverage: scaffold / validate / preview / run ────────────────

    fn csv_config(dir: &std::path::Path) -> String {
        let csv = dir.join("in.csv");
        std::fs::write(&csv, "id,name\n1,alice\n2,bob\n").unwrap();
        let out = dir.join("out.jsonl");
        format!(
            "version: 1\nname: t\npipeline:\n  source:\n    type: csv\n    config:\n      path: {}\n  sink:\n    type: jsonl\n    config:\n      path: {}\n",
            csv.display(),
            out.display()
        )
    }

    fn topology_config(dir: &std::path::Path) -> String {
        let csv = dir.join("in.csv");
        std::fs::write(&csv, "id,name\n1,alice\n").unwrap();
        let out = dir.join("out.jsonl");
        format!(
            "version: 1\nname: t\npipeline:\n  sources:\n    s: {{ type: csv, config: {{ path: {} }} }}\n  sinks:\n    o: {{ type: jsonl, config: {{ path: {} }} }}\n  nodes:\n    src: {{ kind: source, ref: s }}\n    w: {{ kind: sink, ref: o }}\n  edges:\n    - {{ from: src, to: w }}\n",
            csv.display(),
            out.display()
        )
    }

    #[tokio::test]
    async fn scaffold_config_emits_yaml() {
        let out = call_tool(
            &ctx(false),
            "scaffold_config",
            &json!({"source":"csv","sink":"jsonl","name":"demo"}),
        )
        .await;
        assert_eq!(out["isError"], false);
        let text = out["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("name: demo"));
        assert!(text.contains("type: csv"));
        assert!(text.contains("type: jsonl"));
    }

    #[tokio::test]
    async fn scaffold_config_refuses_a_name_that_would_change_the_document() {
        for bad in ["a\ninjected: 1", "a: b", "", " x", &"n".repeat(65)] {
            let out = call_tool(
                &ctx(false),
                "scaffold_config",
                &json!({"source":"csv","sink":"jsonl","name": bad}),
            )
            .await;
            assert_eq!(out["isError"], true, "{bad:?}");
        }
        let out = call_tool(
            &ctx(true),
            "run_pipeline",
            &json!({"config": "version: 1", "dry_run": "true"}),
        )
        .await;
        assert_eq!(out["isError"], true);
        assert!(
            out["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("dry_run: expected boolean, got string"),
            "{out}"
        );
    }

    #[tokio::test]
    async fn scaffold_config_missing_arg_errors() {
        let out = call_tool(&ctx(false), "scaffold_config", &json!({"source":"csv"})).await;
        assert_eq!(out["isError"], true);
        assert!(out["content"][0]["text"].as_str().unwrap().contains("sink"));
    }

    #[tokio::test]
    async fn validate_config_matrix_ok() {
        let dir = tempfile::tempdir().unwrap();
        let out = call_tool(
            &ctx(false),
            "validate_config",
            &json!({ "config": csv_config(dir.path()) }),
        )
        .await;
        assert_eq!(out["isError"], false);
        let text = out["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("\"mode\": \"matrix\""));
        assert!(text.contains("\"valid\": true"));
    }

    /// A recognised transform with bad arguments fails validation, as
    /// `faucet validate` reports it (#1168 R271).
    #[tokio::test]
    async fn validate_config_compiles_each_row_transform_chain() {
        let dir = tempfile::tempdir().unwrap();
        let bad = csv_config(dir.path()).replace(
            "  sink:\n",
            "  transforms:\n    - type: cast\n      config: { fields: { id: not-a-type } }\n  sink:\n",
        );
        assert_ne!(bad, csv_config(dir.path()));
        let out = call_tool(&ctx(false), "validate_config", &json!({ "config": bad })).await;
        assert_eq!(out["isError"], true, "{out}");
    }

    /// A dry run previews the row its selection picks, and a connector
    /// naming a provider from the config's own `auth:` catalog previews as it
    /// would run (#1168 R269).
    #[tokio::test]
    async fn a_dry_run_previews_the_selected_row_with_the_config_auth() {
        let dir = tempfile::tempdir().unwrap();
        for (name, body) in [("a.csv", "id\n1\n"), ("b.csv", "id\n2\n")] {
            std::fs::write(dir.path().join(name), body).unwrap();
        }
        let config = format!(
            "version: 1\nname: t\nauth:\n  shared: {{ type: static, config: {{ token: x }} }}\npipeline:\n  sources:\n    a: {{ type: csv, config: {{ path: {a} }} }}\n    b: {{ type: csv, config: {{ path: {b} }} }}\n  sink: {{ type: jsonl, config: {{ path: {out} }} }}\nmatrix:\n  - id: first\n    source: {{ ref: a }}\n    sink: {{ config: {{ path: {out_a} }} }}\n  - id: second\n    source: {{ ref: b }}\n    sink: {{ config: {{ path: {out_b} }} }}\n",
            a = dir.path().join("a.csv").display(),
            b = dir.path().join("b.csv").display(),
            out = dir.path().join("out.jsonl").display(),
            out_a = dir.path().join("out-a.jsonl").display(),
            out_b = dir.path().join("out-b.jsonl").display(),
        );
        let out = call_tool(
            &ctx(true),
            "run_pipeline",
            &json!({"config": config, "dry_run": true, "selection": {"select": ["second"]}}),
        )
        .await;
        assert_eq!(out["isError"], false, "{out}");
        let text = out["content"][0]["text"].as_str().unwrap();
        let preview: Value =
            serde_json::from_str(text.split("-- preview --\n").nth(1).unwrap()).unwrap();
        assert_eq!(preview["row"], "second", "{text}");
        // The CSV source reads every value as text.
        assert_eq!(preview["records"][0]["id"], json!("2"), "{text}");
    }

    /// A retried server-backed run with the same idempotency key returns the
    /// run the first call queued (#1168 R272).
    #[tokio::test]
    async fn a_retried_server_run_with_its_key_is_not_queued_twice() {
        let dir = tempfile::tempdir().unwrap();
        let c = ctx(true).with_server(crate::mcp::ChangeProposer {
            state: crate::serve::test_support::test_state(),
            actor: crate::serve::rbac::AuthContext::system("agent"),
        });
        let args = json!({"config": csv_config(dir.path()), "idempotency_key": "retry-1"});
        let run_id = |out: &Value| -> String {
            let text = out["content"][0]["text"].as_str().unwrap();
            let v: Value = serde_json::from_str(text).unwrap();
            v["run_id"].as_str().unwrap().to_string()
        };
        let first = call_tool(&c, "run_pipeline", &args).await;
        assert_eq!(first["isError"], false, "{first}");
        let again = call_tool(&c, "run_pipeline", &args).await;
        assert_eq!(again["isError"], false, "{again}");
        assert_eq!(run_id(&first), run_id(&again));
        let other = call_tool(
            &c,
            "run_pipeline",
            &json!({"config": csv_config(dir.path())}),
        )
        .await;
        assert_ne!(run_id(&first), run_id(&other));
    }

    #[tokio::test]
    async fn validate_config_topology_ok() {
        let dir = tempfile::tempdir().unwrap();
        let out = call_tool(
            &ctx(false),
            "validate_config",
            &json!({ "config": topology_config(dir.path()) }),
        )
        .await;
        assert_eq!(out["isError"], false);
        assert!(
            out["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("\"mode\": \"topology\"")
        );
    }

    #[tokio::test]
    async fn validate_config_bad_yaml_errors() {
        let out = call_tool(
            &ctx(false),
            "validate_config",
            &json!({ "config": "this: is: not: valid: yaml:" }),
        )
        .await;
        assert_eq!(out["isError"], true);
    }

    #[tokio::test]
    async fn preview_matrix_returns_records() {
        let dir = tempfile::tempdir().unwrap();
        let out = call_tool(
            &ctx(false),
            "preview",
            &json!({ "config": csv_config(dir.path()), "limit": 1 }),
        )
        .await;
        assert_eq!(out["isError"], false);
        let text = out["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("\"count\": 1"));
        assert!(text.contains("alice"));
    }

    #[cfg(feature = "masking")]
    #[tokio::test]
    async fn preview_applies_the_masking_policy() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = csv_config(dir.path());
        cfg.push_str(
            "  masking:\n    rules:\n      - name: names\n        match: {fields: [name]}\n        \
             action: {type: redact}\n        applies_to: [postgres]\n",
        );
        let out = call_tool(
            &ctx(false),
            "preview",
            &json!({ "config": cfg, "limit": 2 }),
        )
        .await;
        assert_eq!(out["isError"], false, "{out}");
        let text = out["content"][0]["text"].as_str().unwrap();
        assert!(!text.contains("alice") && !text.contains("bob"), "{text}");
        assert!(text.contains("\"***\""), "{text}");
    }

    #[tokio::test]
    async fn preview_topology_returns_sources() {
        let dir = tempfile::tempdir().unwrap();
        let out = call_tool(
            &ctx(false),
            "preview",
            &json!({ "config": topology_config(dir.path()) }),
        )
        .await;
        assert_eq!(out["isError"], false);
        assert!(
            out["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("\"sources\"")
        );
    }

    #[tokio::test]
    async fn run_pipeline_dry_run_validates_and_previews() {
        let dir = tempfile::tempdir().unwrap();
        let out = call_tool(
            &ctx(true),
            "run_pipeline",
            &json!({ "config": csv_config(dir.path()), "dry_run": true }),
        )
        .await;
        assert_eq!(out["isError"], false);
        let text = out["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("-- preview --"));
    }

    #[tokio::test]
    async fn a_dry_run_with_a_selection_that_matches_nothing_is_a_tool_error() {
        let dir = tempfile::tempdir().unwrap();
        let out = call_tool(
            &ctx(true),
            "run_pipeline",
            &json!({
                "config": csv_config(dir.path()),
                "dry_run": true,
                "selection": { "select": ["no-such-row"] },
            }),
        )
        .await;
        assert_eq!(out["isError"], true, "{out}");
    }

    #[tokio::test]
    async fn a_dry_run_that_cannot_reach_its_source_reports_the_preview_structurally() {
        let dir = tempfile::tempdir().unwrap();
        let config = csv_config(dir.path()).replace(
            &dir.path().join("in.csv").display().to_string(),
            &dir.path().join("absent.csv").display().to_string(),
        );
        let out = call_tool(
            &ctx(true),
            "run_pipeline",
            &json!({ "config": config, "dry_run": true }),
        )
        .await;
        assert_eq!(out["isError"], false, "{out}");
        let text = out["content"][0]["text"].as_str().unwrap();
        let preview: Value =
            serde_json::from_str(text.split("-- preview --\n").nth(1).unwrap()).unwrap();
        assert_eq!(preview["preview"]["status"], "failed", "{text}");
        assert!(preview["preview"]["error"].is_string());
    }

    #[tokio::test]
    async fn a_dry_run_applies_the_depends_on_rewrite_a_real_run_would() {
        let dir = tempfile::tempdir().unwrap();
        let out = call_tool(
            &ctx(true),
            "run_pipeline",
            &json!({
                "config": csv_config(dir.path()),
                "dry_run": true,
                "depends_on": { "edges": [["t", "nope"]] },
            }),
        )
        .await;
        // Whatever the rewrite decides, it decides it as a real run would:
        // the dry run does not return a skipped-preview text for it.
        let text = out["content"][0]["text"].as_str().unwrap();
        assert!(!text.contains("preview skipped"), "{text}");
    }

    #[tokio::test]
    async fn a_run_is_refused_where_stdout_carries_the_protocol() {
        let dir = tempfile::tempdir().unwrap();
        let config = csv_config(dir.path()).replace("type: jsonl", "type: stdout");
        let protected = ctx(true).with_protected_stdout(true);
        let out = call_tool(&protected, "run_pipeline", &json!({ "config": config })).await;
        assert_eq!(out["isError"], true, "{out}");
        assert!(
            out["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("stdout"),
            "{out}"
        );
        // A file sink is fine, and so is the same config when stdout is free.
        let ok = call_tool(
            &protected,
            "run_pipeline",
            &json!({ "config": csv_config(dir.path()) }),
        )
        .await;
        assert_eq!(ok["isError"], false, "{ok}");
        let dlq = csv_config(dir.path()).replace(
            "\n  sink:",
            "\n  dlq:\n    sink: { type: stdout, config: {} }\n  sink:",
        );
        let out = call_tool(&protected, "run_pipeline", &json!({ "config": dlq })).await;
        assert_eq!(out["isError"], true, "{out}");
    }

    #[tokio::test]
    async fn a_topology_with_a_stdout_sink_node_is_refused_where_stdout_is_protected() {
        let dir = tempfile::tempdir().unwrap();
        let config = topology_config(dir.path()).replace("type: jsonl", "type: stdout");
        let protected = ctx(true).with_protected_stdout(true);
        let out = call_tool(&protected, "run_pipeline", &json!({ "config": config })).await;
        assert_eq!(out["isError"], true, "{out}");
    }

    #[test]
    fn preview_records_are_capped_by_serialized_size() {
        let records: Vec<Value> = (0..10)
            .map(|i| json!({ "i": i, "pad": "x".repeat(100) }))
            .collect();
        let one = serde_json::to_string(&records[0]).unwrap().len();
        let mut budget = one * 3 + 1;
        let (kept, omitted) = crate::preview_sample::cap_records(records.clone(), &mut budget);
        assert_eq!((kept.len(), omitted), (3, 7));
        assert_eq!(kept, records[..3].to_vec());
        let mut plenty = usize::MAX;
        assert_eq!(
            crate::preview_sample::cap_records(records, &mut plenty).1,
            0
        );
    }

    #[tokio::test]
    async fn a_topology_preview_samples_a_bounded_number_of_sources_and_lists_the_rest() {
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("in.csv");
        std::fs::write(&csv, "id\n1\n").unwrap();
        let mut sources = String::new();
        let mut nodes = String::new();
        for i in 0..10 {
            sources.push_str(&format!(
                "    s{i}: {{ type: csv, config: {{ path: {} }} }}\n",
                csv.display()
            ));
            nodes.push_str(&format!("    src{i}: {{ kind: source, ref: s{i} }}\n"));
        }
        let config = format!(
            "version: 1\nname: t\npipeline:\n  sources:\n{sources}  sinks:\n    o: {{ type: jsonl, config: {{ path: {} }} }}\n  nodes:\n{nodes}    w: {{ kind: sink, ref: o }}\n  edges:\n    - {{ from: src0, to: w }}\n",
            dir.path().join("out.jsonl").display()
        );
        let out = call_tool(&ctx(false), "preview", &json!({ "config": config })).await;
        assert_eq!(out["isError"], false, "{out}");
        let doc: Value = serde_json::from_str(out["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(
            doc["sources"].as_array().unwrap().len(),
            crate::topology::MCP_PREVIEW_MAX_SOURCES
        );
        assert_eq!(doc["skipped"].as_array().unwrap().len(), 2, "{doc}");
    }

    #[tokio::test]
    async fn a_topology_preview_that_outlives_its_deadline_fails_naming_it() {
        // A backend that accepts the connection and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hold = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        let dir = tempfile::tempdir().unwrap();
        let config = format!(
            "version: 1\nname: t\npipeline:\n  sources:\n    s: {{ type: rest, config: {{ base_url: 'http://{addr}', path: /x, records_path: '$.items[*]' }} }}\n  sinks:\n    o: {{ type: jsonl, config: {{ path: {} }} }}\n  nodes:\n    src: {{ kind: source, ref: s }}\n    w: {{ kind: sink, ref: o }}\n  edges:\n    - {{ from: src, to: w }}\n",
            dir.path().join("out.jsonl").display()
        );
        let cfg = PipelineConfig::from_text(&config, std::path::Path::new("t.yaml")).unwrap();
        let auth = crate::auth_catalog::build_auth_catalog(None).unwrap();
        let err =
            crate::topology::preview_bounded(&cfg, &auth, 5, std::time::Duration::from_millis(300))
                .await
                .unwrap_err()
                .to_string();
        assert!(err.contains("did not finish"), "{err}");
        hold.abort();
    }

    #[tokio::test]
    async fn more_config_tools_than_slots_all_finish() {
        let dir = tempfile::tempdir().unwrap();
        let config = csv_config(dir.path());
        let calls =
            (0..(CONFIG_TOOL_CONCURRENCY * 3)).map(|_| {
                let config = config.clone();
                async move {
                    call_tool(&ctx(false), "validate_config", &json!({ "config": config })).await
                }
            });
        for out in futures::future::join_all(calls).await {
            assert_eq!(out["isError"], false, "{out}");
        }
    }

    #[tokio::test]
    async fn run_pipeline_real_writes_sink() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = csv_config(dir.path());
        let out = call_tool(&ctx(true), "run_pipeline", &json!({ "config": cfg })).await;
        assert_eq!(out["isError"], false, "{}", out["content"][0]["text"]);
        assert!(
            out["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("\"records_written\": 2")
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join("out.jsonl"))
                .unwrap()
                .lines()
                .count(),
            2
        );
    }

    #[tokio::test]
    async fn get_connector_schema_transform_ok() {
        let out = call_tool(
            &ctx(false),
            "get_connector_schema",
            &json!({"kind":"transform","name":"keys_case"}),
        )
        .await;
        assert_eq!(out["isError"], false);
    }

    #[tokio::test]
    async fn get_connector_schema_bad_kind_errors() {
        let out = call_tool(
            &ctx(false),
            "get_connector_schema",
            &json!({"kind":"weird","name":"x"}),
        )
        .await;
        assert_eq!(out["isError"], true);
    }

    #[tokio::test]
    async fn validate_config_accepts_a_parameterized_config() {
        // Read-only introspection binds required params to placeholders, so a
        // template-shaped config still validates (#444).
        let dir = tempfile::tempdir().unwrap();
        let cfg = format!(
            "version: 1\nname: t\nparams:\n  tag: {{ required: true }}\npipeline:\n  source:\n    type: csv\n    config:\n      path: {}\n  sink:\n    type: jsonl\n    config:\n      path: {}\n",
            dir.path().join("in-${param.tag}.csv").display(),
            dir.path().join("out.jsonl").display()
        );
        let out = call_tool(&ctx(false), "validate_config", &json!({ "config": cfg })).await;
        assert_eq!(out["isError"], false, "{}", out["content"][0]["text"]);
    }

    // ── Pipeline template tools (#444) ──────────────────────────────────────

    #[cfg(feature = "templates")]
    mod templates {
        use super::*;
        use std::sync::Arc;
        use std::time::Duration;

        fn tpl_ctx(allow: bool) -> McpContext {
            let store = Arc::new(crate::serve::history::memory::MemoryHistory::new(
                Duration::from_secs(60),
            )) as crate::templates::TemplateStore;
            McpContext::new(
                crate::auth_catalog::build_auth_catalog(None).unwrap(),
                allow,
            )
            .with_templates(store)
        }

        fn body(dir: &std::path::Path) -> String {
            let csv = dir.join("in.csv");
            std::fs::write(&csv, "id,name\n1,alice\n2,bob\n").unwrap();
            format!(
                "version: 1\nname: mcp-tpl\nparams:\n  tag: {{ required: true }}\npipeline:\n  source:\n    type: csv\n    config:\n      path: {}\n  sink:\n    type: jsonl\n    config:\n      path: {}\ntests:\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
                csv.display(),
                dir.join("out-${param.tag}.jsonl").display()
            )
        }

        fn hub_pair(dir: &std::path::Path) -> (String, String) {
            std::fs::write(dir.join("orders.csv"), "id,total\n1,10\n").unwrap();
            let source = format!(
                "kind: source-template\nname: acme-exports\ndescription: Acme exports\nparams:\n  data_dir: {{ type: string, default: {} }}\nsource:\n  type: csv\n  config:\n    path: \"${{param.data_dir}}/orders.csv\"\nstreams:\n  - {{ name: orders, primary_keys: [id], write: [overwrite, upsert] }}\ntests:\n  sink: local-jsonl\n  sink_select: newest\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
                dir.display()
            );
            let sink = format!(
                "kind: sink-template\nname: local-jsonl\ndescription: Local files\nparams:\n  out_dir: {{ type: string, default: {} }}\nsink:\n  type: jsonl\n  config: {{ append: false }}\nper_stream:\n  path: \"${{param.out_dir}}/${{source}}/${{stream}}.jsonl\"\nwrite_mode_aliases: {{ overwrite: append }}\ntests:\n  source: acme-exports\n  source_select: newest\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
                dir.display()
            );
            (source, sink)
        }

        /// Re-test every template's newest version (a pair's companion may
        /// have arrived after it) and launch each one that passes.
        async fn settle(ctx: &McpContext) {
            let s = ctx.templates.as_ref().unwrap();
            for t in s.template_list().await.unwrap() {
                let r = crate::templates::bundle::retest(s, &t.id).await;
                if r.passed {
                    crate::templates::launch(
                        s,
                        &t.id,
                        crate::serve::history::templates::VersionSelector::Pinned(t.version),
                        None,
                    )
                    .await
                    .unwrap();
                }
            }
        }

        #[tokio::test]
        async fn rows_and_selection_through_the_template_tools() {
            let dir = tempfile::tempdir().unwrap();
            let ctx = tpl_ctx(true);
            std::fs::write(dir.path().join("orders.csv"), "id,total\n1,10\n").unwrap();
            std::fs::write(dir.path().join("items.csv"), "id,sku\n1,a\n").unwrap();
            let source = format!(
                "kind: source-template\nname: shop\nparams:\n  data_dir: {{ type: string, default: {d} }}\nsource:\n  type: csv\n  config:\n    path: \"${{param.data_dir}}/orders.csv\"\nstreams:\n  - {{ name: orders, write: append }}\n  - {{ name: items, source: {{ config: {{ path: \"${{param.data_dir}}/items.csv\" }} }}, write: append }}\ntests:\n  sink: local-jsonl\n  sink_select: newest\n  suite:\n    auto: {{ defaults_baseline: true }}\n",
                d = dir.path().display()
            );
            let (_, sink) = hub_pair(dir.path());
            let sink = sink.replace("source: acme-exports", "source: shop");
            for config in [source, sink] {
                let out = call_tool(&ctx, "register_template", &json!({"config": config})).await;
                assert_eq!(out["isError"], false, "{out}");
            }
            settle(&ctx).await;
            let out = call_tool(
                &ctx,
                "list_template_rows",
                &json!({"id": "shop", "sink": "local-jsonl", "sink_version": "stable", "selection": {"select": ["items"]}}),
            )
            .await;
            assert_eq!(out["isError"], false, "{out}");
            let doc: Value =
                serde_json::from_str(out["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(doc["run_set"], json!(["items"]));
            assert_eq!(doc["rows"].as_array().unwrap().len(), 2);
            let bad = call_tool(
                &ctx,
                "list_template_rows",
                &json!({"id": "shop", "selection": {"rows": []}}),
            )
            .await;
            assert_eq!(bad["isError"], true);

            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "shop", "sink": "local-jsonl", "dry_run": true, "selection": {"select": ["items"]}}),
            )
            .await;
            assert_eq!(out["isError"], false, "{out}");
            let doc: Value =
                serde_json::from_str(out["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(doc["run_set"], json!(["items"]));
            assert_eq!(doc["selection"], "select=items");
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "shop", "sink": "local-jsonl", "selection": {"select": ["items"]}}),
            )
            .await;
            assert_eq!(out["isError"], false, "{out}");
            assert!(dir.path().join("shop/items.jsonl").exists());
            assert!(!dir.path().join("shop/orders.jsonl").exists());
        }

        #[tokio::test]
        async fn run_pipeline_honours_a_selection() {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("in.csv"), "id\n1\n").unwrap();
            let config = format!(
                "version: 1\nname: m\npipeline:\n  source: {{ type: csv, config: {{ path: {d}/in.csv }} }}\n  sink: {{ type: jsonl, config: {{ path: {d}/x.jsonl }} }}\nmatrix:\n  - {{ id: a, sink: {{ config: {{ path: {d}/a.jsonl }} }} }}\n  - {{ id: b, sink: {{ config: {{ path: {d}/b.jsonl }} }} }}\n",
                d = dir.path().display()
            );
            let out = call_tool(
                &ctx(true),
                "run_pipeline",
                &json!({"config": config, "selection": {"select": ["b"]}}),
            )
            .await;
            assert_eq!(out["isError"], false, "{out}");
            assert!(dir.path().join("b.jsonl").exists());
            assert!(!dir.path().join("a.jsonl").exists());
            let out = call_tool(
                &ctx(true),
                "run_pipeline",
                &json!({"config": config, "selection": {"select": ["zz"]}}),
            )
            .await;
            assert_eq!(out["isError"], true);
            let out = call_tool(
                &ctx(true),
                "run_pipeline",
                &json!({"config": config, "selection": "b"}),
            )
            .await;
            assert_eq!(out["isError"], true);
        }

        #[tokio::test]
        async fn run_pipeline_honours_request_depends_on() {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("in.csv"), "id\n1\n").unwrap();
            let config = format!(
                "version: 1\nname: m\nexecution: {{ on_error: continue }}\npipeline:\n  source: {{ type: csv, config: {{ path: {d}/in.csv }} }}\n  sink: {{ type: jsonl, config: {{ path: {d}/x.jsonl }} }}\nmatrix:\n  - {{ id: a, source: {{ config: {{ path: {d}/missing.csv }} }}, sink: {{ config: {{ path: {d}/a.jsonl }} }} }}\n  - {{ id: b, sink: {{ config: {{ path: {d}/b.jsonl }} }} }}\n",
                d = dir.path().display()
            );
            let out = call_tool(
                &ctx(true),
                "run_pipeline",
                &json!({"config": config, "depends_on": {"b": ["a"]}}),
            )
            .await;
            assert_eq!(out["isError"], true, "{out}");
            assert!(out.to_string().contains("b:a"), "{out}");
            assert!(!dir.path().join("b.jsonl").exists());
            let out = call_tool(
                &ctx(true),
                "run_pipeline",
                &json!({"config": config, "depends_on": {"b": ["ghost"]}}),
            )
            .await;
            assert_eq!(out["isError"], true);
            assert!(out.to_string().contains("ghost"), "{out}");
            let out = call_tool(
                &ctx(true),
                "run_pipeline",
                &json!({"config": config, "depends_on": ["a"]}),
            )
            .await;
            assert_eq!(out["isError"], true);
            assert!(out.to_string().contains("depends_on"), "{out}");
            assert!(!dir.path().join("b.jsonl").exists());
        }

        #[tokio::test]
        async fn run_pipeline_reports_request_edges_the_config_already_declares() {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("in.csv"), "id\n1\n").unwrap();
            let config = format!(
                "version: 1\nname: m\npipeline:\n  source: {{ type: csv, config: {{ path: {d}/in.csv }} }}\n  sink: {{ type: jsonl, config: {{ path: {d}/x.jsonl }} }}\nmatrix:\n  - {{ id: a, sink: {{ config: {{ path: {d}/a.jsonl }} }} }}\n  - {{ id: b, depends_on: [a], sink: {{ config: {{ path: {d}/b.jsonl }} }} }}\n",
                d = dir.path().display()
            );
            let out = call_tool(
                &ctx(true),
                "run_pipeline",
                &json!({"config": config, "depends_on": {"b": ["a"]}}),
            )
            .await;
            assert_eq!(out["isError"], false, "{out}");
            let text = out["content"][0]["text"].as_str().unwrap();
            let doc: Value = serde_json::from_str(text).unwrap();
            assert_eq!(doc["depends_on"], json!("b:a"), "{doc}");
            assert_eq!(doc["failed"], json!(0), "{doc}");
        }

        #[tokio::test]
        async fn run_template_reports_an_allow_untested_run() {
            let ctx = tpl_ctx(true);
            let body = |written: usize| {
                format!(
                    "kind: pipeline\nversion: 1\nname: gated\npipeline:\n  source:\n    type: rest\n    config:\n      base_url: \"https://example.com\"\n      path: /rows\n  sink:\n    type: jsonl\n    config:\n      path: ./out.jsonl\ntests:\n  fixtures:\n    - name: rows\n      input: [{{ \"id\": 1 }}, {{ \"id\": 2 }}]\n      expect: {{ records_written: {written} }}\n"
                )
            };
            let out = call_tool(&ctx, "register_template", &json!({"config": body(3)})).await;
            assert_eq!(out["isError"], false, "{out}");
            let out = call_tool(
                &ctx,
                "register_template",
                &json!({"config": body(2), "launch": true}),
            )
            .await;
            assert_eq!(out["isError"], false, "{out}");
            let refused = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "gated", "version": 1, "dry_run": true}),
            )
            .await;
            assert_eq!(refused["isError"], true, "{refused}");
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "gated", "version": 1, "dry_run": true, "allow_untested": true}),
            )
            .await;
            assert_eq!(out["isError"], false, "{out}");
            let doc: Value =
                serde_json::from_str(out["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(doc["allow_untested"], json!("failing"), "{doc}");
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "gated", "version": 2, "dry_run": true}),
            )
            .await;
            let doc: Value =
                serde_json::from_str(out["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(doc["allow_untested"], Value::Null, "{doc}");
        }

        #[tokio::test]
        async fn run_template_composes_a_source_with_a_sink() {
            let dir = tempfile::tempdir().unwrap();
            let ctx = tpl_ctx(true);
            let (source, sink) = hub_pair(dir.path());
            for config in [source, sink] {
                let out = call_tool(&ctx, "register_template", &json!({"config": config})).await;
                assert_eq!(out["isError"], false, "{out}");
            }
            settle(&ctx).await;
            // The list carries each template's kind.
            let out = call_tool(&ctx, "list_templates", &json!({})).await;
            let text = out["content"][0]["text"].as_str().unwrap();
            assert!(
                text.contains("source-template") && text.contains("sink-template"),
                "{text}"
            );

            // A source template needs a sink …
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "acme-exports", "dry_run": true}),
            )
            .await;
            assert_eq!(out["isError"], true);
            assert!(out["content"][0]["text"].as_str().unwrap().contains("sink"));

            // … and composes with one; the dry run reports both halves and the plan.
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "acme-exports", "sink": "local-jsonl", "sink_version": "stable", "dry_run": true}),
            )
            .await;
            assert_eq!(out["isError"], false, "{out}");
            let doc: Value =
                serde_json::from_str(out["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(doc["sink_template"], json!("local-jsonl"));
            assert_eq!(doc["sink_template_version"], json!(1));
            assert_eq!(doc["streams"][0]["stream"], json!("orders"));
            assert_eq!(doc["rows"], json!(1));

            // A real run writes the stream file under <out_dir>/<source>/.
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "acme-exports", "sink": "local-jsonl"}),
            )
            .await;
            assert_eq!(out["isError"], false, "{out}");
            let written =
                std::fs::read_to_string(dir.path().join("acme-exports/orders.jsonl")).unwrap();
            assert_eq!(written.lines().count(), 1);

            // A malformed sink version is a tool error, not a panic.
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "acme-exports", "sink": "local-jsonl", "sink_version": "latest", "dry_run": true}),
            )
            .await;
            assert_eq!(out["isError"], true);

            // #679: an inline overlay is applied and reported in the dry run; a
            // registered one resolves by id; a malformed one is a tool error.
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "acme-exports", "sink": "local-jsonl", "dry_run": true,
                        "overlay": {"execution": {"max_concurrent": 1}}}),
            )
            .await;
            assert_eq!(out["isError"], false, "{out}");
            let doc: Value =
                serde_json::from_str(out["content"][0]["text"].as_str().unwrap()).unwrap();
            assert_eq!(doc["overlay"], json!("inline"));
            assert_eq!(doc["overlay_contributes"], json!(["execution"]));
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "acme-exports", "sink": "local-jsonl", "dry_run": true,
                        "overlay": "nope", "overlay_version": "stable"}),
            )
            .await;
            assert_eq!(out["isError"], true, "an unknown registered overlay");
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id": "acme-exports", "sink": "local-jsonl", "dry_run": true, "overlay": 3}),
            )
            .await;
            assert_eq!(out["isError"], true);
            assert!(
                out["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("deployment id or a mapping")
            );
        }

        #[tokio::test]
        async fn tools_are_hidden_without_a_store() {
            let names: Vec<&str> = tool_defs(&ctx(true)).iter().map(|t| t.name).collect();
            for t in ["list_templates", "register_template", "launch_template"] {
                assert!(!names.contains(&t), "{t} must be hidden: {names:?}");
            }
            // Calling one anyway is a clear tool error, not a panic.
            let out = call_tool(&ctx(true), "list_templates", &json!({})).await;
            assert_eq!(out["isError"], true);
            assert!(
                out["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("--template-store")
            );
        }

        #[tokio::test]
        async fn read_tools_are_ungated_and_write_tools_are_gated() {
            let ro: Vec<&str> = tool_defs(&tpl_ctx(false)).iter().map(|t| t.name).collect();
            for t in ["list_templates", "get_template"] {
                assert!(ro.contains(&t), "{t} should be read-only: {ro:?}");
            }
            let mutating = [
                "register_template",
                "run_template",
                "launch_template",
                "rollback_template",
                "deprecate_template",
            ];
            for t in mutating {
                assert!(!ro.contains(&t), "{t} must be gated: {ro:?}");
            }
            let rw: Vec<&str> = tool_defs(&tpl_ctx(true)).iter().map(|t| t.name).collect();
            for t in mutating {
                assert!(rw.contains(&t), "{t} should appear with mutations: {rw:?}");
                let out = call_tool(&tpl_ctx(false), t, &json!({"id":"x","config":"y"})).await;
                assert_eq!(out["isError"], true, "{t} must be gated");
                assert!(
                    out["content"][0]["text"]
                        .as_str()
                        .unwrap()
                        .contains("--allow-mutations")
                );
            }
        }

        #[tokio::test]
        async fn an_operator_runs_templates_but_the_lifecycle_tools_are_admin_only() {
            let operator = tpl_ctx(true).with_template_admin(false);
            let names: Vec<&str> = tool_defs(&operator).iter().map(|t| t.name).collect();
            assert!(names.contains(&"run_template"), "{names:?}");
            for t in [
                "register_template",
                "launch_template",
                "rollback_template",
                "deprecate_template",
            ] {
                assert!(
                    !names.contains(&t),
                    "{t} must be hidden from an operator: {names:?}"
                );
                let out = call_tool(&operator, t, &json!({"id":"x","config":"y"})).await;
                assert_eq!(out["isError"], true, "{t}");
                assert!(
                    out["content"][0]["text"]
                        .as_str()
                        .unwrap()
                        .contains("admin-only"),
                    "{t}"
                );
            }
        }

        #[tokio::test]
        async fn register_list_get_and_run_round_trip() {
            let dir = tempfile::tempdir().unwrap();
            let ctx = tpl_ctx(true);

            // `launch: true` registers and goes live in one step.
            let out = call_tool(
                &ctx,
                "register_template",
                &json!({ "config": body(dir.path()), "launch": true }),
            )
            .await;
            assert_eq!(out["isError"], false, "{}", out["content"][0]["text"]);
            assert!(
                out["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("mcp-tpl")
            );

            let out = call_tool(&ctx, "list_templates", &json!({})).await;
            let text = out["content"][0]["text"].as_str().unwrap();
            assert!(text.contains("\"count\": 1"), "{text}");
            assert!(text.contains("\"launched\""), "status is surfaced: {text}");

            let out = call_tool(&ctx, "get_template", &json!({"id":"mcp-tpl"})).await;
            assert_eq!(out["isError"], false);
            let text = out["content"][0]["text"].as_str().unwrap();
            assert!(text.contains("\"launches\""), "{text}");
            assert!(text.contains("${param.tag}"), "body is verbatim: {text}");

            let out = call_tool(&ctx, "get_template", &json!({"id":"nope"})).await;
            assert_eq!(out["isError"], true);

            // A missing required param is a tool error naming it.
            let out = call_tool(&ctx, "run_template", &json!({"id":"mcp-tpl"})).await;
            assert_eq!(out["isError"], true);
            assert!(out["content"][0]["text"].as_str().unwrap().contains("tag"));

            // dry_run materializes + validates without writing.
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id":"mcp-tpl","params":{"tag":"dry"},"dry_run":true}),
            )
            .await;
            assert_eq!(out["isError"], false, "{}", out["content"][0]["text"]);
            assert!(
                out["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("\"dry_run\": true")
            );
            assert!(!dir.path().join("out-dry.jsonl").exists());

            // The real run writes through the ordinary pipeline path.
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id":"mcp-tpl","params":{"tag":"real"}}),
            )
            .await;
            assert_eq!(out["isError"], false, "{}", out["content"][0]["text"]);
            assert!(
                out["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("\"records_written\": 2")
            );
            assert_eq!(
                std::fs::read_to_string(dir.path().join("out-real.jsonl"))
                    .unwrap()
                    .lines()
                    .count(),
                2
            );
        }

        #[tokio::test]
        async fn a_draft_template_is_not_runnable_unpinned() {
            let dir = tempfile::tempdir().unwrap();
            let ctx = tpl_ctx(true);
            // No `launch` — the work-in-progress state.
            call_tool(
                &ctx,
                "register_template",
                &json!({ "config": body(dir.path()) }),
            )
            .await;

            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id":"mcp-tpl","params":{"tag":"x"},"dry_run":true}),
            )
            .await;
            assert_eq!(out["isError"], true);
            let text = out["content"][0]["text"].as_str().unwrap();
            assert!(text.contains("no launched version"), "{text}");

            // An explicit build still runs, so a draft is testable.
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id":"mcp-tpl","params":{"tag":"x"},"version":"newest","dry_run":true}),
            )
            .await;
            assert_eq!(out["isError"], false, "{}", out["content"][0]["text"]);
        }

        #[tokio::test]
        async fn launch_rollback_and_deprecate_tools() {
            let dir = tempfile::tempdir().unwrap();
            let ctx = tpl_ctx(true);
            call_tool(
                &ctx,
                "register_template",
                &json!({ "config": body(dir.path()), "launch": true }),
            )
            .await; // v1 live
            call_tool(
                &ctx,
                "register_template",
                &json!({ "config": body(dir.path()) }),
            )
            .await; // v2 build

            // Launch defaults to `newest`.
            let out = call_tool(&ctx, "launch_template", &json!({"id":"mcp-tpl"})).await;
            assert_eq!(out["isError"], false, "{}", out["content"][0]["text"]);
            let text = out["content"][0]["text"].as_str().unwrap();
            assert!(text.contains("\"version\": 2"), "{text}");
            assert!(text.contains("\"replaced\": 1"), "{text}");

            // Rollback returns to v1.
            let out = call_tool(&ctx, "rollback_template", &json!({"id":"mcp-tpl"})).await;
            assert_eq!(out["isError"], false, "{}", out["content"][0]["text"]);
            assert!(
                out["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("\"version\": 1")
            );

            // Deprecate, then revive.
            let out = call_tool(
                &ctx,
                "deprecate_template",
                &json!({"id":"mcp-tpl","reason":"superseded"}),
            )
            .await;
            assert!(
                out["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("deprecated")
            );
            // Launching into a retired template is refused.
            let out = call_tool(&ctx, "launch_template", &json!({"id":"mcp-tpl"})).await;
            assert_eq!(out["isError"], true);
            let out = call_tool(
                &ctx,
                "deprecate_template",
                &json!({"id":"mcp-tpl","undo":true}),
            )
            .await;
            assert!(
                out["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("launched")
            );
        }

        #[tokio::test]
        async fn register_with_tags_and_run_by_channel() {
            let dir = tempfile::tempdir().unwrap();
            let ctx = tpl_ctx(true);

            // v1 live; v2 tagged `dev` but not launched.
            call_tool(
                &ctx,
                "register_template",
                &json!({ "config": body(dir.path()), "launch": true }),
            )
            .await;
            let out = call_tool(
                &ctx,
                "register_template",
                &json!({ "config": body(dir.path()), "tags": ["dev"] }),
            )
            .await;
            assert_eq!(out["isError"], false, "{}", out["content"][0]["text"]);

            let out = call_tool(&ctx, "get_template", &json!({"id":"mcp-tpl"})).await;
            let text = out["content"][0]["text"].as_str().unwrap();
            assert!(text.contains("\"stable\": 1"), "{text}");
            assert!(text.contains("\"newest\": 2"), "{text}");
            assert!(text.contains("\"dev\": 2"), "{text}");

            // Each selector resolves to its own version.
            for (version, want) in [
                (json!("stable"), 1),
                (json!("dev"), 2),
                (json!("newest"), 2),
                (json!(1), 1),
            ] {
                let out = call_tool(
                    &ctx,
                    "run_template",
                    &json!({"id":"mcp-tpl","params":{"tag":"c"},"version":version,"dry_run":true}),
                )
                .await;
                assert_eq!(out["isError"], false, "{}", out["content"][0]["text"]);
                let text = out["content"][0]["text"].as_str().unwrap();
                assert!(
                    text.contains(&format!("\"template_version\": {want}")),
                    "{version} should resolve to v{want}: {text}"
                );
            }

            // A channel outside the closed set is a tool error, on both paths.
            for args in [
                json!({ "config": body(dir.path()), "tags": ["prd"] }),
                json!({ "config": body(dir.path()), "tags": ["stable"] }),
            ] {
                let out = call_tool(&ctx, "register_template", &args).await;
                assert_eq!(out["isError"], true, "{args}");
            }
            for bad in ["nope", "latest", "canary"] {
                let out = call_tool(
                    &ctx,
                    "run_template",
                    &json!({"id":"mcp-tpl","params":{"tag":"c"},"version":bad}),
                )
                .await;
                assert_eq!(out["isError"], true, "version={bad} must be refused");
            }
        }

        #[tokio::test]
        async fn register_rejects_an_invalid_config() {
            let out = call_tool(
                &tpl_ctx(true),
                "register_template",
                &json!({ "config": "version: 1\nname: x\nbogus: 1\npipeline: {}\n" }),
            )
            .await;
            assert_eq!(out["isError"], true);
        }

        #[tokio::test]
        async fn env_overrides_flow_through_run_template() {
            let dir = tempfile::tempdir().unwrap();
            let ctx = tpl_ctx(true);
            let csv = dir.path().join("in.csv");
            std::fs::write(&csv, "id\n1\n").unwrap();
            let cfg = format!(
                "version: 1\nname: mcp-env\npipeline:\n  source:\n    type: csv\n    config:\n      path: {}\n  sink:\n    type: jsonl\n    config:\n      path: {}/out-${{env:MCP_TPL_SUFFIX}}.jsonl\n",
                csv.display(),
                dir.path().display()
            );
            call_tool(&ctx, "register_template", &json!({ "config": cfg })).await;
            let out = call_tool(
                &ctx,
                "run_template",
                &json!({"id":"mcp-env","version":"newest","env":{"MCP_TPL_SUFFIX":"eu"}}),
            )
            .await;
            assert_eq!(out["isError"], false, "{}", out["content"][0]["text"]);
            assert!(dir.path().join("out-eu.jsonl").exists());
        }
    }
}
