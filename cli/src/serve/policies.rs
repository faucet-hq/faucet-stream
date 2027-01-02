//! The data-flow policy a server enforces (#1043).
//!
//! Two layers apply to a run, merged with [`PolicySpec::merge`] (which
//! concatenates and refuses a rule name declared twice):
//!
//! - **server**: either the `--policy` file (read-only, changed by editing
//!   the file and restarting) or, on a server started without one, the
//!   newest stored version of the server scope, changed only through an
//!   approved `policy_update` change request;
//! - **tenant** (a tenant run only): the newest stored version of that
//!   tenant's scope — add-only, it can never redefine a server rule — changed
//!   through an approved `tenant_policy_update` change request.
//!
//! A pipeline's own `policy:` block merges on top of both. The versions a
//! run was admitted under are pinned on its record ([`PolicyPin`]), so a
//! claim or shard on another replica enforces the same ones.

use crate::serve::error::ServeError;
use crate::serve::history::policies::{PolicyPin, PolicyVersionRecord, SERVER_SCOPE, tenant_scope};
use crate::serve::state::ServerState;
use chrono::{DateTime, Utc};
use faucet_core::{CompiledPolicy, PolicySpec};
use serde::Serialize;
use serde_json::{Map, Value, json};
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, BTreeSet};

/// The `--policy` file a server was started with.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PolicyFile {
    pub path: String,
    /// SHA-256 of the file as read at startup.
    pub sha256: String,
    pub loaded_at: DateTime<Utc>,
}

impl PolicyFile {
    /// Describe the file at `path` (already loaded and validated).
    pub fn read(path: &std::path::Path) -> Self {
        use sha2::{Digest, Sha256};
        let bytes = std::fs::read(path).unwrap_or_default();
        Self {
            path: path.display().to_string(),
            sha256: format!("{:x}", Sha256::digest(&bytes)),
            loaded_at: Utc::now(),
        }
    }
}

/// The `--policy` file a server-store server was started with (#1043): it
/// seeds an empty store and is otherwise only compared with the version in
/// force.
#[derive(Debug, Clone)]
pub struct PolicySeed {
    pub file: PolicyFile,
    pub spec: PolicySpec,
}

/// Whether the `--policy` file differs from the version in force.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FileDrift {
    pub path: String,
    pub differs: bool,
    /// The file as canonical YAML, so the console can propose it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub yaml: Option<String>,
}

/// What starting with a `--policy` file did to the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeedOutcome {
    /// The store was empty: the file is now version 1.
    Imported,
    /// The store already had a version, which stays in force.
    Kept { differs: bool },
}

/// Who imports the `--policy` file.
pub const SYSTEM_ACTOR: &str = "system";

/// Whether two policies say the same thing: their canonical YAML is equal,
/// so formatting and comments in a file never count as a change.
pub fn same_policy(a: &PolicySpec, b: &PolicySpec) -> bool {
    canonical_yaml(a) == canonical_yaml(b)
}

/// Seed an empty server store from the `--policy` file, or compare the file
/// with the stored version in force. The stored version always wins.
pub async fn seed_store(state: &ServerState, seed: &PolicySeed) -> Result<SeedOutcome, ServeError> {
    if let Some(current) = latest(state, SERVER_SCOPE).await? {
        let differs = !same_policy(&spec_of(&current)?, &seed.spec);
        record_drift(differs);
        return Ok(SeedOutcome::Kept { differs });
    }
    let record = PolicyVersionRecord {
        scope: SERVER_SCOPE.into(),
        version: 1,
        spec: serde_json::to_value(&seed.spec).map_err(|e| ServeError::Internal(e.to_string()))?,
        created_at: Utc::now(),
        created_by: SYSTEM_ACTOR.into(),
        approved_by: None,
        reason: Some(format!("imported from --policy file {}", seed.file.path)),
        change_id: None,
        restores: None,
    };
    if !state
        .history()
        .policy_version_insert(&record)
        .await
        .map_err(store_err)?
    {
        // Another replica seeded it first: compare with what it stored.
        return Box::pin(seed_store(state, seed)).await;
    }
    crate::serve::audit::write_target_detail(
        state,
        &crate::serve::rbac::AuthContext {
            principal: SYSTEM_ACTOR.into(),
            role: crate::serve::rbac::Role::Admin,
            source_ip: None,
            tenant: None,
        },
        "policy.imported",
        format!("policy:{SERVER_SCOPE}@1"),
        json!({ "version": 1, "file": seed.file.path, "sha256": seed.file.sha256 }).to_string(),
        "ok",
    )
    .await;
    record_drift(false);
    Ok(SeedOutcome::Imported)
}

fn record_drift(differs: bool) {
    metrics::gauge!("faucet_serve_policy_file_drift").set(if differs { 1.0 } else { 0.0 });
}

/// The `--policy` file of a server-store server against the version in force
/// now; `None` without a seed file.
pub async fn file_drift(state: &ServerState) -> Result<Option<FileDrift>, ServeError> {
    let Some(seed) = state.policy_seed() else {
        return Ok(None);
    };
    let current = server_layer(state).await?.spec;
    let differs = current.is_none_or(|c| !same_policy(&c, &seed.spec));
    record_drift(differs);
    Ok(Some(FileDrift {
        path: seed.file.path.clone(),
        differs,
        yaml: differs.then(|| canonical_yaml(&seed.spec)),
    }))
}

/// Where the server layer of the policy comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicySource {
    /// The `--policy` file: read-only here.
    File,
    /// Stored versions, changed through approved change requests.
    Server,
}

/// The server layer as it stands.
#[derive(Debug, Clone)]
pub struct ServerLayer {
    pub source: PolicySource,
    pub spec: Option<PolicySpec>,
    /// The stored version in force (server source only).
    pub version: Option<PolicyVersionRecord>,
    pub file: Option<PolicyFile>,
}

fn store_err(e: crate::serve::history::HistoryError) -> ServeError {
    ServeError::from(e)
}

/// The spec a stored version carries. A stored version always validated
/// when it was written; one that no longer parses fails closed.
pub fn spec_of(record: &PolicyVersionRecord) -> Result<PolicySpec, ServeError> {
    serde_json::from_value(record.spec.clone()).map_err(|e| {
        ServeError::Internal(format!(
            "stored policy {} v{} does not parse: {e}",
            record.scope, record.version
        ))
    })
}

/// The newest stored version of `scope`.
pub async fn latest(
    state: &ServerState,
    scope: &str,
) -> Result<Option<PolicyVersionRecord>, ServeError> {
    Ok(state
        .history()
        .policy_versions(scope, 1)
        .await
        .map_err(store_err)?
        .into_iter()
        .next())
}

/// The server layer: the `--policy` file, else the newest stored version.
pub async fn server_layer(state: &ServerState) -> Result<ServerLayer, ServeError> {
    if let Some(file) = state.policy_file() {
        return Ok(ServerLayer {
            source: PolicySource::File,
            spec: state.policy().map(|p| (*p).clone()),
            version: None,
            file: Some(file),
        });
    }
    let version = latest(state, SERVER_SCOPE).await?;
    let spec = version.as_ref().map(spec_of).transpose()?;
    Ok(ServerLayer {
        source: PolicySource::Server,
        spec,
        version,
        file: None,
    })
}

/// The stored version of a layer a run is pinned to, else the newest one.
/// `pin` is `None` for an unpinned run, `Some(None)` for a run admitted with
/// no policy on that layer (it stays unchecked there, #1051), and
/// `Some(Some(v))` for a run admitted under version `v`.
async fn pinned_or_latest(
    state: &ServerState,
    scope: &str,
    pin: Option<Option<u32>>,
) -> Result<Option<PolicyVersionRecord>, ServeError> {
    match pin {
        Some(None) => Ok(None),
        Some(Some(v)) => {
            match state
                .history()
                .policy_version_get(scope, v)
                .await
                .map_err(store_err)?
            {
                Some(r) => Ok(Some(r)),
                None => Err(ServeError::Unprocessable {
                    message: format!(
                        "this run was admitted under {scope} policy version {v}, which is no \
                     longer stored; it cannot run under a policy it was not checked against"
                    ),
                    details: None,
                }),
            }
        }
        None => latest(state, scope).await,
    }
}

/// The policy a run for `tenant` is held to, and the stored versions it
/// came from. With `pin`, the pinned versions (a stored run re-loaded on
/// another replica); otherwise the newest ones.
pub async fn effective(
    state: &ServerState,
    tenant: Option<&str>,
    pin: Option<&PolicyPin>,
) -> Result<(Option<PolicySpec>, PolicyPin), ServeError> {
    let mut used = PolicyPin::default();
    let server = match (pin, state.policy_file()) {
        // A run admitted under a `--policy` file keeps that content on every
        // replica, whatever file this one was started with (#1051).
        (
            Some(PolicyPin {
                file_sha256: Some(sha),
                ..
            }),
            _,
        ) => {
            used.file_sha256 = Some(sha.clone());
            Some(pinned_file(state, sha).await?)
        }
        (Some(p), _) => {
            let v = pinned_or_latest(state, SERVER_SCOPE, Some(p.server)).await?;
            used.server = v.as_ref().map(|r| r.version);
            v.as_ref().map(spec_of).transpose()?
        }
        (None, Some(_)) => {
            used.file_sha256 = state.policy_sha256();
            state.policy().map(|p| (*p).clone())
        }
        (None, None) => {
            let v = latest(state, SERVER_SCOPE).await?;
            used.server = v.as_ref().map(|r| r.version);
            v.as_ref().map(spec_of).transpose()?
        }
    };
    let tenant_spec = match tenant {
        Some(t) => {
            let v = pinned_or_latest(state, &tenant_scope(t), pin.map(|p| p.tenant)).await?;
            used.tenant = v.as_ref().map(|r| r.version);
            v.as_ref().map(spec_of).transpose()?
        }
        None => None,
    };
    let merged = match (server, tenant_spec) {
        // The layers must still merge into a valid policy, or the tenant's
        // runs are refused, never run without one (#1051).
        (Some(s), Some(t)) => Some(
            s.merge(t)
                .and_then(|m| CompiledPolicy::compile(&m).map(|_| m))
                .map_err(|e| {
                    if let Some(t) = tenant {
                        record_merge_failure(t);
                    }
                    layers_conflict(e)
                })?,
        ),
        (s, t) => s.or(t),
    };
    Ok((merged, used))
}

/// The content address of a `--policy` file's policy: the SHA-256 of its
/// canonical YAML, so layout and comments never change it.
pub fn file_sha256(spec: &PolicySpec) -> String {
    format!("{:x}", Sha256::digest(canonical_yaml(spec).as_bytes()))
}

/// The `--policy` content a run was pinned to.
async fn pinned_file(state: &ServerState, sha: &str) -> Result<PolicySpec, ServeError> {
    let scope = crate::serve::history::policies::file_scope(sha);
    match state
        .history()
        .policy_version_get(&scope, 1)
        .await
        .map_err(store_err)?
    {
        Some(r) => spec_of(&r),
        None => Err(ServeError::Unprocessable {
            message: format!(
                "this run was admitted under the --policy file with content {sha}, which is not \
                 stored; it cannot run under a policy it was not checked against"
            ),
            details: None,
        }),
    }
}

/// Store the `--policy` file's content under its content address, once at
/// startup (#1051): a run admitted under it is pinned to that address, and
/// any replica that runs it loads it from there. Idempotent.
pub async fn store_file_scope(state: &ServerState) -> Result<(), ServeError> {
    let (Some(sha), Some(spec)) = (state.policy_sha256(), state.policy()) else {
        return Ok(());
    };
    let record = PolicyVersionRecord {
        scope: crate::serve::history::policies::file_scope(&sha),
        version: 1,
        spec: serde_json::to_value(&*spec).map_err(|e| ServeError::Internal(e.to_string()))?,
        created_at: Utc::now(),
        created_by: SYSTEM_ACTOR.into(),
        approved_by: None,
        reason: Some("the --policy file runs are admitted under".into()),
        change_id: None,
        restores: None,
    };
    state
        .history()
        .policy_version_insert(&record)
        .await
        .map_err(store_err)?;
    Ok(())
}

/// A tenant's policy no longer merges with the server's (#1051): its runs are
/// refused until either layer is rolled back.
fn record_merge_failure(tenant: &str) {
    metrics::counter!("faucet_serve_policy_merge_failures_total", "tenant" => tenant.to_string())
        .increment(1);
    tracing::error!(
        tenant,
        "the tenant's policy no longer merges with the server's; its runs are refused until \
         either layer is rolled back"
    );
}

/// The server and tenant layers declare the same rule.
fn layers_conflict(e: String) -> ServeError {
    ServeError::policy_refusal(
        format!("the server and tenant policies conflict: {e}"),
        None,
    )
}

// ── Drafts ───────────────────────────────────────────────────────────────────

/// One problem with a draft, with the line it is on when known.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Problem {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    pub message: String,
}

impl Problem {
    fn at(text: &str, message: String) -> Self {
        Self {
            line: locate(text, &message),
            message,
        }
    }
}

/// The line of `text` a validation message most likely refers to. The
/// message quotes names outermost first (`rule 'r': label 'l' …`), so each
/// later name is looked for from the line the previous one was found on, and
/// the last one found wins.
fn locate(text: &str, message: &str) -> Option<usize> {
    let lines: Vec<&str> = text.lines().collect();
    let quoted = message
        .split(['\'', '`'])
        .skip(1)
        .step_by(2)
        .filter(|s| !s.trim().is_empty());
    let mut found: Option<usize> = None;
    for needle in quoted {
        let from = found.unwrap_or(0);
        if let Some(i) = lines[from..].iter().position(|l| l.contains(needle)) {
            found = Some(from + i);
        }
    }
    found.map(|i| i + 1)
}

/// Parse a draft policy (YAML or JSON) and validate it on its own.
pub fn parse_draft(text: &str) -> Result<PolicySpec, Vec<Problem>> {
    if text.trim().is_empty() {
        return Err(vec![Problem {
            line: None,
            message: "the policy is empty".into(),
        }]);
    }
    let spec: PolicySpec = crate::yaml::from_str(text).map_err(|e| {
        let raw = e.to_string();
        let message = if ["`disable`", "`remove`", "`override`"]
            .iter()
            .any(|k| raw.contains(&format!("unknown field {k}")))
        {
            "a policy cannot disable or override a rule: layers only add (a tenant policy adds \
             to the server's, a pipeline's to both)"
                .to_string()
        } else {
            raw
        };
        vec![Problem {
            line: e.line(),
            message,
        }]
    })?;
    Ok(spec)
}

/// Keys that would take something away from another layer. Layers only add.
const SUBTRACTIVE_KEYS: [&str; 3] = ["disable", "remove", "override"];

/// Parse a draft for a preview: like [`parse_draft`], but a subtractive key
/// (`disable` / `remove` / `override`) is reported on its line and the rest of
/// the draft is still parsed, so every problem shows at once.
pub fn parse_draft_all(text: &str, layer: &Layer) -> (Option<PolicySpec>, Vec<Problem>) {
    let doc: crate::yaml::Value = match crate::yaml::from_str(text) {
        Ok(v) => v,
        Err(_) => return split(parse_draft(text)),
    };
    let crate::yaml::Value::Mapping(mut map) = doc else {
        return split(parse_draft(text));
    };
    let mut problems = Vec::new();
    for key in SUBTRACTIVE_KEYS {
        let Some(value) = map.remove(crate::yaml::Value::String(key.into())) else {
            continue;
        };
        let names = match &value {
            crate::yaml::Value::Sequence(items) => items
                .iter()
                .filter_map(|v| v.as_str().map(|s| format!("`{s}`")))
                .collect::<Vec<_>>()
                .join(", "),
            crate::yaml::Value::String(s) => format!("`{s}`"),
            _ => String::new(),
        };
        let message = match (layer, names.is_empty()) {
            (Layer::Tenant(_), false) => format!(
                "A tenant policy cannot {key} a server rule. Remove `{key}`; ask the server \
                 operator about {names}."
            ),
            (Layer::Tenant(_), true) => {
                format!("A tenant policy cannot {key} a server rule. Remove `{key}`.")
            }
            (Layer::Server, _) => {
                format!("A policy cannot {key} a rule: layers only add. Remove `{key}`.")
            }
        };
        let line = text
            .lines()
            .position(|l| l.starts_with(&format!("{key}:")))
            .map(|i| i + 1);
        problems.push(Problem { line, message });
    }
    if problems.is_empty() {
        return split(parse_draft(text));
    }
    match crate::yaml::from_value::<PolicySpec>(crate::yaml::Value::Mapping(map)) {
        Ok(spec) => (Some(spec), problems),
        Err(e) => {
            problems.push(Problem {
                line: None,
                message: e.to_string(),
            });
            (None, problems)
        }
    }
}

fn split(r: Result<PolicySpec, Vec<Problem>>) -> (Option<PolicySpec>, Vec<Problem>) {
    match r {
        Ok(s) => (Some(s), Vec::new()),
        Err(p) => (None, p),
    }
}

/// Which layer a draft is for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Layer {
    Server,
    Tenant(String),
}

impl Layer {
    pub fn scope(&self) -> String {
        match self {
            Layer::Server => SERVER_SCOPE.to_string(),
            Layer::Tenant(t) => tenant_scope(t),
        }
    }

    pub fn tenant(&self) -> Option<&str> {
        match self {
            Layer::Server => None,
            Layer::Tenant(t) => Some(t),
        }
    }
}

/// Every stored tenant policy in force, by tenant.
async fn tenant_policies(state: &ServerState) -> Result<Vec<(String, PolicySpec)>, ServeError> {
    let mut out = Vec::new();
    for t in tenant_ids(state).await? {
        if let Some(r) = latest(state, &tenant_scope(&t)).await? {
            out.push((t, spec_of(&r)?));
        }
    }
    Ok(out)
}

#[cfg(feature = "tenants")]
async fn tenant_ids(state: &ServerState) -> Result<Vec<String>, ServeError> {
    Ok(state
        .history()
        .tenant_list()
        .await
        .map_err(store_err)?
        .into_iter()
        .map(|t| t.id)
        .collect())
}

#[cfg(not(feature = "tenants"))]
async fn tenant_ids(_state: &ServerState) -> Result<Vec<String>, ServeError> {
    Ok(Vec::new())
}

/// Validate `draft` for `layer` against what it merges with: a server draft
/// must validate and keep every tenant policy mergeable; a tenant draft may
/// only add to the server policy (it may not reuse a server rule name), and
/// the merge must validate — its rules may govern labels the server
/// classifies.
pub async fn check_draft(
    state: &ServerState,
    layer: &Layer,
    draft: &PolicySpec,
    text: &str,
) -> Result<Vec<Problem>, ServeError> {
    let mut problems = Vec::new();
    match layer {
        Layer::Server => {
            // `compile` validates first, so one call reports either defect.
            if let Err(e) = CompiledPolicy::compile(draft) {
                problems.push(Problem::at(text, e));
            }
            for (tenant, spec) in tenant_policies(state).await? {
                let mut clash = false;
                for rule in &spec.rules {
                    if draft.rules.iter().any(|r| r.name == rule.name) {
                        clash = true;
                        problems.push(Problem::at(
                            text,
                            format!(
                                "rule '{}' is already declared by tenant {tenant}'s policy; \
                                 choose another name",
                                rule.name
                            ),
                        ));
                    }
                }
                // Each tenant's runs are held to the merge: it must still
                // validate (a tenant rule may govern a label this draft
                // drops, #1051).
                if !clash
                    && let Err(e) = draft
                        .clone()
                        .merge(spec)
                        .and_then(|m| CompiledPolicy::compile(&m).map(drop))
                {
                    problems.push(Problem::at(
                        text,
                        format!(
                            "tenant {tenant}'s policy would no longer validate with this one: {e}"
                        ),
                    ));
                }
            }
        }
        Layer::Tenant(_) => {
            let server = server_layer(state).await?.spec;
            if let Some(server) = &server {
                for rule in &draft.rules {
                    if server.rules.iter().any(|r| r.name == rule.name) {
                        problems.push(Problem::at(
                            text,
                            format!(
                                "`{}` is a server rule. Tenant rules can only add: pick a new \
                                 name.",
                                rule.name
                            ),
                        ));
                    }
                }
            }
            if problems.is_empty() {
                // With no shared rule name the merge cannot fail; `compile`
                // validates the merged policy.
                let merged = match server {
                    Some(s) => s.merge(draft.clone()),
                    None => Ok(draft.clone()),
                };
                if let Err(e) = merged.and_then(|m| CompiledPolicy::compile(&m).map(drop)) {
                    problems.push(Problem::at(text, e));
                }
            }
        }
    }
    Ok(problems)
}

/// The draft as the canonical YAML document that is diffed and stored.
pub fn canonical_yaml(spec: &PolicySpec) -> String {
    crate::yaml::to_string(spec).unwrap_or_default()
}

/// One line of a diff: `op` is ` ` (kept), `-` (removed) or `+` (added).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DiffLine {
    pub op: char,
    pub text: String,
}

/// Most LCS table cells a [`line_diff`] allocates; a bigger middle falls back
/// to one removed block and one added block.
pub const MAX_DIFF_CELLS: usize = 1_000_000;

/// A line diff of `before` → `after`: the common prefix and suffix are kept,
/// the middle uses a longest common subsequence while it fits in
/// [`MAX_DIFF_CELLS`] and is otherwise one removed block then one added block
/// (coarser, still a true difference: applying it reproduces the draft).
pub fn line_diff(before: &str, after: &str) -> Vec<DiffLine> {
    let a: Vec<&str> = before.lines().collect();
    let b: Vec<&str> = after.lines().collect();
    let line = |op: char, t: &str| DiffLine {
        op,
        text: t.to_string(),
    };
    let mut pre = 0;
    while pre < a.len() && pre < b.len() && a[pre] == b[pre] {
        pre += 1;
    }
    let mut suf = 0;
    while suf < a.len() - pre && suf < b.len() - pre && a[a.len() - 1 - suf] == b[b.len() - 1 - suf]
    {
        suf += 1;
    }
    let (ma, mb) = (&a[pre..a.len() - suf], &b[pre..b.len() - suf]);
    let mut out: Vec<DiffLine> = a[..pre].iter().map(|t| line(' ', t)).collect();
    let (n, m) = (ma.len(), mb.len());
    if n.saturating_mul(m) > MAX_DIFF_CELLS {
        out.extend(ma.iter().map(|t| line('-', t)));
        out.extend(mb.iter().map(|t| line('+', t)));
    } else {
        // One flat table of `u32` (at most 4 MB under the cell cap).
        let w = m + 1;
        let mut lcs = vec![0u32; (n + 1) * w];
        for i in (0..n).rev() {
            for j in (0..m).rev() {
                lcs[i * w + j] = if ma[i] == mb[j] {
                    lcs[(i + 1) * w + j + 1] + 1
                } else {
                    lcs[(i + 1) * w + j].max(lcs[i * w + j + 1])
                };
            }
        }
        let (mut i, mut j) = (0, 0);
        while i < n && j < m {
            if ma[i] == mb[j] {
                out.push(line(' ', ma[i]));
                i += 1;
                j += 1;
            } else if lcs[(i + 1) * w + j] >= lcs[i * w + j + 1] {
                out.push(line('-', ma[i]));
                i += 1;
            } else {
                out.push(line('+', mb[j]));
                j += 1;
            }
        }
        out.extend(ma[i..].iter().map(|t| line('-', t)));
        out.extend(mb[j..].iter().map(|t| line('+', t)));
    }
    out.extend(a[a.len() - suf..].iter().map(|t| line(' ', t)));
    out
}

// ── Impact ───────────────────────────────────────────────────────────────────

/// One template or run whose outcome a draft changes.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ImpactEntry {
    /// `template` or `run`.
    pub kind: &'static str,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    pub why: String,
}

/// What a draft would change for the registered templates and recent runs.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Impact {
    pub templates_checked: usize,
    /// Templates whose columns are unknown before a run (no contract): their
    /// policy is checked at run time only.
    pub templates_runtime_only: usize,
    pub runs_checked: usize,
    /// Runs whose config only the run-time check can judge (a topology).
    pub runs_runtime_only: usize,
    pub newly_refused: Vec<ImpactEntry>,
    pub newly_allowed: Vec<ImpactEntry>,
    pub unchanged: usize,
    /// The window of runs considered.
    pub runs_since: Option<DateTime<Utc>>,
}

/// The first violation of `cfg` under `layer` (merged with its own block),
/// `None` when it passes, or `Err` when the config cannot be checked.
fn first_violation(
    cfg: &crate::config::PipelineConfig,
    layer: Option<&PolicySpec>,
) -> Result<Option<(String, String, String)>, String> {
    let spec = match (cfg.policy.clone(), layer.cloned()) {
        (Some(own), Some(l)) => match own.merge(l) {
            Ok(s) => s,
            Err(e) => return Ok(Some((String::new(), String::new(), e))),
        },
        (own, l) => match own.or(l) {
            Some(s) => s,
            None => return Ok(None),
        },
    };
    let report = if crate::topology::is_topology(cfg) {
        crate::policy::evaluate_topology(&spec, cfg)
    } else {
        let nodes =
            crate::expand::expand(&crate::partition::offline(cfg)).map_err(|e| e.to_string())?;
        crate::policy::evaluate_nodes(&spec, &nodes, &Default::default())
    }
    .map_err(|e| e.to_string())?;
    Ok(report
        .all_violations()
        .next()
        .map(|v| (v.rule.clone(), v.column.clone(), v.to_string())))
}

/// Whether the static pass knows any column of `cfg` (a contract on some
/// row); without one only the run-time backstop can judge it.
#[cfg_attr(not(feature = "templates"), allow(dead_code))]
fn knows_columns(cfg: &crate::config::PipelineConfig) -> bool {
    #[cfg(feature = "contract")]
    {
        cfg.pipeline.contract.is_some()
    }
    #[cfg(not(feature = "contract"))]
    {
        let _ = cfg;
        false
    }
}

/// Compare `before` and `after` over one config.
fn compare(
    impact: &mut Impact,
    kind: &'static str,
    id: String,
    version: Option<u32>,
    cfg: &crate::config::PipelineConfig,
    before: Option<&PolicySpec>,
    after: &PolicySpec,
) {
    let (Ok(b), Ok(a)) = (
        first_violation(cfg, before),
        first_violation(cfg, Some(after)),
    ) else {
        return;
    };
    match (b, a) {
        (None, Some((rule, column, why))) => impact.newly_refused.push(ImpactEntry {
            kind,
            id,
            version,
            rule: (!rule.is_empty()).then_some(rule),
            column: (!column.is_empty()).then_some(column),
            why,
        }),
        (Some((rule, column, why)), None) => impact.newly_allowed.push(ImpactEntry {
            kind,
            id,
            version,
            rule: (!rule.is_empty()).then_some(rule),
            column: (!column.is_empty()).then_some(column),
            why,
        }),
        _ => impact.unchanged += 1,
    }
}

/// How far back a preview looks at runs.
pub const IMPACT_RUN_WINDOW_DAYS: i64 = 7;
/// The most runs a preview evaluates.
const IMPACT_RUN_LIMIT: usize = 500;

/// Evaluate `after` (the merged policy a draft would put in force) against
/// `before` (the one in force) over every registered pipeline template's
/// stable version and the stored configs of recent runs (`tenant`'s only
/// for a tenant draft). A config whose columns the static pass cannot see is
/// counted as run-time only, never as unchanged-and-safe.
pub async fn impact(
    state: &ServerState,
    tenant: Option<&str>,
    before: Option<&PolicySpec>,
    after: &PolicySpec,
) -> Result<Impact, ServeError> {
    let mut out = Impact::default();
    #[cfg(feature = "templates")]
    templates_impact(state, &mut out, before, after).await?;
    let since = Utc::now() - chrono::Duration::days(IMPACT_RUN_WINDOW_DAYS);
    out.runs_since = Some(since);
    let page = state
        .history()
        .list(&crate::serve::history::ListFilter {
            since: Some(since),
            tenant: tenant.map(str::to_string),
            limit: IMPACT_RUN_LIMIT,
            ..Default::default()
        })
        .await
        .map_err(store_err)?;
    for rec in page.runs {
        // The run's policy projection (#1051); a run recorded without one
        // (a cluster run from before it) by its stored config.
        let cfg = match (&rec.policy_projection, &rec.config_body) {
            (Some(p), _) if p.opaque => None,
            (Some(p), _) => p.config.clone().and_then(probe_config_value),
            (None, Some(stored)) => crate::serve::sealed::open_body(state, &rec.run_id, stored)
                .ok()
                .and_then(|body| probe_config(&body, rec.config_format.unwrap_or_default())),
            (None, None) => None,
        };
        // A run whose config cannot be checked statically is counted, never
        // skipped.
        let Some(mut cfg) = cfg else {
            out.runs_runtime_only += 1;
            continue;
        };
        // Judge the run with the attribute trust it was admitted under.
        if !state.references().trusts_caller_attributes() {
            if rec.caller_config {
                cfg.attribute_trust = crate::config::AttributeTrust::Untrusted;
            } else if !rec.caller_params.is_empty() {
                cfg.attribute_trust = crate::config::AttributeTrust::CallerFields(
                    rec.caller_params.iter().map(|(p, _)| p.clone()).collect(),
                );
            }
        }
        out.runs_checked += 1;
        compare(
            &mut out,
            "run",
            rec.run_id.clone(),
            None,
            &cfg,
            before,
            after,
        );
    }
    Ok(out)
}

/// Matrix rows a projection keeps before it is stored as opaque.
pub const PROJECTION_MAX_ROWS: usize = 256;

/// Keys a connector spec keeps in a projection: what a policy decides on.
const PROJECTED_CONNECTOR_KEYS: [&str; 6] = [
    "type",
    "kind",
    "ref",
    "attributes",
    "transforms",
    "inherit_transforms",
];

/// Reduce a submitted config (as submitted: `${env:}`, `${file:}` and
/// secret references unresolved) to what a policy change's impact checks
/// (#1051). Connector settings and masking keys are dropped; of `vars:` and
/// `params:` only the entries the kept fields reference stay (a secret
/// param without its default, so it binds to a placeholder); every
/// remaining string goes through the secrets redactor. A topology, or a
/// config with more than [`PROJECTION_MAX_ROWS`] rows, is opaque.
pub fn projection(
    body: &str,
    format: crate::serve::load::ConfigFormat,
) -> crate::serve::history::PolicyProjection {
    use crate::serve::history::PolicyProjection;
    let opaque = PolicyProjection {
        config: None,
        opaque: true,
    };
    let doc: Option<Value> = match format {
        crate::serve::load::ConfigFormat::Json => serde_json::from_str(body).ok(),
        crate::serve::load::ConfigFormat::Yaml => crate::yaml::from_str(body).ok(),
    };
    let Some(Value::Object(mut doc)) = doc else {
        return opaque;
    };
    let topology = doc
        .get("pipeline")
        .and_then(|p| p.get("nodes"))
        .is_some_and(|n| {
            n.as_object().is_some_and(|o| !o.is_empty())
                || n.as_array().is_some_and(|a| !a.is_empty())
        });
    let rows = doc
        .get("matrix")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    if topology || rows > PROJECTION_MAX_ROWS {
        return opaque;
    }
    let vars = doc.remove("vars");
    let params = doc.remove("params");
    doc.retain(|k, _| {
        matches!(
            k.as_str(),
            "version" | "name" | "kind" | "policy" | "pipeline" | "matrix"
        )
    });
    if let Some(Value::Object(p)) = doc.get_mut("pipeline") {
        p.retain(|k, _| {
            matches!(
                k.as_str(),
                "source"
                    | "sink"
                    | "sources"
                    | "sinks"
                    | "transforms"
                    | "contract"
                    | "masking"
                    | "dlq"
            )
        });
        for key in ["source", "sink"] {
            if let Some(c) = p.get_mut(key) {
                project_connector(c);
            }
        }
        for key in ["sources", "sinks"] {
            if let Some(Value::Object(named)) = p.get_mut(key) {
                named.values_mut().for_each(project_connector);
            }
        }
        if let Some(Value::Object(dlq)) = p.get_mut("dlq") {
            dlq.retain(|k, _| k == "sink" || k == "on_batch_error");
            if let Some(sink) = dlq.get_mut("sink") {
                project_connector(sink);
            }
        }
        if let Some(Value::Object(m)) = p.get_mut("masking") {
            m.remove("key");
        }
    }
    if let Some(Value::Array(rows)) = doc.get_mut("matrix") {
        for row in rows.iter_mut() {
            if let Value::Object(r) = row {
                r.retain(|k, _| {
                    matches!(
                        k.as_str(),
                        "id" | "source"
                            | "sink"
                            | "transforms"
                            | "inherit_transforms"
                            | "parent"
                            | "depends_on"
                            | "contract"
                            | "masking"
                    )
                });
                for key in ["source", "sink"] {
                    if let Some(c) = r.get_mut(key) {
                        project_connector(c);
                    }
                }
                if let Some(Value::Object(m)) = r.get_mut("masking") {
                    m.remove("key");
                }
            }
        }
    }
    keep_referenced(&mut doc, vars, params);
    let mut config = Value::Object(doc);
    redact_strings(&mut config);
    PolicyProjection {
        config: Some(config),
        opaque: false,
    }
}

/// Names `prefix` references (`${vars.NAME…}`, `${param.NAME}`) in `v`.
fn references(v: &Value, prefix: &str, out: &mut BTreeSet<String>) {
    match v {
        Value::String(s) => {
            let open = format!("${{{prefix}.");
            let mut rest = s.as_str();
            while let Some(at) = rest.find(&open) {
                rest = &rest[at + open.len()..];
                let name: String = rest
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
                    .collect();
                if !name.is_empty() {
                    out.insert(name);
                }
            }
        }
        Value::Array(items) => items.iter().for_each(|i| references(i, prefix, out)),
        Value::Object(map) => map.values().for_each(|i| references(i, prefix, out)),
        _ => {}
    }
}

/// Put back the `vars:` and `params:` entries the projected `doc` references
/// (vars transitively); a secret param keeps no default.
fn keep_referenced(doc: &mut Map<String, Value>, vars: Option<Value>, params: Option<Value>) {
    let whole = Value::Object(doc.clone());
    if let Some(Value::Object(all)) = vars {
        let mut wanted = BTreeSet::new();
        references(&whole, "vars", &mut wanted);
        let mut kept = Map::new();
        while let Some(name) = wanted.iter().find(|n| !kept.contains_key(*n)).cloned() {
            match all.get(&name) {
                Some(v) => {
                    references(v, "vars", &mut wanted);
                    kept.insert(name, v.clone());
                }
                None => {
                    wanted.remove(&name);
                }
            }
        }
        if !kept.is_empty() {
            doc.insert("vars".into(), Value::Object(kept));
        }
    }
    if let Some(Value::Object(all)) = params {
        let mut wanted = BTreeSet::new();
        references(&Value::Object(doc.clone()), "param", &mut wanted);
        let kept: Map<String, Value> = all
            .into_iter()
            .filter(|(k, _)| wanted.contains(k))
            .map(|(k, mut decl)| {
                if let Value::Object(d) = &mut decl
                    && d.get("secret").and_then(Value::as_bool) == Some(true)
                {
                    d.remove("default");
                }
                (k, decl)
            })
            .collect();
        if !kept.is_empty() {
            doc.insert("params".into(), Value::Object(kept));
        }
    }
}

fn project_connector(c: &mut Value) {
    if let Value::Object(map) = c {
        map.retain(|k, _| PROJECTED_CONNECTOR_KEYS.contains(&k.as_str()));
        if map.contains_key("type") || map.contains_key("kind") {
            map.insert("config".into(), json!({}));
        }
    }
}

fn redact_strings(v: &mut Value) {
    match v {
        Value::String(s) => *s = crate::secrets::registry::redact_message(s),
        Value::Array(items) => items.iter_mut().for_each(redact_strings),
        Value::Object(map) => map.values_mut().for_each(redact_strings),
        _ => {}
    }
}

/// What putting `draft` in force for `layer` would change. A server change
/// is measured on the server layer (tenant layers only add to it); a tenant
/// change on that tenant's merged policy and its own runs.
pub async fn draft_impact(
    state: &ServerState,
    layer: &Layer,
    draft: PolicySpec,
) -> Result<Impact, ServeError> {
    let server_spec = server_layer(state).await?.spec;
    let (before, after) = match layer {
        Layer::Server => (server_spec, draft),
        Layer::Tenant(t) => {
            let (in_force, _) = effective(state, Some(t), None).await?;
            let after = match server_spec {
                Some(server) => server.merge(draft).map_err(layers_conflict)?,
                None => draft,
            };
            (in_force, after)
        }
    };
    impact(state, layer.tenant(), before.as_ref(), &after).await
}

/// A stored config, placeholder-bound and validated, for a static check.
fn probe_config(
    body: &str,
    format: crate::serve::load::ConfigFormat,
) -> Option<crate::config::PipelineConfig> {
    let doc: Value = match format {
        crate::serve::load::ConfigFormat::Json => serde_json::from_str(body).ok()?,
        crate::serve::load::ConfigFormat::Yaml => crate::yaml::from_str(body).ok()?,
    };
    probe_config_value(doc)
}

/// [`probe_config`] over a parsed document.
fn probe_config_value(mut doc: Value) -> Option<crate::config::PipelineConfig> {
    crate::params::bind_document(
        &mut doc,
        &crate::params::SuppliedParams::new(),
        crate::params::BindMode::Placeholder,
    )
    .ok()?;
    crate::config::PipelineConfig::from_value(doc).ok()
}

/// Check a registered pipeline template (its `version`, else stable, else
/// newest) against the policy in force for `tenant`, statically: params are
/// bound to placeholders and nothing is resolved or run.
#[cfg(feature = "templates")]
pub async fn check_template(
    state: &ServerState,
    tenant: Option<&str>,
    id: &str,
    version: Option<u32>,
) -> Result<Value, ServeError> {
    let store = state.history();
    let st = crate::templates::template_state(&store, id)
        .await
        .map_err(|e| ServeError::Unprocessable {
            message: e.to_string(),
            details: None,
        })?;
    let version = version
        .or(st.stable)
        .or(st.newest)
        .ok_or(ServeError::NotFound)?;
    let rec = store
        .template_get(id, Some(version))
        .await
        .map_err(store_err)?
        .ok_or(ServeError::NotFound)?;
    if rec.kind != crate::hub::TemplateKind::Pipeline {
        return Err(ServeError::Unprocessable {
            message: format!(
                "'{id}' is a {} template; only a pipeline template can be checked on its own",
                rec.kind
            ),
            details: None,
        });
    }
    let cfg = probe_config(&rec.body, rec.format).ok_or_else(|| ServeError::Unprocessable {
        message: format!("template '{id}' v{version} does not load"),
        details: None,
    })?;
    let (layer, _) = effective(state, tenant, None).await?;
    let spec = match (cfg.policy.clone(), layer) {
        (Some(own), Some(l)) => Some(
            own.merge(l)
                .map_err(|e| ServeError::policy_refusal(e, None))?,
        ),
        (own, l) => own.or(l),
    };
    let Some(spec) = spec else {
        return Ok(json!({ "loaded": false, "template": id, "version": version }));
    };
    let report = if crate::topology::is_topology(&cfg) {
        crate::policy::evaluate_topology(&spec, &cfg)
    } else {
        let nodes = crate::expand::expand(&crate::partition::offline(&cfg))
            .map_err(|e| ServeError::BadConfig(e.to_string()))?;
        crate::policy::evaluate_nodes(&spec, &nodes, &Default::default())
    }
    .map_err(|e| ServeError::BadConfig(e.to_string()))?;
    let mut v = serde_json::to_value(&report).map_err(|e| ServeError::Internal(e.to_string()))?;
    v["template"] = json!(id);
    v["version"] = json!(version);
    Ok(v)
}

#[cfg(feature = "templates")]
async fn templates_impact(
    state: &ServerState,
    out: &mut Impact,
    before: Option<&PolicySpec>,
    after: &PolicySpec,
) -> Result<(), ServeError> {
    let store = state.history();
    let summaries = crate::templates::list_with_state(&store)
        .await
        .map_err(|e| ServeError::Internal(e.to_string()))?;
    for t in summaries {
        if t.kind != crate::hub::TemplateKind::Pipeline {
            continue;
        }
        let Some(version) = t.state.as_ref().and_then(|s| s.stable.or(s.newest)) else {
            continue;
        };
        let Some(rec) = store
            .template_get(&t.id, Some(version))
            .await
            .map_err(store_err)?
        else {
            continue;
        };
        let Some(cfg) = probe_config(&rec.body, rec.format) else {
            continue;
        };
        out.templates_checked += 1;
        if !knows_columns(&cfg) {
            out.templates_runtime_only += 1;
        }
        compare(
            out,
            "template",
            t.id.clone(),
            Some(version),
            &cfg,
            before,
            after,
        );
    }
    Ok(())
}

// ── Refusals ─────────────────────────────────────────────────────────────────

/// One refusal by the policy, at submit or at run time.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Refusal {
    pub id: String,
    pub at: DateTime<Utc>,
    /// `submit` (the static gate) or `runtime` (the backstop).
    pub phase: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    pub principal: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rule: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sink: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sink_kind: Option<String>,
    /// `server` or `tenant`: the layer whose rule refused it, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layer: Option<String>,
    /// `refused` (submit), `failed` or `quarantined` (run time).
    pub outcome: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// The detail a `policy.denied` audit entry carries: the first violation.
pub fn refusal_detail(phase: &str, v: Option<&faucet_core::Violation>, outcome: &str) -> String {
    let mut d = json!({ "phase": phase, "outcome": outcome });
    if let Some(v) = v {
        d["rule"] = json!(v.rule);
        d["column"] = json!(v.column);
        d["label"] = json!(v.label);
        d["sink"] = json!(v.sink);
        d["sink_kind"] = json!(v.sink_kind);
    }
    d.to_string()
}

/// Refusals newest first, `tenant`'s only when given.
pub async fn refusals(
    state: &ServerState,
    tenant: Option<&str>,
    since: Option<DateTime<Utc>>,
    limit: usize,
) -> Result<Vec<Refusal>, ServeError> {
    let entries = state
        .history()
        .list_audit(&crate::serve::history::AuditFilter {
            action: Some("policy.denied".into()),
            tenant: tenant.map(str::to_string),
            since,
            limit,
            ..Default::default()
        })
        .await
        .map_err(store_err)?;
    let server_rules: BTreeSet<String> = server_layer(state)
        .await?
        .spec
        .map(|s| s.rules.into_iter().map(|r| r.name).collect())
        .unwrap_or_default();
    Ok(entries
        .into_iter()
        // Template-param refusals share the action but are not data-flow
        // decisions.
        .filter(|e| e.target.as_deref() != Some("template params"))
        .map(|e| {
            let d: Value = e
                .detail
                .as_deref()
                .and_then(|t| serde_json::from_str(t).ok())
                .unwrap_or(Value::Null);
            let s = |k: &str| d.get(k).and_then(Value::as_str).map(str::to_string);
            let runtime = e.principal == "runtime";
            let rule = s("rule");
            Refusal {
                id: e.id,
                at: e.timestamp,
                phase: s("phase")
                    .unwrap_or_else(|| if runtime { "runtime" } else { "submit" }.to_string()),
                run_id: e.run_id,
                target: e.target,
                layer: rule.as_ref().map(|r| {
                    if server_rules.contains(r) || e.tenant.is_none() {
                        "server"
                    } else {
                        "tenant"
                    }
                    .to_string()
                }),
                tenant: e.tenant,
                principal: e.principal,
                rule,
                column: s("column"),
                label: s("label"),
                sink: s("sink"),
                sink_kind: s("sink_kind"),
                outcome: s("outcome")
                    .unwrap_or_else(|| if runtime { "failed" } else { "refused" }.to_string()),
                message: s("message"),
            }
        })
        .collect())
}

// ── Summary ──────────────────────────────────────────────────────────────────

/// A rule as a tenant principal sees a server rule: its name, the label it
/// governs and what it requires — not the classifications behind it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct RuleOutline {
    pub name: String,
    pub label: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sink_kind: Vec<String>,
    /// A one-line statement of what satisfies the rule.
    pub requires: String,
    pub on_runtime: &'static str,
}

/// What satisfies `rule`, in one line.
pub fn requires_text(rule: &faucet_core::PolicyRule) -> String {
    if rule.deny {
        return if rule.mask.is_empty() {
            "never (deny)".into()
        } else {
            format!("only masked by {}", rule.mask.join(" or "))
        };
    }
    let mut parts: Vec<String> = rule
        .require
        .iter()
        .map(|(k, v)| format!("sink {k} in [{}]", v.join(", ")))
        .collect();
    if !rule.mask.is_empty() {
        parts.push(format!("masked by {}", rule.mask.join(" or ")));
    }
    parts.join(", or ")
}

/// Outline every rule of `spec`.
pub fn outline(spec: &PolicySpec) -> Vec<RuleOutline> {
    spec.rules
        .iter()
        .map(|r| RuleOutline {
            name: r.name.clone(),
            label: r.when.label.clone(),
            sink_kind: r.when.sink_kind.clone(),
            requires: requires_text(r),
            on_runtime: r.on_runtime.as_str(),
        })
        .collect()
}

/// Columns the catalog has seen in the last 30 days that a classification
/// labels by name, per label: `{label: {columns, datasets}}`.
pub async fn columns_seen(state: &ServerState, spec: &PolicySpec) -> BTreeMap<String, Value> {
    #[cfg_attr(not(feature = "catalog"), allow(unused_mut))]
    let mut out = BTreeMap::new();
    let Ok(compiled) = CompiledPolicy::compile(spec) else {
        return out;
    };
    #[cfg(feature = "catalog")]
    {
        let since = Utc::now() - chrono::Duration::days(30);
        // Newest first: page until the datasets are older than the window
        // (bounded at `PAGES` pages, so a huge catalog cannot stall a poll),
        // rather than silently reading only the first 1,000 (E-P-14).
        const PAGE: usize = 500;
        const PAGES: usize = 20;
        let mut counts: BTreeMap<String, (usize, BTreeSet<String>)> = BTreeMap::new();
        let mut cursor: Option<String> = None;
        for _ in 0..PAGES {
            let Ok(page) = state
                .history()
                .catalog_list_datasets(&crate::serve::history::catalog::CatalogListFilter {
                    limit: PAGE,
                    cursor: cursor.clone(),
                    ..Default::default()
                })
                .await
            else {
                return out;
            };
            let past_window = page.datasets.last().is_some_and(|d| d.last_seen < since);
            for ds in page.datasets.iter().filter(|d| d.last_seen >= since) {
                let Some(schema) = &ds.current_schema else {
                    continue;
                };
                let mut paths = Vec::new();
                schema_paths(schema, "", &mut paths);
                for p in paths {
                    for label in compiled.labels_for_name(&p) {
                        let e = counts.entry(label).or_default();
                        e.0 += 1;
                        e.1.insert(ds.id.clone());
                    }
                }
            }
            cursor = page.next_cursor;
            if past_window || cursor.is_none() {
                break;
            }
        }
        for (label, (columns, datasets)) in counts {
            out.insert(
                label,
                json!({ "columns": columns, "datasets": datasets.len() }),
            );
        }
    }
    #[cfg(not(feature = "catalog"))]
    let _ = (state, compiled);
    out
}

/// Every property path of an inferred schema (`a`, `a.b`, …).
#[cfg_attr(not(feature = "catalog"), allow(dead_code))]
fn schema_paths(schema: &Value, prefix: &str, out: &mut Vec<String>) {
    let Some(props) = schema.get("properties").and_then(Value::as_object) else {
        return;
    };
    for (k, v) in props {
        let path = if prefix.is_empty() {
            k.clone()
        } else {
            format!("{prefix}.{k}")
        };
        out.push(path.clone());
        schema_paths(v, &path, out);
    }
}

/// Sink attributes declared by registered templates (stable versions):
/// how many sinks declare any, and the attribute names.
pub async fn sink_attributes(state: &ServerState) -> Value {
    let mut sinks = 0usize;
    let mut names: BTreeSet<String> = BTreeSet::new();
    #[cfg(feature = "templates")]
    {
        let store = state.history();
        // The shared, cached list (a display read), not a fresh assembly of
        // every template's state (E-P-14).
        if let Ok(summaries) = crate::serve::handlers::templates::cached_list(state).await {
            for t in summaries.iter() {
                let Some(v) = t.state.as_ref().and_then(|s| s.stable.or(s.newest)) else {
                    continue;
                };
                let Ok(Some(rec)) = store.template_get(&t.id, Some(v)).await else {
                    continue;
                };
                let Ok(doc) = crate::templates::parse_body(&rec.body, rec.format) else {
                    continue;
                };
                for attrs in sink_attribute_maps(&doc) {
                    sinks += 1;
                    names.extend(attrs);
                }
            }
        }
    }
    #[cfg(not(feature = "templates"))]
    let _ = state;
    json!({ "sinks": sinks, "attributes": names })
}

/// The attribute names of every sink a config document declares.
#[cfg_attr(not(feature = "templates"), allow(dead_code))]
fn sink_attribute_maps(doc: &Value) -> Vec<Vec<String>> {
    let keys = |v: &Value| -> Option<Vec<String>> {
        v.get("attributes")
            .and_then(Value::as_object)
            .filter(|m| !m.is_empty())
            .map(|m| m.keys().cloned().collect())
    };
    let mut out = Vec::new();
    if let Some(s) = doc.pointer("/pipeline/sink").and_then(keys) {
        out.push(s);
    }
    if let Some(m) = doc.pointer("/pipeline/sinks").and_then(Value::as_object) {
        out.extend(m.values().filter_map(keys));
    }
    if let Some(s) = doc.get("sink").and_then(keys) {
        out.push(s);
    }
    out
}

/// Refusals in the last 7 days, split by phase.
pub async fn refusal_counts(state: &ServerState, tenant: Option<&str>) -> Value {
    let since = Utc::now() - chrono::Duration::days(7);
    // Counted in the history (SQL `COUNT`), never by loading the rows (#1190, SERVE-API-L15).
    let (total, submit) = state
        .history()
        .policy_refusal_counts(tenant, since)
        .await
        .unwrap_or_default();
    json!({ "total": total, "submit": submit, "runtime": total.saturating_sub(submit) })
}

#[cfg(test)]
mod tests;
