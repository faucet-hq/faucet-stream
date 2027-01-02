//! Role-based access control for the `faucet serve` control plane (#205).
//!
//! The default single-`--auth-token` mode is one implicit `admin` principal. A
//! `--auth-config <file>` promotes serve to a multi-principal deployment: a list
//! of `{ name, token, role }` principals, each token mapped to a [`Role`] that
//! grants a fixed set of [`Permission`]s. Every `/v1` route declares the
//! permission it needs ([`required_permission`]); the auth middleware
//! (`serve::auth::require_auth`) resolves the bearer token to an
//! [`AuthContext`] and denies (`403`) any request whose role lacks the permission.
//!
//! Tokens are compared in constant time (via `serve::auth::constant_time_eq`)
//! and never appear in `{:?}` output — [`PrincipalSpec`]'s `Debug` masks them,
//! and the server registers every token with the redaction writer at startup.

use crate::error::{CliError, CliResult};
use axum::http::Method;
use serde::{Deserialize, Serialize};
use std::path::Path;

/// A discrete capability a route requires. Roles grant a fixed set of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Permission {
    /// Read run records / logs (`GET /v1/runs*`).
    RunRead,
    /// Submit / cancel / delete runs (`POST`/`DELETE /v1/runs*`).
    RunWrite,
    /// Read the connector/transform schema catalog (`GET /v1/schemas*`).
    SchemaRead,
    /// Run the preflight probe (`POST /v1/doctor`).
    Doctor,
    /// Fire an event-driven trigger (`POST`/`PUT /v1/triggers/{name}`).
    TriggerFire,
    /// Inspect a dead-letter-queue location (`POST /v1/dlq/inspect`) — read-only.
    DlqRead,
    /// Replay / discard dead-letter-queue envelopes
    /// (`POST /v1/dlq/replay`, `POST /v1/dlq/discard`).
    DlqManage,
    /// Read the Data Movement Catalog (`GET /v1/catalog/*`, #279) — read-only.
    CatalogRead,
    /// Read the pipeline template registry (`GET /v1/templates*`, #444) —
    /// read-only. Also required to *resolve* a template when triggering a run.
    TemplateRead,
    /// Manage the pipeline template registry's lifecycle (#444, #698): register
    /// templates and versions, launch, roll back, deprecate, assign channels,
    /// delete, sync and publish. Admin-only: a launch changes what every
    /// unpinned caller runs, so it is a release decision, not an operator's.
    /// Triggering a registered template is `RunWrite`.
    TemplateAdmin,
    /// Read the local sink output ledger (`GET /v1/local-outputs`, #587) —
    /// read-only, granted to every role from `viewer` up. It lists paths and
    /// sizes of the server's own output files, which anyone who can already read
    /// the catalog can see there too.
    LocalOutputRead,
    /// Delete local sink output files (`DELETE /v1/local-outputs/{id}`,
    /// `POST /v1/local-outputs/cleanup`, #587). Destructive, so `operator` up: a
    /// principal that can already submit runs can already write these files, and
    /// a `viewer` must never be able to delete data. Guarded further in the
    /// console — "clean all" needs an explicit confirm.
    LocalOutputManage,
    /// Undo a run (`POST /v1/runs/{id}/rollback`, #706) — admin-only: it
    /// rewrites destination rows and rewinds a bookmark, a release-grade
    /// decision rather than an operator's.
    Rollback,
    /// Read the audit log (`GET /v1/audit`) — admin-only.
    AuditRead,
    /// Hot-reload the server's `--default-config` (`POST /v1/reload`) — admin-only.
    Reload,
    /// Read the caller's own principal, role and permissions (`GET /v1/whoami`,
    /// #698) — every role, so a client can shape itself to what it may do.
    Identity,
    /// Plan a config without running it (`POST /v1/plan`, #283/#707): the
    /// resolved row, an offline sample pass, the schema delta and the
    /// downstream impact. Nothing is written, but the submitted config is
    /// loaded on the server — its `${env:}` / `${file:}` / secret references
    /// resolve and discovery fan-out reaches its hosts — so `operator` up, like
    /// `POST /v1/doctor`.
    Plan,
    /// Annotate a catalogued dataset with owners and declared consumers
    /// (`POST /v1/catalog/datasets/{id}/consumers`, #707). Changes shared
    /// metadata that impact reports name, so `operator` up; a viewer reads it.
    CatalogAnnotate,
    /// Read cost & usage accounting (`GET /v1/usage`, #704) — read-only,
    /// every role from `viewer` up: the same volumes the catalog already
    /// shows, priced.
    UsageRead,
    /// Read change requests (`GET /v1/changes*`, #703) — viewer+.
    ChangeRead,
    /// Propose a change request (`POST /v1/changes`, the MCP `propose_*`
    /// tools, #703) — operator+: the same scope that may submit a run.
    ChangeRequest,
    /// Approve or reject a change request (`POST /v1/changes/{id}/approve` /
    /// `reject`, #703) — operator+ to reach the route; the `approvals:`
    /// policy in `--auth-config` then decides per kind who counts.
    ChangeApprove,
    /// Read a pipeline's health screen (`GET`/`POST /v1/status`, #732) —
    /// read-only, every role from `viewer` up.
    StatusRead,
    /// Read, move or reset a pipeline row's durable state
    /// (`/v1/state/{pipeline}/{row}`, #735) — admin-only: moving a bookmark
    /// skips or replays data, a release-grade decision.
    StateAdmin,
    /// Read tenants and their connections' state (`GET /v1/tenants*`,
    /// `GET /v1/connect/providers`, #709) — viewer+. Credentials are never
    /// returned.
    TenantRead,
    /// Create, update, suspend and delete tenants (#709) — admin-only:
    /// deleting a tenant removes its runs, state and connections.
    TenantAdmin,
    /// Store, replace and delete a tenant's connections and start hosted
    /// OAuth connect flows (#709) — operator+.
    ConnectionManage,
    /// List and read schedules (`GET /v1/schedules*`, #1044) — viewer+.
    ScheduleRead,
    /// Create, edit, pause, resume, delete and run a schedule now (#1044) —
    /// operator+. A tenant-scoped principal reaches only its tenant's own.
    ScheduleWrite,
    /// List and read feeds, their deliveries, tokens (never the token text),
    /// event envelopes and refusals (`GET /v1/feeds*`, #1034) — viewer+.
    FeedRead,
    /// Create and edit a feed and its deliveries, pause, resume and deliver
    /// now, issue and revoke its tokens (#1034) — operator+. A tenant-scoped
    /// principal reaches only its tenant's feeds.
    FeedWrite,
    /// Delete a feed, replay, skip and recover a delivery, and read an
    /// event's payload (#1034) — admin-only.
    FeedAdmin,
    /// Read the data-flow policy in force, its versions and its refusals
    /// (`GET /v1/policy*`, `GET /v1/tenants/{tenant}/policy`, #1043) —
    /// viewer+. A tenant principal sees the server rules that apply to it,
    /// not the rest of the server policy.
    PolicyRead,
    /// Propose a policy change or rollback and preview a draft
    /// (`POST /v1/policy[/preview|/rollback]` and the tenant equivalents,
    /// #1043) — admin-only. Every change still needs a second admin's
    /// approval before it is enforced.
    PolicyAdmin,
}

impl Permission {
    /// Every permission, in declaration order.
    pub const ALL: [Permission; 34] = [
        Permission::RunRead,
        Permission::RunWrite,
        Permission::SchemaRead,
        Permission::Doctor,
        Permission::TriggerFire,
        Permission::DlqRead,
        Permission::DlqManage,
        Permission::CatalogRead,
        Permission::TemplateRead,
        Permission::TemplateAdmin,
        Permission::LocalOutputRead,
        Permission::LocalOutputManage,
        Permission::Rollback,
        Permission::AuditRead,
        Permission::Reload,
        Permission::Identity,
        Permission::Plan,
        Permission::CatalogAnnotate,
        Permission::UsageRead,
        Permission::ChangeRead,
        Permission::ChangeRequest,
        Permission::ChangeApprove,
        Permission::StatusRead,
        Permission::StateAdmin,
        Permission::TenantRead,
        Permission::TenantAdmin,
        Permission::ConnectionManage,
        Permission::ScheduleRead,
        Permission::ScheduleWrite,
        Permission::FeedRead,
        Permission::FeedWrite,
        Permission::FeedAdmin,
        Permission::PolicyRead,
        Permission::PolicyAdmin,
    ];
}

/// A named role. Roles are a fixed, built-in ladder — `viewer` ⊂ `operator` ⊂
/// `admin` — chosen so the common cases (read-only dashboard user, run
/// operator, full admin) need no custom permission wiring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, faucet_core::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Read-only: runs + logs + schemas.
    Viewer,
    /// Everything a viewer can do, plus submit/cancel/delete runs (including
    /// triggering registered templates), doctor, and firing triggers.
    Operator,
    /// Full access, including the template lifecycle and the audit log.
    Admin,
}

impl Role {
    /// Whether this role grants `perm`.
    pub fn grants(self, perm: Permission) -> bool {
        use Permission::*;
        match self {
            Role::Viewer => {
                matches!(
                    perm,
                    RunRead
                        | SchemaRead
                        | DlqRead
                        | CatalogRead
                        | TemplateRead
                        | LocalOutputRead
                        | Identity
                        | UsageRead
                        | ChangeRead
                        | StatusRead
                        | TenantRead
                        | ScheduleRead
                        | FeedRead
                        | PolicyRead
                )
            }
            Role::Operator => {
                matches!(
                    perm,
                    RunRead
                        | SchemaRead
                        | DlqRead
                        | CatalogRead
                        | TemplateRead
                        | RunWrite
                        | Doctor
                        | TriggerFire
                        | DlqManage
                        | LocalOutputRead
                        | LocalOutputManage
                        | Identity
                        | Plan
                        | CatalogAnnotate
                        | UsageRead
                        | ChangeRead
                        | ChangeRequest
                        | ChangeApprove
                        | StatusRead
                        | TenantRead
                        | ConnectionManage
                        | ScheduleRead
                        | ScheduleWrite
                        | FeedRead
                        | FeedWrite
                        | PolicyRead
                )
            }
            Role::Admin => true,
        }
    }

    /// Every permission this role grants, in declaration order.
    pub fn permissions(self) -> Vec<Permission> {
        Permission::ALL
            .into_iter()
            .filter(|p| self.grants(*p))
            .collect()
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Role::Viewer => "viewer",
            Role::Operator => "operator",
            Role::Admin => "admin",
        }
    }
}

/// One principal entry in an `--auth-config` file: a human-readable `name`, its
/// bearer `token`, and the `role` it is granted.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrincipalSpec {
    pub name: String,
    pub token: String,
    pub role: Role,
    /// Confine this principal to one tenant (#709): it reaches only that
    /// tenant's routes, runs, change requests and usage.
    #[serde(default)]
    pub tenant: Option<String>,
}

// Hand-written Debug so a `{:?}` of a spec (or the RbacConfig embedding it) never
// prints the bearer token in clear — mirrors `AuthMode`'s masking.
impl std::fmt::Debug for PrincipalSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrincipalSpec")
            .field("name", &self.name)
            .field("token", &"***")
            .field("role", &self.role)
            .field("tenant", &self.tenant)
            .finish()
    }
}

/// File shape for `--auth-config` (`{ principals: [ … ] }`), parsed from YAML or
/// JSON (YAML is a JSON superset, so one parser handles both).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthConfigFile {
    principals: Vec<PrincipalSpec>,
    /// Who may approve which change requests (#703).
    #[serde(default)]
    approvals: Option<crate::serve::changes::ApprovalPolicy>,
}

/// A validated RBAC configuration: a non-empty set of principals with unique
/// names and unique, non-empty tokens.
#[derive(Debug, Clone)]
pub struct RbacConfig {
    principals: Vec<PrincipalSpec>,
    tokens: TokenIndex,
    /// The `approvals:` block (#703); default = admins approve, one each, no
    /// self-approval.
    approvals: crate::serve::changes::ApprovalPolicy,
}

/// Principals by a keyed digest of their token.
#[derive(Clone)]
struct TokenIndex {
    key: [u8; 32],
    by_digest: std::collections::HashMap<[u8; 32], usize>,
}

impl TokenIndex {
    fn of(principals: &[PrincipalSpec]) -> Self {
        let mut key = [0u8; 32];
        key[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        key[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        let mut index = Self {
            key,
            by_digest: std::collections::HashMap::with_capacity(principals.len()),
        };
        for (at, p) in principals.iter().enumerate() {
            index.by_digest.insert(index.digest(&p.token), at);
        }
        index
    }

    fn digest(&self, token: &str) -> [u8; 32] {
        use sha2::Digest as _;
        let mut hasher = sha2::Sha256::new();
        hasher.update(self.key);
        hasher.update(token.as_bytes());
        hasher.finalize().into()
    }

    fn candidate(&self, token: &str) -> Option<usize> {
        self.by_digest.get(&self.digest(token)).copied()
    }
}

impl std::fmt::Debug for TokenIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenIndex")
            .field("principals", &self.by_digest.len())
            .finish()
    }
}

/// The resolved identity for one request, carried in the request extensions for
/// handlers (and the audit writer) to read. Holds no token.
#[derive(Debug, Clone)]
pub struct AuthContext {
    pub principal: String,
    pub role: Role,
    pub source_ip: Option<String>,
    /// The tenant this principal is confined to (#709); `None` = every tenant.
    pub tenant: Option<String>,
}

/// Whether `name` is one the server gives its own actors (`system:<task>`,
/// `trigger:<name>`, `sync:<origin>`, `runtime`). No `--auth-config`
/// principal may take such a name, so a requester that holds one was never a
/// configured principal.
pub fn is_server_identity(name: &str) -> bool {
    name == "runtime"
        || ["system:", "trigger:", "sync:"]
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

impl AuthContext {
    /// The tenant a listing is filtered to (#709): a tenant-scoped principal
    /// always sees its own tenant — naming another is a 404, so existence
    /// does not leak — and anyone else sees `requested` (or everything).
    pub fn tenant_filter(
        &self,
        requested: Option<String>,
    ) -> Result<Option<String>, crate::serve::error::ServeError> {
        match (&self.tenant, requested) {
            (Some(own), Some(r)) if &r != own => Err(crate::serve::error::ServeError::NotFound),
            (Some(own), _) => Ok(Some(own.clone())),
            (None, r) => Ok(r),
        }
    }

    /// Whether this principal may see a record belonging to `tenant`: an
    /// unscoped principal sees everything, a scoped one only its own.
    pub fn sees_tenant(&self, tenant: Option<&str>) -> bool {
        self.tenant.as_deref().is_none_or(|own| tenant == Some(own))
    }

    /// Whether this principal may read a stored template body, which can
    /// hold inline credentials: unscoped admins only.
    pub fn reads_template_bodies(&self) -> bool {
        self.role == Role::Admin && self.tenant.is_none()
    }

    /// Actor for a server-internal task (the change-request expiry sweep,
    /// #703) — `system:<name>`, an admin for audit attribution.
    pub fn system(name: &str) -> Self {
        Self {
            principal: format!("system:{name}"),
            role: Role::Admin,
            source_ip: None,
            tenant: None,
        }
    }

    /// Actor for a trigger-originated (non-HTTP) submission — `trigger:<name>`,
    /// treated as an operator for audit attribution.
    pub fn trigger(name: &str) -> Self {
        Self {
            principal: format!("trigger:{name}"),
            role: Role::Operator,
            source_ip: None,
            tenant: None,
        }
    }

    /// Actor for an event the running pipeline itself raised — a data-flow
    /// policy's runtime backstop denying a page (#702). Attributed to
    /// `runtime`, never to the principal who submitted the run.
    pub fn runtime() -> Self {
        Self {
            principal: "runtime".to_string(),
            role: Role::Operator,
            source_ip: None,
            tenant: None,
        }
    }
}

impl RbacConfig {
    /// Load + validate an `--auth-config` file (YAML or JSON).
    ///
    /// `${env:}` / `${file:}` / `${secret:}` and secret-manager references
    /// (`${vault:…}`, …) resolve before the file is read. The file itself and
    /// the variables, files and secrets it names are protected from every
    /// config the server loads. A token that still contains `${` is refused.
    pub fn from_file(path: &Path) -> CliResult<Self> {
        let at = |e: &dyn std::fmt::Display| {
            CliError::Serve(format!("--auth-config {}: {e}", path.display()))
        };
        let text = std::fs::read_to_string(path).map_err(|e| {
            CliError::Serve(format!("reading --auth-config {}: {e}", path.display()))
        })?;
        let mut doc: serde_json::Value = crate::yaml::from_str(&text).map_err(|e| {
            CliError::Serve(format!("parsing --auth-config {}: {e}", path.display()))
        })?;
        crate::serve::load::protect_input(path, &doc);
        crate::interpolate::interpolate_value(&mut doc).map_err(|e| at(&e))?;
        resolve_secret_refs(&mut doc).map_err(|e| at(&e))?;
        crate::interpolate::unescape_value(&mut doc);
        let file: AuthConfigFile = serde_json::from_value(doc).map_err(|e| {
            CliError::Serve(format!("parsing --auth-config {}: {e}", path.display()))
        })?;
        if let Some(p) = file.principals.iter().find(|p| p.token.contains("${")) {
            return Err(at(&format!(
                "principal '{}' has a token containing an unresolved `${{…}}` reference; use \
                 `${{env:VAR}}`, `${{file:PATH}}` or a secret-manager reference",
                p.name
            )));
        }
        let mut cfg = Self::new(file.principals)?;
        if let Some(approvals) = file.approvals {
            approvals
                .validate()
                .map_err(|e| CliError::Serve(format!("--auth-config {}: {e}", path.display())))?;
            cfg.approvals = approvals;
        }
        Ok(cfg)
    }

    /// The current role and tenant of the principal named `name`, if any.
    pub fn principal(&self, name: &str) -> Option<(Role, Option<&str>)> {
        self.principals
            .iter()
            .find(|p| p.name == name)
            .map(|p| (p.role, p.tenant.as_deref()))
    }

    /// The approval policy (#703) this config carries.
    pub fn approvals(&self) -> &crate::serve::changes::ApprovalPolicy {
        &self.approvals
    }

    /// Refuse a policy under which no change of one of `kinds` could ever be
    /// approved: each rule needs at least its `min_approvers` principals that
    /// may approve it (#1051).
    pub fn check_approvers(
        &self,
        kinds: &[crate::serve::changes::ChangeKind],
    ) -> Result<(), String> {
        self.check_approvers_for("schedule", kinds)
    }

    /// [`check_approvers`](Self::check_approvers) for a `what` change
    /// (`schedule`, `feed`).
    pub fn check_approvers_for(
        &self,
        what: &str,
        kinds: &[crate::serve::changes::ChangeKind],
    ) -> Result<(), String> {
        for kind in kinds {
            let min = self.approvals.effective(*kind).min_approvers as usize;
            let able = self
                .principals
                .iter()
                .filter(|p| {
                    let who = AuthContext {
                        principal: p.name.clone(),
                        role: p.role,
                        source_ip: None,
                        tenant: p.tenant.clone(),
                    };
                    self.approvals.may_approve(*kind, &who, "").is_ok()
                })
                .count();
            if able < min {
                return Err(format!(
                    "a {what} change needs approvals under the {rules} rule(s) of \
                     --require-approval, and only {able} principal(s) in --auth-config may \
                     approve a {kind} change (its rule needs {min}); add approvers or change \
                     the `approvals:` rules",
                    kind = kind.as_str(),
                    rules = kinds
                        .iter()
                        .map(|k| k.as_str())
                        .collect::<Vec<_>>()
                        .join(" and ")
                ));
            }
        }
        Ok(())
    }

    /// Build an in-memory config from the `--read-token` / `--write-token` /
    /// `--admin-token` trio (#608).
    ///
    /// The ergonomic form of the common split — dashboards read, operators
    /// write, one admin — with no file to author. Returns `None` when none of
    /// the three is set, so the caller falls through to the other auth modes.
    ///
    /// Any subset may be set: a deployment that only ever hands out a read
    /// token and an admin token should not have to invent an operator one.
    /// The same validation as a file config applies, so an empty or reused
    /// token is rejected at startup rather than silently granting the wrong
    /// role.
    pub fn from_token_trio(
        read: Option<&str>,
        write: Option<&str>,
        admin: Option<&str>,
    ) -> CliResult<Option<Self>> {
        let wanted = [
            ("read", read, Role::Viewer),
            ("write", write, Role::Operator),
            ("admin", admin, Role::Admin),
        ];
        let principals: Vec<PrincipalSpec> = wanted
            .iter()
            .filter_map(|(name, token, role)| {
                token.map(|t| PrincipalSpec {
                    name: (*name).to_string(),
                    token: t.to_string(),
                    role: *role,
                    tenant: None,
                })
            })
            .collect();
        if principals.is_empty() {
            return Ok(None);
        }
        for p in &principals {
            if p.token.trim().is_empty() {
                return Err(CliError::Serve(format!(
                    "--{}-token must not be empty (omit the flag to not issue that token, \
                     or use --no-auth to disable authentication entirely)",
                    p.name
                )));
            }
        }
        Self::new(principals).map(Some)
    }

    /// Build from an already-parsed principal list, validating invariants.
    pub fn new(principals: Vec<PrincipalSpec>) -> CliResult<Self> {
        if principals.is_empty() {
            return Err(CliError::Serve(
                "--auth-config must define at least one principal".into(),
            ));
        }
        let mut seen_names = std::collections::HashSet::new();
        let mut seen_tokens = std::collections::HashSet::new();
        for p in &principals {
            if p.name.trim().is_empty() {
                return Err(CliError::Serve(
                    "--auth-config: every principal must have a non-empty name".into(),
                ));
            }
            if p.token.is_empty() {
                return Err(CliError::Serve(format!(
                    "--auth-config: principal '{}' has an empty token",
                    p.name
                )));
            }
            if is_server_identity(&p.name) {
                return Err(CliError::Serve(format!(
                    "--auth-config: principal name '{}' is reserved for the server's own actors \
                     (`runtime` and names starting with `system:`, `trigger:` or `sync:`)",
                    p.name
                )));
            }
            if let Some(t) = &p.tenant {
                crate::serve::history::tenants::validate_tenant_id(t).map_err(|e| {
                    CliError::Serve(format!("--auth-config: principal '{}': {e}", p.name))
                })?;
            }
            if !seen_names.insert(p.name.clone()) {
                return Err(CliError::Serve(format!(
                    "--auth-config: duplicate principal name '{}'",
                    p.name
                )));
            }
            if !seen_tokens.insert(p.token.clone()) {
                return Err(CliError::Serve(format!(
                    "--auth-config: principal '{}' reuses a token already assigned to another \
                     principal",
                    p.name
                )));
            }
        }
        Ok(Self {
            tokens: TokenIndex::of(&principals),
            principals,
            approvals: crate::serve::changes::ApprovalPolicy::default(),
        })
    }

    /// Resolve a bearer token to its principal. The token is looked up by a
    /// digest keyed with a secret drawn at startup, so the work done depends
    /// on the token's length alone, never on which principal (if any) it
    /// matches or how much of a real token it shares; the one candidate is
    /// then confirmed with a constant-time comparison.
    pub fn authenticate(&self, token: &str) -> Option<AuthContext> {
        let matched = self
            .tokens
            .candidate(token)
            .and_then(|at| self.principals.get(at))
            .filter(|p| crate::serve::auth::constant_time_eq(token.as_bytes(), p.token.as_bytes()));
        matched.map(|p| AuthContext {
            principal: p.name.clone(),
            role: p.role,
            source_ip: None,
            tenant: p.tenant.clone(),
        })
    }

    /// Every configured token, for redaction registration at startup.
    pub fn tokens(&self) -> impl Iterator<Item = &str> {
        self.principals.iter().map(|p| p.token.as_str())
    }
}

/// Resolve secret-manager references in an auth config. Runs on its own
/// thread and runtime, so it works whether or not the caller is inside one.
fn resolve_secret_refs(doc: &mut serde_json::Value) -> CliResult<()> {
    let mut refs = std::collections::BTreeSet::new();
    crate::secrets::collect_refs(doc, &mut refs);
    if refs.is_empty() {
        return Ok(());
    }
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| CliError::Serve(format!("secret resolution runtime: {e}")))?
                    .block_on(crate::secrets::resolve_value(doc))
            })
            .join()
            .unwrap_or_else(|_| Err(CliError::Serve("secret resolution panicked".into())))
    })
}

/// The permission a `(method, matched-route-template)` pair requires. `None`
/// means the route has no specific mapping and is therefore admin-only (fail
/// closed for any route added without an explicit entry here).
pub fn required_permission(method: &Method, matched_path: &str) -> Option<Permission> {
    use Permission::*;
    match (method, matched_path) {
        (&Method::POST, "/v1/runs") => Some(RunWrite),
        (&Method::GET, "/v1/runs") => Some(RunRead),
        (&Method::GET, "/v1/runs/{id}") => Some(RunRead),
        (&Method::DELETE, "/v1/runs/{id}") => Some(RunWrite),
        (&Method::POST, "/v1/runs/{id}/cancel") => Some(RunWrite),
        (&Method::GET, "/v1/runs/{id}/logs") => Some(RunRead),
        // A run's stored config (#998): masked below an unscoped admin.
        (&Method::GET, "/v1/runs/{id}/config") => Some(RunRead),
        // Fleet overview (#1006): aggregates of what `GET /v1/runs` lists.
        (&Method::GET, "/v1/overview") => Some(RunRead),
        (&Method::GET, "/v1/nav/counts") => Some(RunRead),
        // The cluster's live members (#1190), moved off the anonymous `/readyz`.
        (&Method::GET, "/v1/cluster") => Some(RunRead),
        (&Method::GET, "/v1/schemas") => Some(SchemaRead),
        (&Method::GET, "/v1/schemas/{kind}/{name}") => Some(SchemaRead),
        (&Method::POST, "/v1/doctor") => Some(Doctor),
        (&Method::POST, "/v1/backfill") => Some(RunWrite),
        // Content verification (#701): a repair writes through the sink, so
        // the whole endpoint is `RunWrite` (operator+).
        (&Method::POST, "/v1/verify") => Some(RunWrite),
        // Plan (#283/#707) writes nothing, but loads the submitted config on
        // the server, so operator+.
        (&Method::POST, "/v1/plan") => Some(Plan),
        (&Method::POST, "/v1/runs/{id}/rollback") => Some(Rollback),
        (&Method::POST, "/v1/dlq/inspect") => Some(DlqRead),
        (&Method::POST, "/v1/dlq/replay") => Some(DlqManage),
        (&Method::POST, "/v1/dlq/discard") => Some(DlqManage),
        (&Method::GET, "/v1/audit") => Some(AuditRead),
        (&Method::GET, "/v1/audit/{id}") => Some(AuditRead),
        // The configured triggers and their health (#998): a read, viewer+.
        (&Method::GET, "/v1/triggers") => Some(StatusRead),
        // Schedules (#1044).
        (&Method::GET, "/v1/schedules") => Some(ScheduleRead),
        (&Method::POST, "/v1/schedules/preview") => Some(ScheduleRead),
        (&Method::GET, "/v1/schedules/{name}") => Some(ScheduleRead),
        (&Method::POST, "/v1/schedules") => Some(ScheduleWrite),
        (&Method::PUT, "/v1/schedules/{name}") => Some(ScheduleWrite),
        (&Method::DELETE, "/v1/schedules/{name}") => Some(ScheduleWrite),
        (&Method::POST, "/v1/schedules/{name}/pause") => Some(ScheduleWrite),
        (&Method::POST, "/v1/schedules/{name}/resume") => Some(ScheduleWrite),
        (&Method::POST, "/v1/schedules/{name}/run") => Some(ScheduleWrite),
        // Feeds (#1034). The ingest routes authenticate themselves.
        (&Method::GET, "/v1/feeds")
        | (&Method::GET, "/v1/feeds/{name}")
        | (&Method::GET, "/v1/feeds/{name}/tokens")
        | (&Method::GET, "/v1/feeds/{name}/events")
        | (&Method::GET, "/v1/feeds/{name}/refusals") => Some(FeedRead),
        (&Method::POST, "/v1/feeds")
        | (&Method::PUT, "/v1/feeds/{name}")
        | (&Method::POST, "/v1/feeds/{name}/deliveries")
        | (&Method::PUT | &Method::DELETE, "/v1/feeds/{name}/deliveries/{delivery}")
        | (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/pause")
        | (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/resume")
        | (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/deliver-now")
        | (&Method::POST, "/v1/feeds/{name}/tokens")
        | (&Method::DELETE, "/v1/feeds/{name}/tokens/{id}") => Some(FeedWrite),
        (&Method::DELETE, "/v1/feeds/{name}")
        | (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/replay")
        | (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/skip")
        | (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/recover")
        | (&Method::POST, "/v1/feeds/{name}/adopt-store")
        | (&Method::GET, "/v1/feeds/{name}/events/{seq}") => Some(FeedAdmin),
        (&Method::POST, "/v1/triggers/{name}") => Some(TriggerFire),
        (&Method::PUT, "/v1/triggers/{name}") => Some(TriggerFire),
        (&Method::GET, "/v1/catalog/datasets") => Some(CatalogRead),
        (&Method::GET, "/v1/catalog/datasets/{id}") => Some(CatalogRead),
        (&Method::GET, "/v1/catalog/lineage") => Some(CatalogRead),
        (&Method::POST, "/v1/catalog/datasets/{id}/consumers") => Some(CatalogAnnotate),
        // Cost & usage accounting (#704): a priced read of what the catalog
        // already shows, so viewer+.
        (&Method::GET, "/v1/usage") => Some(UsageRead),
        // Multi-table mirror status (#731): a read of the mirror's state, viewer+
        // when the mirror is named by a registered template; an inline config
        // needs `Doctor` (checked in the handler).
        (&Method::GET | &Method::POST, "/v1/mirror/{name}") => Some(StatusRead),
        // Change requests (#703). Reading is viewer+; proposing needs the run
        // scope; approving/rejecting reach the route as operator+ and the
        // `approvals:` policy decides further.
        (&Method::POST, "/v1/changes") => Some(ChangeRequest),
        (&Method::GET, "/v1/changes") => Some(ChangeRead),
        (&Method::GET, "/v1/changes/counts") => Some(ChangeRead),
        (&Method::GET, "/v1/changes/{id}") => Some(ChangeRead),
        (&Method::POST, "/v1/changes/{id}/approve") => Some(ChangeApprove),
        (&Method::POST, "/v1/changes/{id}/reject") => Some(ChangeApprove),
        // Local sink output retention (#587). Listing is a read scope; deleting
        // files is `LocalOutputManage`, so a `viewer` can see what local data
        // exists but can never remove it.
        (&Method::GET, "/v1/local-outputs") => Some(LocalOutputRead),
        (&Method::DELETE, "/v1/local-outputs/{id}") => Some(LocalOutputManage),
        (&Method::POST, "/v1/local-outputs/cleanup") => Some(LocalOutputManage),
        // Dataset preview (#586) is a *read* of an output's contents, so it rides
        // `LocalOutputRead` (viewer+) rather than earning a scope of its own: a
        // viewer can already read run logs, which carry record data, and the real
        // gate on this endpoint is the server-level `--preview-local-outputs`
        // opt-in — a permission split would suggest per-principal control the
        // fixed role ladder does not offer.
        (&Method::GET, "/v1/local-outputs/{id}/preview") => Some(LocalOutputRead),
        // Pipeline templates (#444). Triggering maps to `RunWrite` — it starts a
        // run, which is the privileged half; `operator` holds both scopes, so a
        // single check suffices and a `viewer` can browse but never trigger.
        (&Method::POST, "/v1/templates") => Some(TemplateAdmin),
        (&Method::GET, "/v1/templates") => Some(TemplateRead),
        (&Method::GET, "/v1/templates/matrix") => Some(TemplateRead),
        (&Method::GET, "/v1/templates/{id}") => Some(TemplateRead),
        (&Method::GET, "/v1/templates/{id}/rows") => Some(TemplateRead),
        (&Method::DELETE, "/v1/templates/{id}") => Some(TemplateAdmin),
        (&Method::POST, "/v1/templates/{id}/runs") => Some(RunWrite),
        (&Method::GET, "/v1/templates/{id}/runs") => Some(TemplateRead),
        (&Method::POST, "/v1/templates/{id}/tags") => Some(TemplateAdmin),
        (&Method::POST, "/v1/templates/{id}/launch") => Some(TemplateAdmin),
        (&Method::POST, "/v1/templates/{id}/rollback") => Some(TemplateAdmin),
        (&Method::POST, "/v1/templates/{id}/deprecate") => Some(TemplateAdmin),
        (&Method::POST, "/v1/templates/{id}/versions/{version}/deprecate") => Some(TemplateAdmin),
        (&Method::POST, "/v1/templates/{id}/versions/{version}/test") => Some(TemplateAdmin),
        (&Method::GET, "/v1/templates/{id}/versions/{version}/tests") => Some(TemplateRead),
        (&Method::POST, "/v1/templates/sync") => Some(TemplateAdmin),
        (&Method::POST, "/v1/templates/{id}/publish") => Some(TemplateAdmin),
        (&Method::POST, "/v1/reload") => Some(Reload),
        (&Method::GET, "/v1/whoami") => Some(Identity),
        // Pipeline health (#732) is a pure read — viewer+ for a registered
        // template; an inline config needs `Doctor` (checked in the handler).
        (&Method::GET | &Method::POST, "/v1/status") => Some(StatusRead),
        // Durable state (#735): even reading is admin-only, next to the verbs
        // that move or reset a bookmark.
        (&Method::GET | &Method::PUT | &Method::DELETE, "/v1/state/{pipeline}/{row}") => {
            Some(StateAdmin)
        }
        // Tenants (#709). Reading is viewer+; connections and connect flows
        // are operator+; the tenant lifecycle is admin-only; a tenant run or a
        // fan-out starts runs, so `RunWrite`.
        (&Method::GET, "/v1/tenants") => Some(TenantRead),
        (&Method::POST, "/v1/tenants") => Some(TenantAdmin),
        (&Method::GET, "/v1/tenants/{tenant}") => Some(TenantRead),
        (&Method::PATCH, "/v1/tenants/{tenant}") => Some(TenantAdmin),
        (&Method::DELETE, "/v1/tenants/{tenant}") => Some(TenantAdmin),
        (&Method::GET, "/v1/tenants/{tenant}/connections") => Some(TenantRead),
        (&Method::POST, "/v1/tenants/{tenant}/connections") => Some(ConnectionManage),
        (&Method::GET, "/v1/tenants/{tenant}/connections/{name}") => Some(TenantRead),
        (&Method::PUT, "/v1/tenants/{tenant}/connections/{name}") => Some(ConnectionManage),
        (&Method::DELETE, "/v1/tenants/{tenant}/connections/{name}") => Some(ConnectionManage),
        (&Method::POST, "/v1/tenants/{tenant}/connect/{provider}") => Some(ConnectionManage),
        (&Method::POST, "/v1/tenants/{tenant}/runs") => Some(RunWrite),
        (&Method::POST, "/v1/tenants/{tenant}/templates/{id}/runs") => Some(RunWrite),
        (&Method::POST, "/v1/templates/{id}/fanout") => Some(RunWrite),
        (&Method::GET, "/v1/connect/providers") => Some(TenantRead),
        // The data-flow policy (#1043). Reading is viewer+; a dry run loads
        // the submitted config like `/v1/plan`, so operator+; proposing a
        // change (which another admin must approve) is admin-only.
        (&Method::GET, "/v1/policy") => Some(PolicyRead),
        (&Method::GET, "/v1/policy/versions") => Some(PolicyRead),
        (&Method::GET, "/v1/policy/refusals") => Some(PolicyRead),
        (&Method::POST, "/v1/policy/check") => Some(Plan),
        (&Method::POST, "/v1/policy") => Some(PolicyAdmin),
        (&Method::POST, "/v1/policy/preview") => Some(PolicyAdmin),
        (&Method::POST, "/v1/policy/rollback") => Some(PolicyAdmin),
        (&Method::GET, "/v1/tenants/{tenant}/policy") => Some(PolicyRead),
        (&Method::POST, "/v1/tenants/{tenant}/policy") => Some(PolicyAdmin),
        (&Method::POST, "/v1/tenants/{tenant}/policy/preview") => Some(PolicyAdmin),
        (&Method::POST, "/v1/tenants/{tenant}/policy/rollback") => Some(PolicyAdmin),
        // MCP endpoint (#420): baseline access needs only a read scope (Viewer+);
        // the mutating `run_pipeline` tool is separately gated on RunWrite inside
        // the handler.
        (&Method::POST, "/mcp") => Some(SchemaRead),
        _ => None,
    }
}

/// What a tenant-scoped principal (#709) may do with a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TenantScopeDecision {
    Allow,
    /// A global or administrative route.
    Deny,
    /// Another tenant's route — answered as if it did not exist.
    NotFound,
}

/// The tenant a `/v1/tenants/{tenant}/…` request path names.
pub fn path_tenant(path: &str) -> Option<&str> {
    path.strip_prefix("/v1/tenants/")?
        .split('/')
        .next()
        .filter(|s| !s.is_empty())
}

/// Whether a principal confined to `scoped` may make this request. Runs,
/// change requests and usage are filtered or ownership-checked by their
/// handlers; every global administrative route is denied.
pub fn tenant_scope_decision(
    method: &Method,
    matched_path: &str,
    path: &str,
    scoped: &str,
) -> TenantScopeDecision {
    use TenantScopeDecision::*;
    if matched_path.starts_with("/v1/tenants/{tenant}") {
        if path_tenant(path) != Some(scoped) {
            return NotFound;
        }
        return match (method, matched_path) {
            (&Method::PATCH | &Method::DELETE, "/v1/tenants/{tenant}") => Deny,
            _ => Allow,
        };
    }
    match (method, matched_path) {
        (_, "/v1/whoami")
        | (_, "/v1/runs")
        | (_, "/v1/runs/{id}")
        | (_, "/v1/runs/{id}/cancel")
        | (_, "/v1/runs/{id}/logs")
        | (&Method::GET, "/v1/runs/{id}/config")
        | (&Method::GET, "/v1/overview")
        | (&Method::GET, "/v1/nav/counts")
        | (&Method::GET, "/v1/schemas")
        | (&Method::GET, "/v1/schemas/{kind}/{name}")
        | (&Method::GET, "/v1/templates")
        | (&Method::GET, "/v1/templates/{id}")
        | (&Method::GET, "/v1/templates/{id}/rows")
        | (&Method::GET, "/v1/templates/{id}/runs")
        | (&Method::GET, "/v1/templates/{id}/versions/{version}/tests")
        | (_, "/v1/changes")
        | (_, "/v1/changes/counts")
        | (_, "/v1/changes/{id}")
        | (_, "/v1/changes/{id}/approve")
        | (_, "/v1/changes/{id}/reject")
        | (&Method::GET, "/v1/usage")
        | (&Method::GET, "/v1/tenants")
        | (&Method::GET, "/v1/connect/providers")
        // Schedules (#1044): the handlers confine a tenant principal to its
        // tenant's schedules (and the fan-outs that include it, read-only).
        // Feeds (#1034): the service confines a tenant principal to its tenant's.
        | (_, "/v1/feeds")
        | (_, "/v1/feeds/{name}")
        | (_, "/v1/feeds/{name}/deliveries")
        | (_, "/v1/feeds/{name}/deliveries/{delivery}")
        | (_, "/v1/feeds/{name}/deliveries/{delivery}/pause")
        | (_, "/v1/feeds/{name}/deliveries/{delivery}/resume")
        | (_, "/v1/feeds/{name}/deliveries/{delivery}/deliver-now")
        | (_, "/v1/feeds/{name}/deliveries/{delivery}/replay")
        | (_, "/v1/feeds/{name}/deliveries/{delivery}/skip")
        | (_, "/v1/feeds/{name}/deliveries/{delivery}/recover")
        | (_, "/v1/feeds/{name}/adopt-store")
        | (_, "/v1/feeds/{name}/tokens")
        | (_, "/v1/feeds/{name}/tokens/{id}")
        | (_, "/v1/feeds/{name}/events")
        | (_, "/v1/feeds/{name}/events/{seq}")
        | (_, "/v1/feeds/{name}/refusals")
        | (_, "/v1/schedules")
        | (_, "/v1/schedules/preview")
        | (_, "/v1/schedules/{name}")
        | (_, "/v1/schedules/{name}/pause")
        | (_, "/v1/schedules/{name}/resume")
        | (_, "/v1/schedules/{name}/run")
        // The server rules that apply to the tenant and its own refusals;
        // the handlers narrow both (#1043).
        | (&Method::GET, "/v1/policy")
        | (&Method::GET, "/v1/policy/refusals") => Allow,
        _ => Deny,
    }
}

/// A short, stable audit action label for a `(method, matched-route)` pair.
pub fn audit_action(method: &Method, matched_path: &str) -> &'static str {
    match (method, matched_path) {
        (&Method::POST, "/v1/runs") => "run.submit",
        (&Method::GET, "/v1/runs") => "run.list",
        (&Method::GET, "/v1/runs/{id}") => "run.get",
        (&Method::DELETE, "/v1/runs/{id}") => "run.delete",
        (&Method::POST, "/v1/runs/{id}/cancel") => "run.cancel",
        (&Method::GET, "/v1/runs/{id}/logs") => "run.logs",
        (&Method::GET, "/v1/runs/{id}/config") => "run.config",
        (&Method::GET, "/v1/overview") => "overview.get",
        (&Method::GET, "/v1/nav/counts") => "nav.counts",
        (&Method::GET, "/v1/cluster") => "cluster.get",
        (&Method::GET, "/v1/schemas") => "schema.list",
        (&Method::GET, "/v1/schemas/{kind}/{name}") => "schema.get",
        (&Method::POST, "/v1/doctor") => "doctor",
        (&Method::POST, "/v1/backfill") => "backfill.submit",
        (&Method::POST, "/v1/verify") => "verify",
        (&Method::POST, "/v1/plan") => "plan",
        (&Method::POST, "/v1/runs/{id}/rollback") => "run.rollback",
        (&Method::POST, "/v1/dlq/inspect") => "dlq.inspect",
        (&Method::POST, "/v1/dlq/replay") => "dlq.replay",
        (&Method::POST, "/v1/dlq/discard") => "dlq.discard",
        (&Method::GET, "/v1/audit") => "audit.list",
        (&Method::GET, "/v1/audit/{id}") => "audit.get",
        (&Method::GET, "/v1/triggers") => "trigger.list",
        (&Method::GET, "/v1/schedules") => "schedule.list",
        (&Method::POST, "/v1/schedules/preview") => "schedule.preview",
        (&Method::GET, "/v1/schedules/{name}") => "schedule.get",
        (&Method::POST, "/v1/schedules") => "schedule.create",
        (&Method::PUT, "/v1/schedules/{name}") => "schedule.update",
        (&Method::DELETE, "/v1/schedules/{name}") => "schedule.delete",
        (&Method::POST, "/v1/schedules/{name}/pause") => "schedule.pause",
        (&Method::POST, "/v1/schedules/{name}/resume") => "schedule.resume",
        (&Method::POST, "/v1/schedules/{name}/run") => "schedule.run",
        (&Method::GET, "/v1/feeds") => "feed.list",
        (&Method::GET, "/v1/feeds/{name}") => "feed.get",
        (&Method::POST, "/v1/feeds") => "feed.create",
        (&Method::PUT, "/v1/feeds/{name}") => "feed.update",
        (&Method::DELETE, "/v1/feeds/{name}") => "feed.delete",
        (&Method::POST, "/v1/feeds/{name}/deliveries")
        | (&Method::PUT, "/v1/feeds/{name}/deliveries/{delivery}") => "feed.delivery_set",
        (&Method::DELETE, "/v1/feeds/{name}/deliveries/{delivery}") => "feed.delivery_delete",
        (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/pause") => "feed.pause",
        (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/resume") => "feed.resume",
        (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/deliver-now") => "feed.deliver_now",
        (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/replay") => "feed.replay",
        (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/skip") => "feed.skip",
        (&Method::POST, "/v1/feeds/{name}/deliveries/{delivery}/recover") => "feed.recover",
        (&Method::POST, "/v1/feeds/{name}/adopt-store") => "feed.adopt_store",
        (&Method::GET, "/v1/feeds/{name}/tokens") => "feed.token_list",
        (&Method::POST, "/v1/feeds/{name}/tokens") => "feed.token_create",
        (&Method::DELETE, "/v1/feeds/{name}/tokens/{id}") => "feed.token_revoke",
        (&Method::GET, "/v1/feeds/{name}/events") => "feed.events_list",
        (&Method::GET, "/v1/feeds/{name}/events/{seq}") => "feed.events_read",
        (&Method::GET, "/v1/feeds/{name}/refusals") => "feed.refusals",
        (&Method::POST | &Method::PUT, "/v1/triggers/{name}") => "trigger.fire",
        (&Method::GET, "/v1/catalog/datasets") => "catalog.list",
        (&Method::GET, "/v1/catalog/datasets/{id}") => "catalog.get",
        (&Method::GET, "/v1/catalog/lineage") => "catalog.lineage",
        (&Method::POST, "/v1/catalog/datasets/{id}/consumers") => "catalog.annotate",
        (&Method::GET, "/v1/usage") => "usage.list",
        (&Method::GET | &Method::POST, "/v1/mirror/{name}") => "mirror.status",
        (&Method::GET | &Method::POST, "/v1/status") => "status",
        (&Method::GET, "/v1/state/{pipeline}/{row}") => "state.get",
        (&Method::PUT, "/v1/state/{pipeline}/{row}") => "state.set",
        (&Method::DELETE, "/v1/state/{pipeline}/{row}") => "state.reset",
        (&Method::POST, "/v1/changes") => "change.request",
        (&Method::GET, "/v1/changes") => "change.list",
        (&Method::GET, "/v1/changes/counts") => "change.counts",
        (&Method::GET, "/v1/changes/{id}") => "change.get",
        (&Method::POST, "/v1/changes/{id}/approve") => "change.approve",
        (&Method::POST, "/v1/changes/{id}/reject") => "change.reject",
        (&Method::GET, "/v1/local-outputs") => "local_output.list",
        (&Method::DELETE, "/v1/local-outputs/{id}") => "local_output.delete",
        (&Method::POST, "/v1/local-outputs/cleanup") => "local_output.cleanup",
        (&Method::GET, "/v1/local-outputs/{id}/preview") => "local_output.preview",
        (&Method::POST, "/v1/templates") => "template.register",
        (&Method::GET, "/v1/templates") => "template.list",
        (&Method::GET, "/v1/templates/{id}") => "template.get",
        (&Method::GET, "/v1/templates/{id}/rows") => "template.rows",
        (&Method::DELETE, "/v1/templates/{id}") => "template.delete",
        (&Method::POST, "/v1/templates/{id}/runs") => "template.run",
        (&Method::GET, "/v1/templates/{id}/runs") => "template.runs",
        (&Method::POST, "/v1/templates/{id}/tags") => "template.promote",
        (&Method::POST, "/v1/templates/{id}/launch") => "template.launch",
        (&Method::POST, "/v1/templates/{id}/rollback") => "template.rollback",
        (&Method::POST, "/v1/templates/{id}/deprecate") => "template.deprecate",
        (&Method::POST, "/v1/templates/{id}/versions/{version}/deprecate") => {
            "template.version_deprecate"
        }
        (&Method::POST, "/v1/templates/{id}/versions/{version}/test") => "template.test",
        (&Method::GET, "/v1/templates/{id}/versions/{version}/tests") => "template.tests",
        (&Method::POST, "/v1/templates/sync") => "template.sync",
        (&Method::POST, "/v1/templates/{id}/publish") => "template.publish",
        (&Method::POST, "/v1/reload") => "config.reload",
        (&Method::GET, "/v1/whoami") => "whoami",
        (&Method::GET, "/v1/tenants") => "tenant.list",
        (&Method::POST, "/v1/tenants") => "tenant.create",
        (&Method::GET, "/v1/tenants/{tenant}") => "tenant.get",
        (&Method::PATCH, "/v1/tenants/{tenant}") => "tenant.update",
        (&Method::DELETE, "/v1/tenants/{tenant}") => "tenant.delete",
        (&Method::GET, "/v1/tenants/{tenant}/connections") => "connection.list",
        (&Method::POST, "/v1/tenants/{tenant}/connections") => "connection.upsert",
        (&Method::GET, "/v1/tenants/{tenant}/connections/{name}") => "connection.get",
        (&Method::PUT, "/v1/tenants/{tenant}/connections/{name}") => "connection.upsert",
        (&Method::DELETE, "/v1/tenants/{tenant}/connections/{name}") => "connection.delete",
        (&Method::POST, "/v1/tenants/{tenant}/connect/{provider}") => "connect.start",
        (&Method::POST, "/v1/tenants/{tenant}/runs") => "run.submit",
        (&Method::POST, "/v1/tenants/{tenant}/templates/{id}/runs") => "template.run",
        (&Method::POST, "/v1/templates/{id}/fanout") => "template.fanout",
        (&Method::GET, "/v1/connect/providers") => "connect.providers",
        (&Method::GET, "/v1/policy") => "policy.get",
        (&Method::GET, "/v1/policy/versions") => "policy.versions",
        (&Method::GET, "/v1/policy/refusals") => "policy.refusals",
        (&Method::POST, "/v1/policy/check") => "policy.check",
        (&Method::POST, "/v1/policy") => "policy.request",
        (&Method::POST, "/v1/policy/preview") => "policy.preview",
        (&Method::POST, "/v1/policy/rollback") => "policy.rollback",
        (&Method::GET, "/v1/tenants/{tenant}/policy") => "policy.get",
        (&Method::POST, "/v1/tenants/{tenant}/policy") => "policy.request",
        (&Method::POST, "/v1/tenants/{tenant}/policy/preview") => "policy.preview",
        (&Method::POST, "/v1/tenants/{tenant}/policy/rollback") => "policy.rollback",
        (&Method::POST, "/mcp") => "mcp",
        _ => "unknown",
    }
}

#[cfg(test)]
mod tests;
