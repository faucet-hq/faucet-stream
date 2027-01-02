//! `ServeConfig` — the validated, runtime-ready server configuration built from
//! `ServeArgs`. The no-auth gate lives here so an unauthenticated server can
//! never start silently.

use crate::cli::ServeArgs;
use crate::error::{CliError, CliResult};
use crate::serve::cluster::ClusterConfig;
use crate::serve::preview::PreviewConfig;
use crate::serve::rbac::{AuthContext, RbacConfig, Role};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// Where the server-wide data-flow policy lives (`--policy-store`, #1043).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum PolicyStore {
    /// The newest approved version in the run-history store is in force; a
    /// `--policy` file only seeds an empty store.
    #[default]
    Server,
    /// The `--policy` file is in force, re-read on every start; the console
    /// shows it read-only.
    File,
}

/// How `/v1/*` requests are authenticated.
#[derive(Clone)]
pub enum AuthMode {
    /// Require `Authorization: Bearer <token>` — a single implicit `admin`
    /// principal.
    Token(String),
    /// Multi-principal RBAC from `--auth-config`: bearer token → principal → role.
    Rbac(Arc<RbacConfig>),
    /// Authentication explicitly disabled via `--no-auth`.
    None,
}

// Hand-written so `{:?}` of an `AuthMode` (or the `ServeConfig` that embeds one)
// never prints the bearer token in clear. The token is also registered for
// redaction in `ServeConfig::from_args`, but masking here closes the Debug path
// directly.
impl std::fmt::Debug for AuthMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuthMode::Token(_) => f.debug_tuple("Token").field(&"***").finish(),
            AuthMode::Rbac(cfg) => f.debug_tuple("Rbac").field(cfg).finish(),
            AuthMode::None => f.write_str("None"),
        }
    }
}

impl AuthMode {
    /// Resolve a request's `Authorization: Bearer` token to its [`AuthContext`],
    /// or `None` if the credential is missing / invalid. `--no-auth` yields an
    /// implicit `anonymous` admin so downstream authz + audit are uniform.
    pub fn resolve(&self, bearer: Option<&str>) -> Option<AuthContext> {
        match self {
            AuthMode::None => Some(AuthContext {
                principal: "anonymous".to_string(),
                role: Role::Admin,
                source_ip: None,
                tenant: None,
            }),
            AuthMode::Token(expected) => bearer
                .filter(|t| crate::serve::auth::constant_time_eq(t.as_bytes(), expected.as_bytes()))
                .map(|_| AuthContext {
                    principal: "token".to_string(),
                    role: Role::Admin,
                    source_ip: None,
                    tenant: None,
                }),
            AuthMode::Rbac(cfg) => bearer.and_then(|t| cfg.authenticate(t)),
        }
    }
}

/// Run-history storage backend selection (parsed from `--history`).
#[derive(Debug, Clone)]
pub enum HistoryBackendSpec {
    /// In-process `DashMap`; lost on restart (`--history memory`, an explicit
    /// opt-in since #1049).
    Memory,
    /// Postgres connection URL (stored verbatim, e.g. `postgres://host/db`).
    Postgres(String),
    /// SQLite connection URL, stored verbatim including the `sqlite:` scheme
    /// (e.g. `sqlite:runs.db`, `sqlite::memory:`) so the backend can hand it
    /// straight to `sqlx` without re-deriving the form. The default:
    /// `<data dir>/history.db` ([`default_data_dir`]).
    Sqlite(String),
}

/// Whether a `sqlite:` URL names an in-memory database (`:memory:`,
/// `mode=memory`, in any spelling sqlx accepts; case-insensitive, with
/// percent-encoding decoded). A pooled in-memory SQLite database is lost
/// whenever its last connection is recycled, and is private to one
/// connection unless it is a named shared-cache one.
pub fn sqlite_url_is_in_memory(url: &str) -> bool {
    let bytes = url.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (hex(bytes[i + 1]), hex(bytes[i + 2]))
        {
            decoded.push((h * 16 + l) as u8);
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    let decoded = String::from_utf8_lossy(&decoded).to_ascii_lowercase();
    decoded.contains(":memory:") || decoded.contains("mode=memory")
}

impl HistoryBackendSpec {
    /// Whether the history is lost when the process stops: `--history memory`
    /// or an in-memory SQLite URL (#1190, SERVE-HIST-L10).
    pub fn is_volatile(&self) -> bool {
        match self {
            HistoryBackendSpec::Memory => true,
            HistoryBackendSpec::Postgres(_) => false,
            HistoryBackendSpec::Sqlite(url) => sqlite_url_is_in_memory(url),
        }
    }

    /// `memory`, `sqlite` or `postgres`.
    pub fn kind(&self) -> &'static str {
        match self {
            HistoryBackendSpec::Memory => "memory",
            HistoryBackendSpec::Postgres(_) => "postgres",
            HistoryBackendSpec::Sqlite(_) => "sqlite",
        }
    }
}

/// Where `faucet serve` keeps its default run history (#1049):
/// `$FAUCET_DATA_DIR`, else `~/.faucet` (`./.faucet` with no home directory).
pub fn default_data_dir() -> PathBuf {
    match std::env::var_os("FAUCET_DATA_DIR") {
        Some(dir) if !dir.is_empty() => PathBuf::from(dir),
        _ => std::env::home_dir().unwrap_or_default().join(".faucet"),
    }
}

/// The SQLite history file in `dir`.
///
/// The path is percent-encoded for the SQLite URL grammar (sqlx decodes it and
/// splits options at `?`), so a data directory such as `a%20b?c` opens exactly
/// `<dir>/history.db`, the file whose lock [`claim_default_history`] holds
/// (#1168, R442).
pub fn default_history_url(dir: &std::path::Path) -> String {
    let path = dir.join("history.db");
    let mut out = String::from("sqlite:");
    for ch in path.to_string_lossy().chars() {
        match ch {
            '%' => out.push_str("%25"),
            '?' => out.push_str("%3F"),
            '#' => out.push_str("%23"),
            ' ' => out.push_str("%20"),
            c => out.push(c),
        }
    }
    out
}

/// What `--history memory` gives up on every restart.
pub const MEMORY_HISTORY_LOSES: &str = "runs and their logs, the audit log, idempotency keys, the \
     catalog, usage records, templates, change requests, tenants and their connections, \
     schedules and policy versions";

/// Claim the default data directory before the history opens (#1049):
/// create it (0700), then hold `history.db.lock` for the life of the server
/// so a second server on the same file refuses to start instead of sharing
/// it. A directory that cannot be written refuses to start; the server never
/// falls back to memory on its own. `Ok(None)` when `--history` named a
/// backend explicitly.
pub fn claim_default_history(history: &HistoryBackendSpec) -> CliResult<Option<std::fs::File>> {
    let HistoryBackendSpec::Sqlite(url) = history else {
        return Ok(None);
    };
    let dir = default_data_dir();
    if default_history_url(&dir) != *url {
        return Ok(None);
    }
    // The URL must open exactly the file whose lock is taken below.
    {
        use sqlx::sqlite::SqliteConnectOptions;
        use std::str::FromStr;
        let opened = SqliteConnectOptions::from_str(url)
            .map(|o| o.get_filename().to_path_buf())
            .map_err(|e| CliError::Serve(format!("invalid default history url: {e}")))?;
        let expected = dir.join("history.db");
        if opened != expected {
            return Err(CliError::Serve(format!(
                "the default run history url opens {} but the lock is taken on {}; refusing to \
                 start (rename the data directory or pass --history sqlite:<path>)",
                opened.display(),
                expected.display()
            )));
        }
    }
    let unwritable = |e: std::io::Error| {
        CliError::Serve(format!(
            "cannot keep the run history in {}: {e}. Point $FAUCET_DATA_DIR at a writable \
             directory, pass --history sqlite:<path> or postgres://…, or run with --history \
             memory to keep nothing across restarts",
            dir.display()
        ))
    };
    if !dir.exists() {
        std::fs::create_dir_all(&dir).map_err(unwritable)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))
                .map_err(unwritable)?;
        }
    }
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("history.db.lock"))
        .map_err(unwritable)?;
    match lock.try_lock() {
        Ok(()) => Ok(Some(lock)),
        Err(std::fs::TryLockError::WouldBlock) => Err(CliError::Serve(format!(
            "another faucet server is using the run history in {}; stop it, or give this one \
             its own $FAUCET_DATA_DIR or --history",
            dir.display()
        ))),
        Err(std::fs::TryLockError::Error(e)) => Err(unwritable(e)),
    }
}

/// The default for `--max-run-concurrency`.
pub const DEFAULT_MAX_RUN_CONCURRENCY: usize = 1024;

/// Read a `--run-log-level`: `error|warn|info|debug|trace|off`.
pub fn parse_run_log_level(level: &str) -> Result<tracing::level_filters::LevelFilter, String> {
    level
        .trim()
        .to_ascii_lowercase()
        .parse::<tracing::level_filters::LevelFilter>()
        .map_err(|_| format!("'{level}' is not one of error, warn, info, debug, trace, off"))
}

/// Validated server configuration.
#[derive(Debug, Clone)]
pub struct ServeConfig {
    pub listen: SocketAddr,
    pub auth: AuthMode,
    pub max_concurrent_runs: usize,
    pub max_queued_runs: usize,
    /// The most concurrent connections or fetches one run may ask for
    /// (`--max-run-concurrency`).
    pub max_run_concurrency: usize,
    /// The level per-run logs are captured at (`--run-log-level`); `None`
    /// follows the server's own `log_level`.
    pub run_log_level: Option<String>,
    /// Refuse to start on a trigger loop only the catalog suggests
    /// (`--refuse-trigger-loops`).
    pub refuse_trigger_loops: bool,
    /// HTTP listener bounds (`--header-read-timeout-secs`,
    /// `--request-body-idle-timeout-secs`, `--request-body-total-timeout-secs`,
    /// `--write-timeout-secs`, `--max-connections`,
    /// `--max-connections-per-peer`, `--shutdown-connection-grace-secs`).
    pub http: crate::serve::listen_loop::HttpLimits,
    /// Completion-callback delivery concurrency (`--callback-concurrency`,
    /// `--callback-host-concurrency`).
    pub callback_limits: crate::serve::callback::CallbackLimits,
    pub default_config_path: Option<PathBuf>,
    pub history: HistoryBackendSpec,
    pub cors_origins: Vec<String>,
    pub body_limit_bytes: usize,
    pub shutdown_grace: Duration,
    /// How long shutdown waits for inline rollback / verify / replay
    /// operations after the drain window (#1168, R407).
    pub shutdown_inline_grace: Duration,
    pub retain_terminal_runs: Duration,
    pub idempotency_retention: Duration,
    /// How long persisted run logs are kept (#529), independent of run-record
    /// retention. `0` disables durable log persistence (ephemeral SSE only).
    pub log_retention: Duration,
    /// Per-run cap on persisted log lines (#529). Past it, a truncation marker is
    /// recorded and further lines are dropped.
    pub log_max_lines_per_run: usize,
    /// Log-shipping buffer bounds + console link (#806).
    pub log_buffer: LogBufferSettings,
    /// Default retention window, in days, for the local files a run's sinks
    /// wrote (#587). `0` disables the automatic sweep; on-demand cleanup from the
    /// Datasets page / `faucet cleanup` still works. Overridable per pipeline via
    /// `local_outputs.retention_days`.
    pub local_output_retention_days: u32,
    /// Never delete a local sink output touched within this window — the guard
    /// against unlinking a file a live run is still writing (#587). `0` disables.
    pub local_output_in_flight_grace: Duration,
    /// Dataset-preview policy for local sink outputs (#586): the opt-in gate
    /// plus the soft/hard row caps every request is resolved against.
    pub preview: PreviewConfig,
    /// Run-ownership lease TTL for multi-instance orphan fencing (#146 H7).
    pub lease_ttl: Duration,
    /// Counter and histogram series idle this long leave `/metrics`; `None`
    /// keeps them (`--metrics-idle-timeout-secs 0`).
    pub metrics_idle_timeout: Option<Duration>,
    pub probe_timeout: Duration,
    pub env_file: Option<PathBuf>,
    pub no_env_file: bool,
    /// Tracing filter directive for serve's own subscriber. Set from the
    /// clap-resolved `--log-level` / `FAUCET_LOG`; defaults to `"info"`.
    pub log_level: String,
    /// Rendering for serve's own stderr log stream (#634). Set from
    /// `--log-format` / `FAUCET_LOG_FORMAT`; defaults to text.
    pub log_format: crate::cli::LogFormat,
    /// Whether to serve the embedded web console. Built only when the `serve-ui`
    /// feature is on; this gates serving at runtime (`--no-ui`).
    #[cfg_attr(not(feature = "serve-ui"), allow(dead_code))]
    pub ui_enabled: bool,
    /// Clustered-execution settings (`--cluster*`). Disabled by default.
    pub cluster: ClusterConfig,
    /// Path to a `--triggers` file. `None` = no event-driven triggers. The file
    /// is loaded + validated at startup (gated on the `triggers` feature).
    pub triggers_path: Option<PathBuf>,
    /// Schedules (#1044): the `--schedules` file and the tenant guardrail.
    pub schedules: ScheduleSettings,
    /// Feeds (#1034): the `--feeds` file, the named stores and the tenant
    /// guardrail.
    pub feeds: FeedSettings,
    /// Path to a `--templates-sync` file. `None` = no remote template origins.
    /// Loaded + validated at startup (gated on the `templates-sync` feature).
    pub templates_sync_path: Option<PathBuf>,
    /// Path to a `--policy` file (#702). Loaded + validated at startup; every
    /// submission is checked against it (gated on the `policy` feature).
    pub policy_path: Option<PathBuf>,
    /// Where the policy lives (`--policy-store`, #1043).
    pub policy_store: PolicyStore,
    /// OTLP export settings from `--otel-config`. `None` = no OTLP export.
    pub otel: Option<faucet_core::OtelConfig>,
    /// Allowlist of hosts a per-run completion callback may target (#481).
    /// Empty = any host except link-local / cloud-metadata addresses.
    pub callback_allow_hosts: Vec<String>,
    /// `--allowed-host` / `--allowed-origin`.
    pub request_guard: crate::serve::guard::GuardSettings,
    /// Change kinds that need an approved change request (#703).
    pub require_approval: Vec<crate::serve::changes::ChangeKind>,
    /// Fallback expiry of a pending change request.
    pub approval_expiry: Duration,
    /// The vault key and its rotation predecessors: seals tenant connections
    /// (#709) and a clustered run's `secret: true` param values (#956).
    pub vault: Option<VaultKeys>,
    /// Path to a `--connect-providers` file (#709).
    pub connect_providers_path: Option<PathBuf>,
    /// Whether a caller-supplied config may use connectors that run a program
    /// on the server (`--allow-subprocess-connectors`).
    pub allow_subprocess_connectors: bool,
    /// What a caller-supplied config may reach (#881): the `--allow-*` flags.
    pub references: crate::serve::references::ServeReferencePolicy,
    /// Grafana base URL the console's Overview links to (`--grafana-url`).
    pub grafana_url: Option<String>,
}

/// The shortest gap between any schedule's ticks: no schedule ticks more
/// often than every 5 minutes.
pub const MIN_SCHEDULE_INTERVAL: Duration = Duration::from_secs(300);
/// The default shortest gap between a tenant-owned schedule's ticks.
pub const DEFAULT_TENANT_SCHEDULE_MIN_INTERVAL: Duration = MIN_SCHEDULE_INTERVAL;

/// Schedule settings (#1044): `--schedules` and
/// `--tenant-schedule-min-interval-secs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleSettings {
    /// The `--schedules` file. `None` = only schedules made through the API.
    pub path: Option<PathBuf>,
    /// The shortest gap allowed between a tenant-owned schedule's ticks.
    pub tenant_min_interval: Duration,
}

impl Default for ScheduleSettings {
    fn default() -> Self {
        Self {
            path: None,
            tenant_min_interval: DEFAULT_TENANT_SCHEDULE_MIN_INTERVAL,
        }
    }
}

impl From<&crate::cli::ServeScheduleArgs> for ScheduleSettings {
    fn from(a: &crate::cli::ServeScheduleArgs) -> Self {
        Self {
            path: a.schedules.clone(),
            tenant_min_interval: Duration::from_secs(a.tenant_schedule_min_interval_secs),
        }
    }
}

/// The default shortest gap between two runs of a tenant feed's delivery.
pub const DEFAULT_TENANT_DELIVERY_MIN_INTERVAL: Duration = Duration::from_secs(10);

/// Feed settings (#1034): `--feeds`, `--feed-store` and
/// `--tenant-delivery-min-interval-secs`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedSettings {
    /// The `--feeds` file. `None` = only feeds made through the API.
    pub path: Option<PathBuf>,
    /// The named stores beyond `default`: name → `sqlite:<path>` or
    /// `postgres://…`.
    pub stores: std::collections::BTreeMap<String, String>,
    /// The shortest gap between two runs of a tenant feed's delivery.
    pub tenant_delivery_min_interval: Duration,
    /// `--feeds-listen`: the ingest routes' own listener.
    pub listen: Option<SocketAddr>,
    /// The host names the feeds listener answers for; empty = any.
    pub allowed_hosts: Vec<String>,
    /// The largest ingest request body the server reads.
    pub max_request_bytes: u64,
    /// How long an ingest request may take to send its body.
    pub request_timeout: Duration,
    /// Ingest requests handled at once.
    pub max_concurrent_requests: usize,
}

impl Default for FeedSettings {
    fn default() -> Self {
        Self {
            path: None,
            stores: Default::default(),
            tenant_delivery_min_interval: DEFAULT_TENANT_DELIVERY_MIN_INTERVAL,
            listen: None,
            allowed_hosts: Vec::new(),
            max_request_bytes: 64 * 1024 * 1024,
            request_timeout: Duration::from_secs(30),
            max_concurrent_requests: 256,
        }
    }
}

impl FeedSettings {
    /// The settings `--feeds`, `--feed-store` and the guardrail flag give.
    pub fn from_args(a: &crate::cli::ServeFeedArgs) -> CliResult<Self> {
        let mut stores = std::collections::BTreeMap::new();
        for entry in &a.feed_store {
            // The entry holds a store URL with its credentials: it is
            // registered for redaction first and never echoed into an error
            // (#1190 G-CLI-CMD-L4).
            crate::secrets::registry::register_server(entry);
            let Some((name, url)) = entry.split_once('=') else {
                return Err(CliError::Serve(
                    "--feed-store: use NAME=sqlite:<path> or NAME=postgres://…".into(),
                ));
            };
            let (name, url) = (name.trim(), url.trim());
            if name.is_empty() || url.is_empty() {
                return Err(CliError::Serve(
                    "--feed-store: the name and the URL must not be empty".into(),
                ));
            }
            if name == crate::serve::history::feeds::DEFAULT_STORE {
                return Err(CliError::Serve(
                    "--feed-store: `default` follows the run history and cannot be redefined; \
                     pick another name"
                        .into(),
                ));
            }
            if stores.insert(name.to_string(), url.to_string()).is_some() {
                return Err(CliError::Serve(format!(
                    "--feed-store: store '{name}' is defined twice"
                )));
            }
            crate::secrets::registry::register_server(url);
        }
        let listen = a
            .feeds_listen
            .as_deref()
            .map(|l| {
                l.parse::<SocketAddr>()
                    .map_err(|e| CliError::Serve(format!("invalid --feeds-listen '{l}': {e}")))
            })
            .transpose()?;
        if listen.is_none() && !a.feeds_allowed_host.is_empty() {
            return Err(CliError::Serve(
                "--feeds-allowed-host only applies with --feeds-listen; the main listener \
                 uses --allowed-host"
                    .into(),
            ));
        }
        let guard = crate::serve::guard::GuardSettings::from_args(&a.feeds_allowed_host, &[])
            .map_err(|e| CliError::Serve(e.replace("--allowed-host", "--feeds-allowed-host")))?;
        if a.feeds_max_request_bytes == 0
            || a.feeds_request_timeout_secs == 0
            || a.feeds_max_concurrent_requests == 0
        {
            return Err(CliError::Serve(
                "--feeds-max-request-bytes, --feeds-request-timeout-secs and \
                 --feeds-max-concurrent-requests must be greater than 0"
                    .into(),
            ));
        }
        Ok(Self {
            path: a.feeds.clone(),
            stores,
            tenant_delivery_min_interval: Duration::from_secs(a.tenant_delivery_min_interval_secs),
            listen,
            allowed_hosts: guard.allowed_hosts,
            max_request_bytes: a.feeds_max_request_bytes,
            request_timeout: Duration::from_secs(a.feeds_request_timeout_secs),
            max_concurrent_requests: a.feeds_max_concurrent_requests,
        })
    }
}

/// Log-shipping buffer bounds and the console's log link (#806).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogBufferSettings {
    pub max_age: Duration,
    pub max_bytes: u64,
    pub link_template: Option<String>,
    pub notify_after: Duration,
}

impl Default for LogBufferSettings {
    fn default() -> Self {
        Self::from(&crate::cli::LogBufferArgs::default())
    }
}

impl From<&crate::cli::LogBufferArgs> for LogBufferSettings {
    fn from(a: &crate::cli::LogBufferArgs) -> Self {
        Self {
            max_age: Duration::from_secs(a.log_buffer_max_age_secs),
            max_bytes: a.log_buffer_max_bytes,
            link_template: a.log_link_template.clone().filter(|t| !t.trim().is_empty()),
            notify_after: Duration::from_secs(a.log_export_notify_after_secs),
        }
    }
}

/// The vault key (`--vault-key`) and previous keys (`--vault-previous-key`).
/// `Debug` never prints key material.
#[derive(Clone)]
pub struct VaultKeys {
    pub key: String,
    pub previous: Vec<String>,
}

impl std::fmt::Debug for VaultKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VaultKeys")
            .field("key", &"***")
            .field("previous", &format!("[{} keys]", self.previous.len()))
            .finish()
    }
}

fn default_max_concurrent() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(1, 16)
}

/// The approval rules a schedule change must meet under `require_approval`
/// (#1051): `None` when schedule changes are not gated. Under `run`, a
/// schedule change needs the run rule as well as its own.
fn schedule_change_rules(
    require_approval: &[crate::serve::changes::ChangeKind],
) -> Option<Vec<crate::serve::changes::ChangeKind>> {
    use crate::serve::changes::ChangeKind;
    if require_approval.contains(&ChangeKind::Run) {
        Some(vec![ChangeKind::Schedule, ChangeKind::Run])
    } else if require_approval.contains(&ChangeKind::Schedule) {
        Some(vec![ChangeKind::Schedule])
    } else {
        None
    }
}

/// The approval rules a feed change must meet under `require_approval`
/// (#1034): `None` when feed changes are not gated. Under `run`, a feed
/// change that adds or edits a delivery needs the run rule as well.
fn feed_change_rules(
    require_approval: &[crate::serve::changes::ChangeKind],
) -> Option<Vec<crate::serve::changes::ChangeKind>> {
    use crate::serve::changes::ChangeKind;
    if require_approval.contains(&ChangeKind::Run) {
        Some(vec![ChangeKind::Feed, ChangeKind::Run])
    } else if require_approval.contains(&ChangeKind::Feed) {
        Some(vec![ChangeKind::Feed])
    } else {
        None
    }
}

impl ServeConfig {
    /// Build + validate a `ServeConfig` from parsed CLI args. Enforces the
    /// no-auth gate: a server with neither a token nor `--no-auth` refuses to start.
    pub fn from_args(args: ServeArgs) -> CliResult<Self> {
        // RBAC (`--auth-config`) takes precedence and is mutually exclusive with
        // `--auth-token` / `--no-auth` (enforced by clap `conflicts_with`).
        // The three-token shorthand (#608): `--read-token` / `--write-token` /
        // `--admin-token` synthesize the same `RbacConfig` an `--auth-config`
        // file would, so the common "dashboards read, ops write, I admin"
        // split needs no file. Mutually exclusive with every other auth flag
        // (clap enforces it); any subset of the three may be set.
        let token_trio = RbacConfig::from_token_trio(
            args.read_token.as_deref(),
            args.write_token.as_deref(),
            args.admin_token.as_deref(),
        )?;

        // `--require-approval` (#703): a comma-separated / repeated list of
        // change kinds; an unknown kind is a startup error.
        let mut require_approval: Vec<crate::serve::changes::ChangeKind> = Vec::new();
        for raw in &args.require_approval {
            for part in raw.split(',').filter(|p| !p.trim().is_empty()) {
                let kind: crate::serve::changes::ChangeKind = part
                    .parse()
                    .map_err(|e| CliError::Serve(format!("--require-approval: {e}")))?;
                if !require_approval.contains(&kind) {
                    require_approval.push(kind);
                }
            }
        }
        if args.templates_sync.is_some()
            && let Some(kind) = require_approval.iter().find(|k| {
                matches!(
                    k,
                    crate::serve::changes::ChangeKind::TemplateRegister
                        | crate::serve::changes::ChangeKind::TemplateLaunch
                        | crate::serve::changes::ChangeKind::TemplateDeprecate
                )
            })
        {
            return Err(CliError::Serve(format!(
                "--templates-sync registers, launches and retires templates on its own \
                 schedule, which would bypass --require-approval {kind}; drop one of the two"
            )));
        }
        if args.approval_expiry_secs == 0 {
            return Err(CliError::Serve(
                "--approval-expiry-secs must be greater than 0".into(),
            ));
        }
        if args.approval_expiry_secs > crate::serve::changes::MAX_APPROVAL_EXPIRY_SECS {
            return Err(CliError::Serve(format!(
                "--approval-expiry-secs must be at most {} (ten years)",
                crate::serve::changes::MAX_APPROVAL_EXPIRY_SECS
            )));
        }

        let auth = if let Some(rbac) = token_trio {
            for token in rbac.tokens() {
                crate::secrets::registry::register_pinned(token);
            }
            AuthMode::Rbac(Arc::new(rbac))
        } else if let Some(path) = args.auth_config {
            let rbac = RbacConfig::from_file(&path)?;
            // Register every principal token so the RedactingWriter scrubs it
            // from any tracing/log/error output for the process lifetime.
            for token in rbac.tokens() {
                crate::secrets::registry::register_pinned(token);
            }
            AuthMode::Rbac(Arc::new(rbac))
        } else {
            match (args.auth_token, args.no_auth) {
                (Some(t), _) if t.is_empty() => {
                    return Err(CliError::Serve(
                        "--auth-token / FAUCET_SERVE_AUTH_TOKEN must not be empty \
                         (use --no-auth to explicitly disable authentication)"
                            .into(),
                    ));
                }
                (Some(t), _) => {
                    // Register so the RedactingWriter scrubs the token from any
                    // tracing/log/error output for the lifetime of the process.
                    crate::secrets::registry::register_pinned(&t);
                    AuthMode::Token(t)
                }
                (None, true) => AuthMode::None,
                (None, false) => {
                    return Err(CliError::Serve(
                        "refusing to start without authentication: pass --auth-token \
                         (or FAUCET_SERVE_AUTH_TOKEN), the --read-token / --write-token / \
                         --admin-token trio, --auth-config <file> for RBAC, \
                         or --no-auth to explicitly disable it"
                            .into(),
                    ));
                }
            }
        };

        // Refuse a configuration where no one could approve a schedule change
        // (#1051).
        if let Some(kinds) = schedule_change_rules(&require_approval)
            && let AuthMode::Rbac(rbac) = &auth
        {
            rbac.check_approvers(&kinds).map_err(CliError::Serve)?;
        }
        if cfg!(feature = "feeds")
            && let Some(kinds) = feed_change_rules(&require_approval)
            && let AuthMode::Rbac(rbac) = &auth
        {
            rbac.check_approvers_for("feed", &kinds)
                .map_err(CliError::Serve)?;
        }

        let callback_allow_hosts = args
            .callback_allow_host
            .iter()
            .map(|h| crate::serve::callback::canonical_allow_host(h))
            .collect::<Result<Vec<_>, _>>()
            .map_err(CliError::Serve)?;
        // An empty key is a mistake, never "no vault": running without a vault
        // stores sealed values in clear, so an unset key and an empty one must
        // not look alike (#1190, SERVE-CORE-L2).
        if args
            .vault_key
            .iter()
            .chain(args.vault_previous_key.iter())
            .any(|k| k.trim().is_empty())
        {
            return Err(CliError::Serve(
                "--vault-key / FAUCET_VAULT_KEY (or --vault-previous-key) is set but empty; \
                 unset it to run without a vault, or supply a key of at least 32 bytes"
                    .into(),
            ));
        }
        let request_guard = crate::serve::guard::GuardSettings::from_args(
            &args.origins.allowed_host,
            &args.origins.allowed_origin,
        )
        .map_err(CliError::Serve)?;
        let listen: SocketAddr = args
            .listen
            .parse()
            .map_err(|e| CliError::Serve(format!("invalid --listen '{}': {e}", args.listen)))?;
        if args.allow_unauthenticated_network && !matches!(auth, AuthMode::None) {
            return Err(CliError::Serve(
                "--allow-unauthenticated-network only applies with --no-auth; this server \
                 authenticates, so drop it"
                    .into(),
            ));
        }
        if matches!(auth, AuthMode::None) && !is_loopback(listen.ip()) {
            if !args.allow_unauthenticated_network {
                return Err(CliError::Serve(format!(
                    "refusing to serve without authentication on {listen}: anyone who can reach \
                     it can submit and run pipelines. Bind loopback (--listen 127.0.0.1:PORT), \
                     set --auth-token / --auth-config, or pass \
                     --allow-unauthenticated-network to accept the exposure"
                )));
            }
            tracing::warn!(
                %listen,
                "AUTHENTICATION IS DISABLED on a network address: anyone who can reach this port \
                 can submit and run pipelines with this server's credentials"
            );
        }

        if args.schedules.tenant_schedule_min_interval_secs
            < crate::serve::config::MIN_SCHEDULE_INTERVAL.as_secs()
        {
            return Err(CliError::Serve(format!(
                "--tenant-schedule-min-interval-secs must be at least {} (no schedule ticks more \
                 often than every 5 minutes; the flag can only raise that floor for tenants)",
                MIN_SCHEDULE_INTERVAL.as_secs()
            )));
        }
        // A cluster's replicas must share one history; the default is a file
        // private to each replica's data directory.
        let explicit_history = args.history.is_some();
        let history = match args.history {
            None => HistoryBackendSpec::Sqlite(default_history_url(&default_data_dir())),
            Some(u) if u == "memory" => HistoryBackendSpec::Memory,
            Some(u) if u.starts_with("postgres://") || u.starts_with("postgresql://") => {
                HistoryBackendSpec::Postgres(u)
            }
            Some(u) if u.starts_with("sqlite:") => HistoryBackendSpec::Sqlite(u),
            Some(u) => {
                return Err(CliError::Serve(format!(
                    "unrecognised --history '{u}': use a postgres:// URL, sqlite:<path> or memory"
                )));
            }
        };

        if args.lease_ttl_secs == 0 {
            return Err(CliError::Serve(
                "--lease-ttl-secs must be > 0 (it gates multi-instance orphan recovery; \
                 0 would immediately expire every run's lease and let a maintenance tick \
                 fail in-flight runs)"
                    .into(),
            ));
        }
        if args.lease_ttl_secs < 3 {
            return Err(CliError::Serve(
                "--lease-ttl-secs must be >= 3 (the lease is renewed every ttl/3, and a \
                 shorter TTL leaves no room for one missed beat)"
                    .into(),
            ));
        }

        if args.shutdown_inline_grace_secs == 0 {
            return Err(CliError::Serve(
                "--shutdown-inline-grace-secs must be > 0 (0 would let shutdown exit while a \
                 rollback is between undoing the destination and rewinding the bookmark)"
                    .into(),
            ));
        }

        // A zero drain window makes graceful shutdown `timeout(Duration::ZERO,
        // wait_drained())` time out instantly and cancel in-flight runs —
        // defeating the drain. Reject it (mirroring the lease-ttl gate).
        // `--idempotency-retention-secs == 0` is NOT rejected: it is an explicit
        // "dedup disabled" sentinel (every prior claim is immediately expired).
        if args.shutdown_grace_secs == 0 {
            return Err(CliError::Serve(
                "--shutdown-grace-secs must be > 0 (0 makes graceful shutdown cancel \
                 in-flight runs immediately instead of draining them; use a small \
                 value like 1)"
                    .into(),
            ));
        }

        let pools = crate::serve::pools::replica_pools(&args.pools.pool)
            .map_err(|m| CliError::Serve(format!("--pool: {m}")))?;
        if args.pools.pool_wait_timeout_secs == Some(0) {
            return Err(CliError::Serve(
                "--pool-wait-timeout-secs must be > 0 (omit it to keep runs pending until a \
                 replica of their pool returns)"
                    .into(),
            ));
        }
        if args.pools.pool_wait_timeout_secs.is_some() && !args.cluster {
            return Err(CliError::Serve(
                "--pool-wait-timeout-secs requires --cluster (a single server refuses a pool it \
                 does not serve at submit time, so no run waits for one)"
                    .into(),
            ));
        }
        let cluster = if args.cluster {
            if !explicit_history {
                return Err(CliError::Serve(
                    "--cluster requires an explicit --history shared by every replica \
                     (postgres://…; sqlite:<path> only when every replica runs on one host): the \
                     default history is a file private to each replica's data directory"
                        .into(),
                ));
            }
            if matches!(history, HistoryBackendSpec::Memory) {
                return Err(CliError::Serve(
                    "--cluster requires a persistent --history backend \
                     (postgres://… or sqlite:…); the in-memory store is single-process"
                        .into(),
                ));
            }
            if args.cluster_poll_secs == 0 {
                return Err(CliError::Serve(
                    "--cluster-poll-secs must be > 0 (0 would spin the claim loop \
                     with no back-off, saturating the history DB)"
                        .into(),
                ));
            }
            if args.cluster_max_attempts == 0 {
                return Err(CliError::Serve(
                    "--cluster-max-attempts must be > 0 (0 would never re-run \
                     orphaned runs, defeating failover)"
                        .into(),
                ));
            }
            ClusterConfig {
                enabled: true,
                poll: Duration::from_secs(args.cluster_poll_secs),
                max_attempts: args.cluster_max_attempts,
                pools,
                pool_wait_timeout: args.pools.pool_wait_timeout_secs.map(Duration::from_secs),
            }
        } else {
            ClusterConfig {
                pools,
                ..ClusterConfig::disabled()
            }
        };

        // `0` on either preview cap means "no limit" — the same convention as
        // `batch_size: 0` and `retention_days: 0` — so neither is rejected here.
        // A lifted ceiling is a deliberate local-testing choice, and worth a line
        // in the log: it is the difference between "a client may read 5000 rows"
        // and "a client may read the file".
        if args.preview_local_outputs && args.preview_max_rows == 0 {
            tracing::warn!(
                "--preview-max-rows 0: local-output previews have no row ceiling, so a \
                 request may read an entire output file into one response (still bounded \
                 by the preview byte budget and deadline)"
            );
        }

        if args.log_buffer.log_buffer_max_age_secs == 0 || args.log_buffer.log_buffer_max_bytes == 0
        {
            return Err(CliError::Serve(
                "--log-buffer-max-age-secs and --log-buffer-max-bytes must be > 0".into(),
            ));
        }

        let max_concurrent_runs = args
            .max_concurrent_runs
            .unwrap_or_else(default_max_concurrent)
            .max(1);
        let max_queued_runs = args
            .max_queued_runs
            .unwrap_or_else(|| max_concurrent_runs.saturating_mul(8))
            .max(1);
        let otel = args
            .otel_config
            .as_deref()
            .map(load_otel_config)
            .transpose()?;
        let log_retention = resolve_log_retention(args.log_retention_secs, otel.as_ref());
        let feeds = FeedSettings::from_args(&args.feeds)?;
        #[cfg(feature = "feeds")]
        crate::serve::feeds::stores::check_config(&feeds, &history, cluster.enabled)
            .map_err(CliError::Serve)?;
        #[cfg(not(feature = "feeds"))]
        if feeds.path.is_some() || !feeds.stores.is_empty() || feeds.listen.is_some() {
            return Err(CliError::Serve(
                "--feeds, --feed-store and --feeds-listen require a build with the `feeds` \
                 feature"
                    .into(),
            ));
        }

        let max_run_concurrency = args
            .limits
            .max_run_concurrency
            .unwrap_or(DEFAULT_MAX_RUN_CONCURRENCY);
        if max_run_concurrency == 0 {
            return Err(CliError::Serve("--max-run-concurrency must be >= 1".into()));
        }
        if let Some(level) = args.limits.run_log_level.as_deref() {
            parse_run_log_level(level)
                .map_err(|m| CliError::Serve(format!("--run-log-level: {m}")))?;
        }
        let mut http = crate::serve::listen_loop::HttpLimits::default();
        for (flag, value, slot) in [
            (
                "--header-read-timeout-secs",
                args.limits.header_read_timeout_secs,
                &mut http.header_read,
            ),
            (
                "--request-body-idle-timeout-secs",
                args.limits.request_body_idle_timeout_secs,
                &mut http.body_idle,
            ),
            (
                "--request-body-total-timeout-secs",
                args.limits.request_body_total_timeout_secs,
                &mut http.body_total,
            ),
            (
                "--write-timeout-secs",
                args.limits.write_timeout_secs,
                &mut http.write_idle,
            ),
            (
                "--shutdown-connection-grace-secs",
                args.limits.shutdown_connection_grace_secs,
                &mut http.shutdown_connection_grace,
            ),
        ] {
            match value {
                Some(0) if flag != "--shutdown-connection-grace-secs" => {
                    return Err(CliError::Serve(format!("{flag} must be > 0")));
                }
                Some(secs) => *slot = Duration::from_secs(secs),
                None => {}
            }
        }
        if let Some(n) = args.limits.max_connections {
            if n == 0 {
                return Err(CliError::Serve("--max-connections must be >= 1".into()));
            }
            http.max_connections = n;
            // The per-peer cap follows the total unless it is set.
            http.max_per_peer = (n / 2).max(1);
        }
        if let Some(n) = args.limits.max_connections_per_peer {
            http.max_per_peer = n;
        }
        let mut callback_limits = crate::serve::callback::CallbackLimits::default();
        for (flag, value, slot) in [
            (
                "--callback-concurrency",
                args.limits.callback_concurrency,
                &mut callback_limits.overall,
            ),
            (
                "--callback-host-concurrency",
                args.limits.callback_host_concurrency,
                &mut callback_limits.per_host,
            ),
        ] {
            match value {
                Some(0) => return Err(CliError::Serve(format!("{flag} must be >= 1"))),
                Some(n) => *slot = n,
                None => {}
            }
        }
        Ok(Self {
            listen,
            auth,
            max_concurrent_runs,
            max_queued_runs,
            max_run_concurrency,
            http,
            callback_limits,
            run_log_level: args.limits.run_log_level.clone(),
            refuse_trigger_loops: args.limits.refuse_trigger_loops,
            default_config_path: args.default_config,
            history,
            cors_origins: args.cors_origin,
            body_limit_bytes: args.body_limit_bytes,
            shutdown_grace: Duration::from_secs(args.shutdown_grace_secs),
            shutdown_inline_grace: Duration::from_secs(args.shutdown_inline_grace_secs),
            retain_terminal_runs: Duration::from_secs(args.retain_terminal_runs_secs),
            idempotency_retention: Duration::from_secs(args.idempotency_retention_secs),
            log_retention,
            log_max_lines_per_run: args.log_max_lines_per_run,
            log_buffer: LogBufferSettings::from(&args.log_buffer),
            local_output_retention_days: args.local_output_retention_days,
            local_output_in_flight_grace: Duration::from_secs(
                args.local_output_in_flight_grace_secs,
            ),
            preview: PreviewConfig::new(
                args.preview_local_outputs,
                args.preview_default_rows,
                args.preview_max_rows,
            ),
            lease_ttl: Duration::from_secs(args.lease_ttl_secs),
            metrics_idle_timeout: (args.metrics_idle_timeout_secs > 0)
                .then(|| Duration::from_secs(args.metrics_idle_timeout_secs)),
            probe_timeout: Duration::from_secs(args.probe_timeout_secs),
            env_file: args.env_file,
            no_env_file: args.no_env_file,
            log_level: "info".to_string(),
            log_format: crate::cli::LogFormat::Text,
            ui_enabled: !args.no_ui,
            cluster,
            triggers_path: args.triggers,
            schedules: ScheduleSettings::from(&args.schedules),
            feeds,
            templates_sync_path: args.templates_sync,
            policy_path: args.policy,
            policy_store: args.policy_store,
            otel,
            callback_allow_hosts,
            request_guard,
            require_approval,
            approval_expiry: Duration::from_secs(args.approval_expiry_secs),
            vault: args.vault_key.map(|key| {
                crate::secrets::registry::register_pinned(&key);
                for k in &args.vault_previous_key {
                    crate::secrets::registry::register_pinned(k);
                }
                VaultKeys {
                    key,
                    previous: args.vault_previous_key.clone(),
                }
            }),
            connect_providers_path: args.connect_providers,
            allow_subprocess_connectors: args.allow_subprocess_connectors,
            references: crate::serve::references::ServeReferencePolicy::from_args(&args.references)
                .map_err(CliError::Config)?
                .reserve_ports([listen.port()]),
            grafana_url: grafana_url(args.grafana_url.as_deref())?,
        })
    }
}

/// Validate `--grafana-url`: an absolute `http(s)` URL without credentials,
/// kept without a trailing slash. Blank = unset.
pub fn grafana_url(raw: Option<&str>) -> CliResult<Option<String>> {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let url = url::Url::parse(raw)
        .map_err(|e| CliError::Config(format!("--grafana-url `{raw}`: {e}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(CliError::Config(format!(
            "--grafana-url `{raw}` must be an http:// or https:// URL"
        )));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(CliError::Config(
            "--grafana-url must not carry credentials: the console shows it to every viewer".into(),
        ));
    }
    if url.query().is_some() || url.fragment().is_some() {
        return Err(CliError::Config(format!(
            "--grafana-url `{raw}` must be a base URL, without a query or fragment"
        )));
    }
    Ok(Some(url.as_str().trim_end_matches('/').to_string()))
}

/// Read a `--otel-config` file: a pipeline config's `observability.otel`
/// block on its own, `${env:…}` / `${file:…}` directives resolved (collector
/// headers often carry a token), validated as `faucet run` validates it.
pub fn load_otel_config(path: &std::path::Path) -> CliResult<faucet_core::OtelConfig> {
    let bad = |e: String| CliError::Config(format!("--otel-config {}: {e}", path.display()));
    let text = std::fs::read_to_string(path).map_err(|e| bad(e.to_string()))?;
    let mut doc: serde_json::Value =
        crate::yaml::from_str(&text).map_err(|e| bad(e.to_string()))?;
    crate::serve::load::protect_input(path, &doc);
    crate::interpolate::interpolate_value(&mut doc)?;
    crate::interpolate::unescape_value(&mut doc);
    let spec: crate::config::OtelSpec =
        serde_json::from_value(doc).map_err(|e| bad(e.to_string()))?;
    let cfg = spec.to_core().map_err(bad)?;
    for v in cfg.headers.values() {
        crate::secrets::registry::register_pinned(v);
    }
    Ok(cfg)
}

/// `--log-retention-secs`, with `auto` resolved: lines are kept a day after
/// delivery when they are shipped, and a week when the server is their only
/// copy.
fn resolve_log_retention(secs: u64, otel: Option<&faucet_core::OtelConfig>) -> Duration {
    if secs != crate::cli::LOG_RETENTION_AUTO {
        return Duration::from_secs(secs);
    }
    let shipping = otel.is_some_and(|o| o.exports(faucet_core::OtelSignal::Logs));
    Duration::from_secs(if shipping { 86_400 } else { 604_800 })
}

/// Loopback, counting an IPv4-mapped IPv6 loopback (`::ffff:127.0.0.1`).
pub(crate) fn is_loopback(ip: std::net::IpAddr) -> bool {
    match ip {
        std::net::IpAddr::V6(v6) => {
            v6.is_loopback() || v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        }
        v4 => v4.is_loopback(),
    }
}

#[cfg(test)]
#[allow(unsafe_code)] // tests set process environment variables
mod tests {
    /// #1190 SERVE-HIST-L10: every in-memory SQLite spelling is volatile.
    #[test]
    fn in_memory_sqlite_urls_are_volatile() {
        for url in [
            "sqlite::memory:",
            "sqlite://:memory:",
            "sqlite:file::memory:?cache=shared",
            "SQLITE::MEMORY:",
            "sqlite:file:memdb1?mode=memory&cache=shared",
            "sqlite:x.db?mode%3Dmemory",
            "sqlite:%3Amemory%3A",
        ] {
            assert!(sqlite_url_is_in_memory(url), "{url}");
            assert!(
                HistoryBackendSpec::Sqlite(url.into()).is_volatile(),
                "{url}"
            );
        }
        for url in [
            "sqlite:runs.db",
            "sqlite:/var/lib/faucet/history.db",
            "sqlite://memory.db",
        ] {
            assert!(!sqlite_url_is_in_memory(url), "{url}");
        }
        assert!(HistoryBackendSpec::Memory.is_volatile());
        assert!(!HistoryBackendSpec::Postgres("postgres://h/d".into()).is_volatile());
    }

    use super::*;

    #[test]
    fn the_default_history_url_round_trips_awkward_directory_names() {
        use sqlx::sqlite::SqliteConnectOptions;
        use std::str::FromStr;
        for name in ["plain", "a%20b?c", "x#y z", "100%", "q?mark"] {
            let dir = std::path::PathBuf::from("/data").join(name);
            let url = default_history_url(&dir);
            let opened = SqliteConnectOptions::from_str(&url)
                .unwrap()
                .get_filename()
                .to_path_buf();
            assert_eq!(opened, dir.join("history.db"), "{name}: {url}");
        }
    }

    #[test]
    #[serial_test::serial(env)]
    fn otel_config_file_loads_resolves_env_and_validates() {
        let dir = tempfile::tempdir().unwrap();
        let ok = dir.path().join("otel.yaml");
        // SAFETY: test-local variable name, read back immediately.
        unsafe { std::env::set_var("FAUCET_TEST_SERVE_OTEL_TOKEN", "tok-123") };
        std::fs::write(
            &ok,
            "endpoint: http://collector:4318\nprotocol: http\nexport: [traces]\n\
             headers: { authorization: \"Bearer ${env:FAUCET_TEST_SERVE_OTEL_TOKEN}\" }\n",
        )
        .unwrap();
        let cfg = load_otel_config(&ok).unwrap();
        assert_eq!(cfg.endpoint, "http://collector:4318");
        assert_eq!(cfg.headers["authorization"], "Bearer tok-123");
        assert!(cfg.exports(faucet_core::OtelSignal::Traces));

        let unknown = dir.path().join("bad.yaml");
        std::fs::write(&unknown, "endpoint: http://c:4317\nprometheus: {}\n").unwrap();
        let err = load_otel_config(&unknown).unwrap_err().to_string();
        assert!(err.contains("--otel-config"), "{err}");

        let missing = load_otel_config(&dir.path().join("nope.yaml")).unwrap_err();
        assert!(missing.to_string().contains("nope.yaml"), "{missing}");

        let mut args = base_args();
        args.no_auth = true;
        args.otel_config = Some(ok);
        let sc = ServeConfig::from_args(args).unwrap();
        assert_eq!(sc.otel.unwrap().endpoint, "http://collector:4318");
    }
    use std::net::SocketAddr;

    #[test]
    fn vault_keys_parse_and_never_print() {
        let mut a = base_args();
        a.no_auth = true;
        a.vault_key = Some("sekrit-vault-key".into());
        a.vault_previous_key = vec!["old-key".into()];
        a.connect_providers = Some("p.yaml".into());
        let cfg = ServeConfig::from_args(a).unwrap();
        let v = cfg.vault.as_ref().unwrap();
        assert_eq!((v.key.as_str(), v.previous.len()), ("sekrit-vault-key", 1));
        let dbg = format!("{v:?}");
        assert!(!dbg.contains("sekrit") && dbg.contains("1 keys"), "{dbg}");
        assert_eq!(
            cfg.connect_providers_path.as_deref(),
            Some(std::path::Path::new("p.yaml"))
        );
        // #1190 SERVE-CORE-L2: an empty key is refused (the test used to assert
        // the defect: an empty key silently meant no vault); absent = no vault.
        let mut empty = base_args();
        empty.no_auth = true;
        empty.vault_key = Some(String::new());
        assert!(ServeConfig::from_args(empty).is_err());
        let mut prev = base_args();
        prev.no_auth = true;
        prev.vault_key = Some("k".repeat(32));
        prev.vault_previous_key = vec![String::new()];
        assert!(ServeConfig::from_args(prev).is_err());
        let mut absent = base_args();
        absent.no_auth = true;
        assert!(ServeConfig::from_args(absent).unwrap().vault.is_none());
    }

    #[test]
    fn callback_allow_hosts_are_canonicalised_or_refused() {
        let mut a = base_args();
        a.no_auth = true;
        a.callback_allow_host = vec!["Hooks.Example.COM.".into(), "[::1]".into()];
        let cfg = ServeConfig::from_args(a).unwrap();
        assert_eq!(cfg.callback_allow_hosts, vec!["hooks.example.com", "::1"]);
        for bad in ["host:8080", "https://x", "", "a/b"] {
            let mut a = base_args();
            a.no_auth = true;
            a.callback_allow_host = vec![bad.into()];
            assert!(ServeConfig::from_args(a).is_err(), "{bad}");
        }
    }

    #[test]
    fn short_lease_ttls_are_rejected() {
        for ttl in [1u64, 2] {
            let mut a = base_args();
            a.no_auth = true;
            a.lease_ttl_secs = ttl;
            let err = ServeConfig::from_args(a).unwrap_err();
            assert!(err.to_string().contains(">= 3"), "{err}");
        }
        let mut a = base_args();
        a.no_auth = true;
        a.lease_ttl_secs = 3;
        assert!(ServeConfig::from_args(a).is_ok());
    }

    #[test]
    fn template_sync_cannot_bypass_template_approval() {
        let mut a = base_args();
        a.no_auth = true;
        a.templates_sync = Some("sync.yaml".into());
        a.require_approval = vec!["run".into()];
        a.allow_subprocess_connectors = true;
        let cfg = ServeConfig::from_args(a.clone()).unwrap();
        assert!(cfg.allow_subprocess_connectors);
        for kind in ["template_register", "template_launch"] {
            a.require_approval = vec![format!("run,{kind}")];
            let err = ServeConfig::from_args(a.clone()).unwrap_err().to_string();
            assert!(
                err.contains("--templates-sync") && err.contains(kind),
                "{err}"
            );
        }
    }

    fn base_args() -> crate::cli::ServeArgs {
        crate::cli::ServeArgs {
            listen: "127.0.0.1:8080".into(),
            auth_token: None,
            auth_config: None,
            read_token: None,
            write_token: None,
            admin_token: None,
            no_auth: false,
            allow_unauthenticated_network: false,
            max_concurrent_runs: None,
            max_queued_runs: None,
            default_config: None,
            history: Some("memory".into()),
            cors_origin: vec![],
            body_limit_bytes: 1_048_576,
            shutdown_grace_secs: 60,
            shutdown_inline_grace_secs: 30,
            retain_terminal_runs_secs: 604_800,
            idempotency_retention_secs: 86_400,
            log_retention_secs: 604_800,
            log_max_lines_per_run: 100_000,
            log_buffer: Default::default(),
            local_output_retention_days: 7,
            local_output_in_flight_grace_secs: 60,
            preview_local_outputs: false,
            preview_default_rows: crate::serve::preview::DEFAULT_PREVIEW_ROWS,
            preview_max_rows: crate::serve::preview::MAX_PREVIEW_ROWS,
            lease_ttl_secs: 30,
            metrics_idle_timeout_secs: 86_400,
            probe_timeout_secs: 10,
            env_file: None,
            no_env_file: false,
            no_ui: false,
            cluster: false,
            cluster_poll_secs: 2,
            cluster_max_attempts: 3,
            triggers: None,
            schedules: Default::default(),
            feeds: Default::default(),
            templates_sync: None,
            policy: None,
            policy_store: Default::default(),
            otel_config: None,
            callback_allow_host: Vec::new(),
            origins: Default::default(),
            mcp: false,
            mcp_allow_mutations: false,
            require_approval: Vec::new(),
            approval_expiry_secs: 86_400,
            vault_key: None,
            vault_previous_key: Vec::new(),
            connect_providers: None,
            allow_subprocess_connectors: false,
            grafana_url: None,
            references: Default::default(),
            pools: Default::default(),
            limits: Default::default(),
        }
    }

    #[test]
    fn no_auth_gate_rejects_silent_unauthenticated_start() {
        let err = ServeConfig::from_args(base_args()).unwrap_err();
        assert!(err.to_string().contains("--no-auth"), "{err}");
    }

    #[test]
    fn explicit_no_auth_is_allowed() {
        let mut a = base_args();
        a.no_auth = true;
        let cfg = ServeConfig::from_args(a).unwrap();
        assert!(matches!(cfg.auth, AuthMode::None));
    }

    #[test]
    fn token_sets_token_auth() {
        let mut a = base_args();
        a.auth_token = Some("hunter2".into());
        let cfg = ServeConfig::from_args(a).unwrap();
        assert!(matches!(cfg.auth, AuthMode::Token(t) if t == "hunter2"));
    }

    #[test]
    fn resolve_none_is_anonymous_admin() {
        let ctx = AuthMode::None.resolve(None).unwrap();
        assert_eq!(ctx.principal, "anonymous");
        assert_eq!(ctx.role, Role::Admin);
    }

    #[test]
    fn resolve_token_matches_only_exact() {
        let mode = AuthMode::Token("s3cret".into());
        let ctx = mode.resolve(Some("s3cret")).unwrap();
        assert_eq!(ctx.principal, "token");
        assert_eq!(ctx.role, Role::Admin);
        assert!(mode.resolve(Some("wrong")).is_none());
        assert!(mode.resolve(None).is_none());
    }

    #[test]
    fn resolve_rbac_maps_token_to_principal() {
        use crate::serve::rbac::{PrincipalSpec, RbacConfig};
        let cfg = RbacConfig::new(vec![PrincipalSpec {
            name: "bob".into(),
            token: "viewer-tok".into(),
            role: Role::Viewer,
            tenant: None,
        }])
        .unwrap();
        let mode = AuthMode::Rbac(Arc::new(cfg));
        let ctx = mode.resolve(Some("viewer-tok")).unwrap();
        assert_eq!(ctx.principal, "bob");
        assert_eq!(ctx.role, Role::Viewer);
        assert!(mode.resolve(Some("nope")).is_none());
    }

    #[test]
    fn auth_config_file_builds_rbac_and_registers_tokens() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.yaml");
        std::fs::write(
            &path,
            "principals:\n  - name: carol\n    token: rbacsecret12345\n    role: operator\n",
        )
        .unwrap();
        let mut a = base_args();
        a.auth_config = Some(path);
        let cfg = ServeConfig::from_args(a).unwrap();
        assert!(matches!(cfg.auth, AuthMode::Rbac(_)));
        // Every principal token must be registered for log redaction.
        let scrubbed = crate::secrets::registry::redact("t=rbacsecret12345 end").into_owned();
        assert!(!scrubbed.contains("rbacsecret12345"), "{scrubbed}");
    }

    #[test]
    fn feed_changes_need_the_run_rule_while_runs_need_approval() {
        use crate::serve::changes::ChangeKind;
        assert_eq!(feed_change_rules(&[ChangeKind::Schedule]), None);
        assert_eq!(
            feed_change_rules(&[ChangeKind::Feed]),
            Some(vec![ChangeKind::Feed])
        );
        for gated in [
            vec![ChangeKind::Run],
            vec![ChangeKind::Feed, ChangeKind::Run],
        ] {
            assert_eq!(
                feed_change_rules(&gated),
                Some(vec![ChangeKind::Feed, ChangeKind::Run])
            );
        }
    }

    #[test]
    fn schedule_changes_need_approvers_whenever_they_are_gated() {
        use crate::serve::changes::ChangeKind;
        assert_eq!(schedule_change_rules(&[ChangeKind::TemplateLaunch]), None);
        assert_eq!(
            schedule_change_rules(&[ChangeKind::Schedule]),
            Some(vec![ChangeKind::Schedule])
        );
        for gated in [
            vec![ChangeKind::Run],
            vec![ChangeKind::Run, ChangeKind::Schedule],
        ] {
            assert_eq!(
                schedule_change_rules(&gated),
                Some(vec![ChangeKind::Schedule, ChangeKind::Run])
            );
        }
        // `run` alone: a run rule nobody can meet refuses to start.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.yaml");
        std::fs::write(
            &path,
            "principals:\n  - name: ann\n    token: approvetoken12345\n    role: admin\n\
             approvals:\n  rules:\n    - kinds: [run]\n      roles: [admin]\n      min_approvers: 2\n",
        )
        .unwrap();
        let mut a = base_args();
        a.auth_config = Some(path);
        a.require_approval = vec!["run".into()];
        let err = ServeConfig::from_args(a).unwrap_err().to_string();
        assert!(
            err.contains("run change") && err.contains("needs 2"),
            "{err}"
        );
    }

    #[test]
    fn auth_config_debug_masks_tokens() {
        use crate::serve::rbac::{PrincipalSpec, RbacConfig};
        let cfg = RbacConfig::new(vec![PrincipalSpec {
            name: "x".into(),
            token: "supersecretrbac".into(),
            role: Role::Admin,
            tenant: None,
        }])
        .unwrap();
        let s = format!("{:?}", AuthMode::Rbac(Arc::new(cfg)));
        assert!(!s.contains("supersecretrbac"), "rbac token leaked: {s}");
    }

    #[test]
    fn auth_mode_debug_masks_token() {
        // ServeConfig derives Debug and embeds AuthMode; a {:?} must not print
        // the bearer token in clear.
        let s = format!("{:?}", AuthMode::Token("supersecrettoken".into()));
        assert!(
            !s.contains("supersecrettoken"),
            "serve token leaked via Debug: {s}"
        );
        assert!(s.contains("***"), "token not masked: {s}");
    }

    #[test]
    fn token_is_registered_for_redaction() {
        let mut a = base_args();
        a.auth_token = Some("uniqueserveauthsecret987".into());
        let _cfg = ServeConfig::from_args(a).unwrap();
        // The token must be registered so the RedactingWriter scrubs it from logs.
        let scrubbed =
            crate::secrets::registry::redact("hdr=uniqueserveauthsecret987 end").into_owned();
        assert!(
            !scrubbed.contains("uniqueserveauthsecret987"),
            "serve token not registered for redaction: {scrubbed}"
        );
    }

    #[test]
    fn listen_parses_to_socket_addr() {
        let mut a = base_args();
        a.auth_token = Some("t".into());
        a.listen = "0.0.0.0:9999".into();
        let cfg = ServeConfig::from_args(a).unwrap();
        assert_eq!(cfg.listen, "0.0.0.0:9999".parse::<SocketAddr>().unwrap());
    }

    #[test]
    fn no_auth_on_a_network_address_is_refused_unless_allowed() {
        for listen in [
            "0.0.0.0:8080",
            "10.1.2.3:8080",
            "[::]:8080",
            "[2001:db8::1]:8080",
        ] {
            let mut a = base_args();
            a.no_auth = true;
            a.listen = listen.into();
            let err = ServeConfig::from_args(a).unwrap_err().to_string();
            assert!(
                err.contains("refusing to serve without authentication")
                    && err.contains("--allow-unauthenticated-network"),
                "{listen}: {err}"
            );

            let mut a = base_args();
            a.no_auth = true;
            a.allow_unauthenticated_network = true;
            a.listen = listen.into();
            assert!(ServeConfig::from_args(a).is_ok(), "{listen}");
        }
    }

    #[test]
    fn log_retention_defaults_by_whether_logs_are_shipped() {
        use crate::cli::{LOG_RETENTION_AUTO, parse_log_retention};
        assert_eq!(parse_log_retention("auto"), Ok(LOG_RETENTION_AUTO));
        assert_eq!(parse_log_retention(" 60 "), Ok(60));
        assert!(parse_log_retention("soon").is_err());
        assert_eq!(resolve_log_retention(60, None), Duration::from_secs(60));
        assert_eq!(
            resolve_log_retention(LOG_RETENTION_AUTO, None),
            Duration::from_secs(604_800)
        );
        let otel = faucet_core::OtelConfig {
            export: vec![faucet_core::OtelSignal::Logs],
            ..Default::default()
        };
        assert_eq!(
            resolve_log_retention(LOG_RETENTION_AUTO, Some(&otel)),
            Duration::from_secs(86_400)
        );
    }

    #[test]
    fn the_opt_in_without_no_auth_is_refused() {
        let mut a = base_args();
        a.auth_token = Some("t".into());
        a.allow_unauthenticated_network = true;
        let err = ServeConfig::from_args(a).unwrap_err().to_string();
        assert!(err.contains("only applies with --no-auth"), "{err}");
    }

    #[test]
    fn no_auth_on_loopback_or_an_authenticated_network_server_needs_no_opt_in() {
        for listen in [
            "127.0.0.1:8080",
            "127.9.9.9:8080",
            "[::1]:8080",
            "[::ffff:127.0.0.1]:8080",
        ] {
            let mut a = base_args();
            a.no_auth = true;
            a.listen = listen.into();
            assert!(ServeConfig::from_args(a).is_ok(), "{listen}");
        }
        let mut a = base_args();
        a.auth_token = Some("t".into());
        a.listen = "0.0.0.0:8080".into();
        assert!(ServeConfig::from_args(a).is_ok());
    }

    #[test]
    fn history_defaults_to_a_file_in_the_data_dir_and_memory_is_explicit() {
        let mut a = base_args();
        a.no_auth = true;
        a.history = None;
        let expected = default_history_url(&default_data_dir());
        assert!(expected.ends_with("history.db"));
        let history = ServeConfig::from_args(a.clone()).unwrap().history;
        assert!(matches!(&history, HistoryBackendSpec::Sqlite(u) if *u == expected));
        assert_eq!(history.kind(), "sqlite");
        a.history = Some("memory".into());
        let memory = ServeConfig::from_args(a).unwrap().history;
        assert!(matches!(memory, HistoryBackendSpec::Memory));
        assert_eq!(memory.kind(), "memory");
        assert_eq!(
            HistoryBackendSpec::Postgres("postgres://h/db".into()).kind(),
            "postgres"
        );
        // Only the default file is claimed.
        assert!(claim_default_history(&memory).unwrap().is_none());
        let elsewhere = HistoryBackendSpec::Sqlite("sqlite:elsewhere.db".into());
        assert!(claim_default_history(&elsewhere).unwrap().is_none());
    }

    #[test]
    fn history_url_selects_backend() {
        let mut a = base_args();
        a.no_auth = true;
        a.history = Some("postgres://localhost/db".into());
        assert!(matches!(
            ServeConfig::from_args(a.clone()).unwrap().history,
            HistoryBackendSpec::Postgres(_)
        ));
        // The `postgresql://` alias maps to the same backend.
        a.history = Some("postgresql://localhost/db".into());
        assert!(matches!(
            ServeConfig::from_args(a.clone()).unwrap().history,
            HistoryBackendSpec::Postgres(_)
        ));
        // SQLite is stored verbatim, scheme included (for direct sqlx use).
        a.history = Some("sqlite:runs.db".into());
        match ServeConfig::from_args(a).unwrap().history {
            HistoryBackendSpec::Sqlite(url) => assert_eq!(url, "sqlite:runs.db"),
            other => panic!("expected Sqlite, got {other:?}"),
        }
    }

    #[test]
    fn empty_token_is_rejected() {
        let mut a = base_args();
        a.auth_token = Some(String::new());
        let err = ServeConfig::from_args(a).unwrap_err();
        assert!(err.to_string().contains("must not be empty"), "{err}");
    }

    #[test]
    fn invalid_listen_returns_error() {
        let mut a = base_args();
        a.no_auth = true;
        a.listen = "not-a-socket".into();
        let err = ServeConfig::from_args(a).unwrap_err();
        assert!(err.to_string().contains("invalid --listen"), "{err}");
    }

    #[test]
    fn unrecognised_history_scheme_returns_error() {
        let mut a = base_args();
        a.no_auth = true;
        a.history = Some("mysql://localhost/db".into());
        let err = ServeConfig::from_args(a).unwrap_err();
        assert!(err.to_string().contains("unrecognised --history"), "{err}");
    }

    #[test]
    fn zero_lease_ttl_is_rejected() {
        let mut a = base_args();
        a.no_auth = true;
        a.lease_ttl_secs = 0;
        let err = ServeConfig::from_args(a).unwrap_err();
        assert!(err.to_string().contains("--lease-ttl-secs"), "{err}");
    }

    #[test]
    fn lease_ttl_maps_to_duration() {
        let mut a = base_args();
        a.no_auth = true;
        a.lease_ttl_secs = 45;
        let cfg = ServeConfig::from_args(a).unwrap();
        assert_eq!(cfg.lease_ttl, Duration::from_secs(45));
    }

    #[test]
    fn zero_inline_shutdown_grace_is_rejected() {
        let mut a = base_args();
        a.no_auth = true;
        a.shutdown_inline_grace_secs = 0;
        let err = ServeConfig::from_args(a).unwrap_err();
        assert!(
            err.to_string().contains("--shutdown-inline-grace-secs"),
            "{err}"
        );
    }

    #[test]
    fn zero_shutdown_grace_is_rejected() {
        // A zero drain window makes graceful shutdown `timeout(Duration::ZERO,
        // wait_drained())` cancel in-flight runs instantly — defeating the
        // drain. Reject it the same way the lease-ttl gate does.
        let mut a = base_args();
        a.no_auth = true;
        a.shutdown_grace_secs = 0;
        let err = ServeConfig::from_args(a).unwrap_err();
        assert!(err.to_string().contains("--shutdown-grace-secs"), "{err}");
    }

    #[test]
    fn nonzero_shutdown_grace_is_accepted() {
        let mut a = base_args();
        a.no_auth = true;
        a.shutdown_grace_secs = 5;
        let cfg = ServeConfig::from_args(a).unwrap();
        assert_eq!(cfg.shutdown_grace, Duration::from_secs(5));
    }

    #[test]
    fn zero_idempotency_retention_is_accepted_as_dedup_disabled_sentinel() {
        // `idempotency_retention_secs == 0` is an explicit "dedup disabled"
        // sentinel (every prior claim is immediately expired), NOT an error.
        let mut a = base_args();
        a.no_auth = true;
        a.idempotency_retention_secs = 0;
        let cfg = ServeConfig::from_args(a).unwrap();
        assert_eq!(cfg.idempotency_retention, Duration::ZERO);
    }

    #[test]
    fn cluster_requires_persistent_history() {
        let mut a = base_args();
        a.no_auth = true;
        a.cluster = true;
        a.history = Some("memory".into());
        let err = ServeConfig::from_args(a.clone()).unwrap_err();
        assert!(err.to_string().contains("--cluster requires"), "{err}");
        // The default history is a file private to each replica: refused too.
        a.history = None;
        let err = ServeConfig::from_args(a).unwrap_err().to_string();
        assert!(
            err.contains("explicit --history shared by every replica"),
            "{err}"
        );
    }

    #[test]
    fn the_tenant_schedule_floor_can_only_rise_above_five_minutes() {
        let mut a = base_args();
        a.no_auth = true;
        a.schedules.tenant_schedule_min_interval_secs = 60;
        let err = ServeConfig::from_args(a.clone()).unwrap_err().to_string();
        assert!(err.contains("at least 300"), "{err}");
        a.schedules.tenant_schedule_min_interval_secs = 900;
        let cfg = ServeConfig::from_args(a).unwrap();
        assert_eq!(cfg.schedules.tenant_min_interval, Duration::from_secs(900));
    }

    #[test]
    fn cluster_with_sqlite_is_enabled() {
        let mut a = base_args();
        a.no_auth = true;
        a.cluster = true;
        a.history = Some("sqlite:runs.db".into());
        let cfg = ServeConfig::from_args(a).unwrap();
        assert!(cfg.cluster.enabled);
        assert_eq!(cfg.cluster.max_attempts, 3);
    }

    #[test]
    fn pools_reach_the_cluster_config_and_are_validated() {
        let mut a = base_args();
        a.no_auth = true;
        let cfg = ServeConfig::from_args(a.clone()).unwrap();
        assert_eq!(cfg.cluster.pools, ["default"]);
        assert!(cfg.cluster.pool_wait_timeout.is_none());

        let mut single = a.clone();
        single.pools.pool = vec!["b".into(), "a".into()];
        let cfg = ServeConfig::from_args(single).unwrap();
        assert!(!cfg.cluster.enabled);
        assert_eq!(
            cfg.cluster.pools,
            ["a", "b"],
            "an unclustered server keeps its pools"
        );

        let mut clustered = a.clone();
        clustered.cluster = true;
        clustered.history = Some("sqlite:runs.db".into());
        clustered.pools.pool = vec!["gpu".into()];
        clustered.pools.pool_wait_timeout_secs = Some(90);
        let cfg = ServeConfig::from_args(clustered.clone()).unwrap();
        assert_eq!(cfg.cluster.pools, ["gpu"]);
        assert_eq!(cfg.cluster.pool_wait_timeout, Some(Duration::from_secs(90)));

        let mut bad = a.clone();
        bad.pools.pool = vec!["GPU".into()];
        let err = ServeConfig::from_args(bad).unwrap_err().to_string();
        assert!(err.contains("--pool: invalid pool name `GPU`"), "{err}");

        let mut zero = clustered.clone();
        zero.pools.pool_wait_timeout_secs = Some(0);
        let err = ServeConfig::from_args(zero).unwrap_err().to_string();
        assert!(
            err.contains("--pool-wait-timeout-secs must be > 0"),
            "{err}"
        );

        let mut unclustered = a;
        unclustered.pools.pool_wait_timeout_secs = Some(5);
        let err = ServeConfig::from_args(unclustered).unwrap_err().to_string();
        assert!(err.contains("requires --cluster"), "{err}");
    }

    #[test]
    fn preview_is_off_by_default_with_the_documented_caps() {
        let mut a = base_args();
        a.no_auth = true;
        let cfg = ServeConfig::from_args(a).unwrap();
        assert!(!cfg.preview.enabled, "preview must be opt-in");
        assert_eq!(cfg.preview.default_rows, 500);
        assert_eq!(cfg.preview.max_rows, 5_000);
    }

    #[test]
    fn preview_flag_and_caps_reach_the_config() {
        let mut a = base_args();
        a.no_auth = true;
        a.preview_local_outputs = true;
        a.preview_default_rows = 25;
        a.preview_max_rows = 250;
        let cfg = ServeConfig::from_args(a).unwrap();
        assert!(cfg.preview.enabled);
        assert_eq!(cfg.preview.default_rows, 25);
        assert_eq!(cfg.preview.max_rows, 250);
    }

    #[test]
    fn a_soft_cap_above_the_hard_cap_boots_clamped_rather_than_failing() {
        // Lowering only the hard cap must not turn a running deployment into a
        // crash loop; the ceiling wins and the server starts.
        let mut a = base_args();
        a.no_auth = true;
        a.preview_default_rows = 100;
        a.preview_max_rows = 20;
        let cfg = ServeConfig::from_args(a).unwrap();
        assert_eq!(cfg.preview.default_rows, 20);
        assert_eq!(cfg.preview.max_rows, 20);
    }

    #[test]
    fn a_zero_hard_cap_lifts_the_ceiling_rather_than_failing_to_boot() {
        // `0` = no limit, the same convention as `batch_size` / `retention_days`.
        // It is how an operator allows a whole-dataset preview.
        use crate::serve::preview::{RowCap, RowRequest};
        let mut a = base_args();
        a.no_auth = true;
        a.preview_local_outputs = true;
        a.preview_max_rows = 0;
        let cfg = ServeConfig::from_args(a).unwrap();
        assert_eq!(cfg.preview.max_rows, 0);
        assert_eq!(cfg.preview.max_rows(), None);
        assert_eq!(
            cfg.preview.resolve_rows(Some(RowRequest::All)),
            RowCap::Unlimited
        );
    }

    #[test]
    fn a_zero_soft_cap_previews_everything_by_default() {
        use crate::serve::preview::RowCap;
        let mut a = base_args();
        a.no_auth = true;
        a.preview_default_rows = 0;
        a.preview_max_rows = 0;
        let cfg = ServeConfig::from_args(a).unwrap();
        assert_eq!(cfg.preview.resolve_rows(None), RowCap::Unlimited);
    }

    #[test]
    fn the_preview_flag_parses_from_the_command_line() {
        use clap::Parser;
        // The gate is a bool flag with an `env`, so clap gives it the strict
        // `bool` value parser: `FAUCET_SERVE_PREVIEW_LOCAL_OUTPUTS=false` is off
        // (what the Helm chart emits when disabled) and a garbage value is a
        // startup error rather than a silent "on".
        let args = crate::cli::ServeArgs::try_parse_from([
            "serve",
            "--no-auth",
            "--preview-local-outputs",
            "--preview-default-rows",
            "7",
            "--preview-max-rows",
            "9",
        ])
        .expect("flags parse");
        assert!(args.preview_local_outputs);
        assert_eq!(args.preview_default_rows, 7);
        assert_eq!(args.preview_max_rows, 9);

        let off = crate::cli::ServeArgs::try_parse_from(["serve", "--no-auth"]).unwrap();
        assert!(!off.preview_local_outputs);
    }

    #[test]
    #[serial_test::serial(env)]
    fn the_history_url_can_come_from_the_environment() {
        use clap::Parser;
        // #789 SUPPLY-07: a DSN with a password stays out of `ps` by
        // arriving as FAUCET_SERVE_HISTORY.
        unsafe { std::env::set_var("FAUCET_SERVE_HISTORY", "sqlite:/tmp/from-env.db") };
        let args = crate::cli::ServeArgs::try_parse_from(["serve", "--no-auth"]).unwrap();
        unsafe { std::env::remove_var("FAUCET_SERVE_HISTORY") };
        assert_eq!(args.history.as_deref(), Some("sqlite:/tmp/from-env.db"));
    }

    #[test]
    #[serial_test::serial(env)]
    fn pools_come_from_repeated_flags_commas_or_the_environment() {
        use clap::Parser;
        let args = crate::cli::ServeArgs::try_parse_from(["serve", "--pool", "a,b", "--pool", "c"])
            .unwrap();
        assert_eq!(args.pools.pool, ["a", "b", "c"]);
        unsafe { std::env::set_var("FAUCET_SERVE_POOLS", "private,gpu") };
        let args =
            crate::cli::ServeArgs::try_parse_from(["serve", "--pool-wait-timeout-secs", "60"]);
        unsafe { std::env::remove_var("FAUCET_SERVE_POOLS") };
        let args = args.unwrap();
        assert_eq!(args.pools.pool, ["private", "gpu"]);
        assert_eq!(args.pools.pool_wait_timeout_secs, Some(60));
    }

    #[test]
    fn cluster_disabled_by_default() {
        let mut a = base_args();
        a.no_auth = true;
        assert!(!ServeConfig::from_args(a).unwrap().cluster.enabled);
    }

    #[test]
    fn approval_expiry_must_be_positive() {
        let mut a = base_args();
        a.no_auth = true;
        a.approval_expiry_secs = 0;
        let err = ServeConfig::from_args(a).unwrap_err();
        assert!(err.to_string().contains("--approval-expiry-secs"), "{err}");
    }

    #[test]
    fn http_and_callback_limits_are_read_and_validated() {
        let base = || {
            let mut a = base_args();
            a.no_auth = true;
            a
        };
        let mut a = base();
        a.limits.header_read_timeout_secs = Some(7);
        a.limits.request_body_idle_timeout_secs = Some(8);
        a.limits.request_body_total_timeout_secs = Some(9);
        a.limits.write_timeout_secs = Some(10);
        a.limits.shutdown_connection_grace_secs = Some(0);
        a.limits.max_connections = Some(10);
        a.limits.callback_concurrency = Some(5);
        a.limits.callback_host_concurrency = Some(2);
        let cfg = ServeConfig::from_args(a).unwrap();
        assert_eq!(cfg.http.header_read, Duration::from_secs(7));
        assert_eq!(cfg.http.body_idle, Duration::from_secs(8));
        assert_eq!(cfg.http.body_total, Duration::from_secs(9));
        assert_eq!(cfg.http.write_idle, Duration::from_secs(10));
        assert_eq!(cfg.http.shutdown_connection_grace, Duration::ZERO);
        assert_eq!(cfg.http.max_connections, 10);
        assert_eq!(cfg.http.max_per_peer, 5, "follows half the total");
        assert_eq!(cfg.callback_limits.overall, 5);
        assert_eq!(cfg.callback_limits.per_host, 2);

        let mut a = base();
        a.limits.max_connections = Some(10);
        a.limits.max_connections_per_peer = Some(3);
        assert_eq!(ServeConfig::from_args(a).unwrap().http.max_per_peer, 3);

        type Set = fn(&mut crate::cli::LimitArgs);
        let refused: [(Set, &str); 5] = [
            (
                |l| l.header_read_timeout_secs = Some(0),
                "--header-read-timeout-secs must be > 0",
            ),
            (
                |l| l.write_timeout_secs = Some(0),
                "--write-timeout-secs must be > 0",
            ),
            (
                |l| l.max_connections = Some(0),
                "--max-connections must be >= 1",
            ),
            (
                |l| l.callback_concurrency = Some(0),
                "--callback-concurrency must be >= 1",
            ),
            (
                |l| l.callback_host_concurrency = Some(0),
                "--callback-host-concurrency must be >= 1",
            ),
        ];
        for (set, want) in refused {
            let mut a = base();
            set(&mut a.limits);
            let err = ServeConfig::from_args(a).unwrap_err().to_string();
            assert!(err.contains(want), "{err}");
        }
    }
}
