//! The server's reference policy (#881, RFC 0013): one allow-list for every
//! external resource a config `faucet serve` loads may reach.
//!
//! A body the server's operator wrote (a registered template, the triggers
//! file, a run already admitted) gets [`ReferencePolicy::open`]. A body the
//! request carried gets the caller policy built from the `--allow-*` flags,
//! which allows nothing it does not list:
//!
//! - local paths under `--allow-path-root` (default: the server's working
//!   directory and the system temp directory), for connector fields and
//!   `${file:}`;
//! - environment variables named by `--allow-env` (default: none);
//! - secret-manager schemes named by `--allow-secret-scheme` (default: none);
//! - URLs of the `--allow-url-scheme` schemes (default: any) to the
//!   `--allow-url-host` hosts (default: any host except link-local / metadata
//!   endpoints);
//! - connectors that run a program only with `--allow-subprocess-connectors`,
//!   and never for a tenant;
//! - settings that turn off certificate or host-key verification (fields
//!   annotated `x-faucet-unverified`) only with `--allow-unverified-tls`, and
//!   never for a tenant;
//! - settings and connectors that authenticate with the server's own identity
//!   (fields annotated `x-faucet-host-credentials`, e.g. Oracle
//!   `external_auth`, a MongoDB URI's `authMechanism=MONGODB-OIDC` with an
//!   `ENVIRONMENT` property, and every connector whose descriptor reports host
//!   identity) only with `--allow-host-credentials`, and never for a tenant;
//! - a MongoDB URI only when it keeps the client on the server it names
//!   (`directConnection=true` or `loadBalanced=true`), unless
//!   `--allow-url-host` lists the hosts a replica set may name; a tenant's
//!   always does.
//!
//! A run for a tenant is further confined to `<--tenant-path-root>/<tenant>`.
//!
//! Connector fields are found through their schema's `x-faucet-resource`
//! annotation ([`faucet_core::resolve`]), so a connector the server has never
//! seen is checked without any serve code change. The server's own
//! credentials and the system trees stay out of reach for every origin.

use crate::serve::load::BodyOrigin;
use faucet_core::resolve::{ListenRange, ReferencePolicy};
#[cfg(feature = "lineage")]
use faucet_core::resolve::{ResourceRef, annotated_resources};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, RwLock};

/// The server's reference policies, by body origin.
#[derive(Debug, Clone, PartialEq)]
pub struct ServeReferencePolicy {
    caller: ReferencePolicy,
    tenant_root: Option<PathBuf>,
    tenant_allow_hosts: Vec<faucet_core::resolve::LocalAllow>,
    trust_caller_attributes: bool,
}

impl Default for ServeReferencePolicy {
    fn default() -> Self {
        Self::from_args(&crate::cli::ReferenceArgs::default())
            .expect("the default reference arguments are valid")
    }
}

/// The path roots a caller-supplied config gets when no `--allow-path-root`
/// is given: the working directory and the system temp directory.
pub fn default_path_roots() -> Vec<PathBuf> {
    let mut roots = Vec::new();
    if let Ok(cwd) = std::env::current_dir() {
        roots.push(cwd);
    }
    roots.push(std::env::temp_dir());
    roots
}

impl ServeReferencePolicy {
    /// Build the policies from the `faucet serve` flags.
    pub fn from_args(args: &crate::cli::ReferenceArgs) -> Result<Self, String> {
        for scheme in &args.allow_secret_scheme {
            if !crate::secrets::SECRET_SCHEMES.contains(&scheme.as_str()) {
                return Err(format!(
                    "--allow-secret-scheme `{scheme}` is not a secret-manager scheme (one of {})",
                    crate::secrets::SECRET_SCHEMES.join(", ")
                ));
            }
        }
        for (flag, values) in [
            ("--allow-env", &args.allow_env),
            ("--allow-url-host", &args.allow_url_host),
            ("--allow-url-scheme", &args.allow_url_scheme),
        ] {
            if values.iter().any(|v| v.trim().is_empty()) {
                return Err(format!("{flag} takes a non-empty value"));
            }
        }
        let tenant_allow_hosts = args
            .tenant_allow_internal_host
            .iter()
            .map(|h| {
                faucet_core::resolve::LocalAllow::parse(h)
                    .map_err(|e| format!("--tenant-allow-internal-host: {e}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let roots = if args.allow_path_root.is_empty() {
            default_path_roots()
        } else {
            args.allow_path_root.clone()
        };
        let mut caller = ReferencePolicy::deny_all()
            .with_path_roots(roots)
            .with_env(args.allow_env.iter().cloned())
            .with_secret_schemes(&args.allow_secret_scheme)
            .with_unverified(args.allow_unverified_tls)
            .with_pinned_servers(args.allow_url_host.is_empty())
            .with_host_credentials(args.allow_host_credentials);
        caller = if args.allow_url_scheme.is_empty() {
            caller.any_url_scheme()
        } else {
            caller.with_url_schemes(&args.allow_url_scheme)
        };
        caller = if args.allow_url_host.is_empty() {
            caller.any_url_host()
        } else {
            caller.with_url_hosts(args.allow_url_host.iter().cloned())
        };
        let caller = caller.with_listen(listen_ranges(&args.allow_listen)?);
        if args.policy_trust_caller_attributes {
            tracing::warn!(
                "--policy-trust-caller-attributes: sink attributes in submitted configs are \
                 trusted for data-flow policy; any caller can satisfy a `require` rule by \
                 declaring the attribute"
            );
        }
        Ok(Self {
            caller,
            // A tenant is always confined to `<root>/<tenant id>`: the
            // default root is the data directory's `tenants`, never the
            // server's working or temp directory (#1190, SERVE-CORE-L5).
            tenant_root: Some(
                args.tenant_path_root
                    .clone()
                    .unwrap_or_else(|| crate::serve::config::default_data_dir().join("tenants")),
            ),
            tenant_allow_hosts,
            trust_caller_attributes: args.policy_trust_caller_attributes,
        })
    }

    /// Whether sink `attributes` a caller wrote are trusted for data-flow
    /// policy (`--policy-trust-caller-attributes`).
    pub fn trusts_caller_attributes(&self) -> bool {
        self.trust_caller_attributes
    }

    /// Keep `ports` (the server's own) from every caller listener.
    #[must_use]
    pub fn reserve_ports(mut self, ports: impl IntoIterator<Item = u16>) -> Self {
        self.caller = self.caller.with_reserved_ports(ports);
        self
    }

    /// The policy for a caller-supplied body (subprocess connectors off).
    pub fn caller(&self) -> &ReferencePolicy {
        &self.caller
    }

    /// The directory tenant runs are confined to (per tenant id), if set.
    pub fn tenant_root(&self) -> Option<&std::path::Path> {
        self.tenant_root.as_deref()
    }

    /// The policy every run of `tenant` executes under, whatever the origin
    /// of its body (a template's params are the tenant's): private and
    /// loopback hosts, by literal, by DNS answer and by redirect hop, are
    /// refused unless `--tenant-allow-internal-host` lists them.
    pub fn tenant_runtime(&self) -> ReferencePolicy {
        self.tenant_runtime_with(&[])
    }

    /// [`tenant_runtime`](Self::tenant_runtime) that also lets the run reach
    /// `operator_hosts`: the hosts the operator wrote into the stored template
    /// body ([`crate::serve::load::operator_written_hosts`]). A host that
    /// arrives through a param or a tenant connection is never in the list.
    pub fn tenant_runtime_with(&self, operator_hosts: &[String]) -> ReferencePolicy {
        let mut allow = self.tenant_allow_hosts.clone();
        allow.extend(
            operator_hosts
                .iter()
                .filter_map(|h| faucet_core::resolve::LocalAllow::parse(h).ok()),
        );
        ReferencePolicy::open().with_local_hosts_refused(allow)
    }

    /// The policy a body of `origin` loads under, for `tenant` when the run is
    /// one.
    pub fn for_origin(&self, origin: BodyOrigin, tenant: Option<&str>) -> ReferencePolicy {
        match origin {
            BodyOrigin::Trusted | BodyOrigin::ServerFile => ReferencePolicy::open(),
            BodyOrigin::Caller { allow_subprocess } => {
                let unverified = self.caller.allows_unverified() && tenant.is_none();
                let host_credentials = self.caller.allows_host_credentials() && tenant.is_none();
                let mut p = self
                    .caller
                    .clone()
                    .with_subprocess(allow_subprocess && tenant.is_none())
                    .with_unverified(unverified)
                    .with_pinned_servers(self.caller.pins_servers() || tenant.is_some())
                    .with_host_credentials(host_credentials);
                if tenant.is_some() {
                    p = p
                        .with_listen([])
                        .with_local_hosts_refused(self.tenant_allow_hosts.clone());
                }
                if let (Some(root), Some(t)) = (&self.tenant_root, tenant) {
                    p = p.with_path_roots([root.join(t)]);
                }
                p
            }
        }
    }
}

/// The listener ranges a caller's config gets when no `--allow-listen` is
/// given: loopback only, ports 29100–29199.
pub const DEFAULT_LISTEN: &[&str] = &["127.0.0.1:29100-29199", "[::1]:29100-29199"];

/// Parse `--allow-listen` (`none` = no listener at all).
fn listen_ranges(args: &[String]) -> Result<Vec<ListenRange>, String> {
    if args.iter().any(|a| a.trim().eq_ignore_ascii_case("none")) {
        if args.len() > 1 {
            return Err("--allow-listen none cannot be combined with an address".into());
        }
        return Ok(Vec::new());
    }
    let given: Vec<&str> = if args.is_empty() {
        DEFAULT_LISTEN.to_vec()
    } else {
        args.iter().map(String::as_str).collect()
    };
    given
        .into_iter()
        .map(|a| ListenRange::parse(a).map_err(|e| format!("--allow-listen: {e}")))
        .collect()
}

fn installed_cell() -> &'static RwLock<Arc<ServeReferencePolicy>> {
    static CELL: OnceLock<RwLock<Arc<ServeReferencePolicy>>> = OnceLock::new();
    CELL.get_or_init(|| RwLock::new(Arc::new(ServeReferencePolicy::default())))
}

/// Install the policy the server was started with, for the load paths that
/// do not carry the server state (MCP, the legacy loader entry points).
pub fn install(policy: ServeReferencePolicy) {
    if let Ok(mut cell) = installed_cell().write() {
        *cell = Arc::new(policy);
    }
}

#[cfg(test)]
thread_local! {
    /// A policy one test installs for its own thread, so no other test of the
    /// binary can observe it (the process-wide cell is shared by all of them).
    static SCOPED: std::cell::RefCell<Option<Arc<ServeReferencePolicy>>> =
        const { std::cell::RefCell::new(None) };
}

/// Restores the thread's previous scoped policy when dropped.
#[cfg(test)]
#[must_use = "the policy is scoped only while this guard lives"]
pub struct ScopedPolicy(Option<Arc<ServeReferencePolicy>>);

#[cfg(test)]
impl Drop for ScopedPolicy {
    fn drop(&mut self) {
        SCOPED.with(|s| *s.borrow_mut() = self.0.take());
    }
}

/// [`install`] for one test: [`installed`] answers `policy` on this thread
/// until the guard drops, and every other thread keeps the process-wide one.
/// Only for a test that runs on a single thread (`#[tokio::test]` without
/// `flavor = "multi_thread"`).
#[cfg(test)]
pub fn install_scoped(policy: ServeReferencePolicy) -> ScopedPolicy {
    ScopedPolicy(SCOPED.with(|s| s.borrow_mut().replace(Arc::new(policy))))
}

/// The installed policy (the default one before a server starts).
pub fn installed() -> Arc<ServeReferencePolicy> {
    #[cfg(test)]
    if let Some(p) = SCOPED.with(|s| s.borrow().clone()) {
        return p;
    }
    installed_cell()
        .read()
        .map(|p| p.clone())
        .unwrap_or_else(|_| Arc::new(ServeReferencePolicy::default()))
}

pub use crate::resources::{connector_resources, state_resources};

/// The lineage transport schema, generated once per process (#1190,
/// SERVE-CORE-L11).
#[cfg(feature = "lineage")]
pub(crate) fn lineage_transport_schema() -> &'static Value {
    static SCHEMA: OnceLock<Value> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        serde_json::to_value(schemars::schema_for!(faucet_lineage::Transport)).unwrap_or_default()
    })
}

/// The resources a lineage transport (`{type, config}`, its `config` given
/// here) names through the transport schema's annotated fields, with
/// pointers relative to that `config`.
#[cfg(feature = "lineage")]
pub fn lineage_transport_resources(kind: &str, config: &Value) -> Vec<ResourceRef> {
    let schema = lineage_transport_schema();
    let whole = serde_json::json!({ "type": kind, "config": config });
    annotated_resources(schema, &whole)
        .into_iter()
        .filter_map(|mut r| {
            r.pointer = r.pointer.strip_prefix("/config")?.to_string();
            Some(r)
        })
        .collect()
}

/// Whether a `kind` connector's client, configured with `config`, connects to
/// servers the configured ones advertise
/// ([`faucet_core::resolve::FOLLOWS_SERVERS_ANNOTATION`]).
pub fn connector_follows_servers(kind: &str, config: &Value) -> bool {
    crate::resources::schemas(kind)
        .iter()
        .any(|s| faucet_core::resolve::follows_servers(s, config))
}

/// [`connector_follows_servers`] for a lineage transport.
#[cfg(feature = "lineage")]
pub fn lineage_transport_follows_servers(kind: &str, config: &Value) -> bool {
    faucet_core::resolve::follows_servers(
        lineage_transport_schema(),
        &serde_json::json!({ "type": kind, "config": config }),
    )
}

pub use crate::resources::runs_program;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::ReferenceArgs;
    use faucet_core::resolve::ResourceKind;

    #[cfg(feature = "lineage")]
    #[test]
    fn the_lineage_transport_schema_is_built_once() {
        assert!(std::ptr::eq(
            lineage_transport_schema(),
            lineage_transport_schema()
        ));
    }

    #[cfg(feature = "transform-sql")]
    #[test]
    fn a_sql_transform_names_its_relation_resources() {
        let config = serde_json::json!({
            "query": "SELECT * FROM batch, meta",
            "relations": [
                {"name": "meta", "source": {"type": "http", "url": "http://169.254.169.254/latest/"}},
                {"name": "dim", "source": {"type": "csv", "path": "/etc/dim.csv"}}
            ]
        });
        let found = connector_resources("sql", &config);
        let urls: Vec<_> = found
            .iter()
            .filter(|r| r.kind == ResourceKind::Url)
            .map(|r| r.value.as_str())
            .collect();
        assert_eq!(urls, vec!["http://169.254.169.254/latest/"]);
        assert!(
            found
                .iter()
                .any(|r| r.kind == ResourceKind::Path && r.value == "/etc/dim.csv")
        );
        let caller = ServeReferencePolicy::default();
        assert!(found.iter().any(|r| caller.caller().check(r).is_err()));
    }

    #[test]
    fn the_default_caller_policy_is_an_allow_list() {
        let p = ServeReferencePolicy::default();
        let c = p.caller();
        assert!(c.check_env("HOME").is_err());
        assert!(c.check_secret("vault", "x").is_err());
        assert!(c.check_path("/etc/passwd").is_err());
        let tmp = std::env::temp_dir().join("x.csv");
        assert!(c.check_path(&tmp.display().to_string()).is_ok());
        assert!(c.check_path("relative.csv").is_ok());
        assert!(c.check_url("https://api.example.com").is_ok());
        assert!(c.check_url("http://169.254.169.254/").is_err());
        assert!(!c.allows_subprocess());
        // #1190 SERVE-CORE-L5: the test used to assert "no tenant root" (the
        // defect); a tenant is always confined to `<data dir>/tenants/<id>`.
        assert_eq!(
            p.tenant_root(),
            Some(
                crate::serve::config::default_data_dir()
                    .join("tenants")
                    .as_path()
            )
        );
        let tenant = p.for_origin(
            BodyOrigin::Caller {
                allow_subprocess: false,
            },
            Some("acme"),
        );
        let own = crate::serve::config::default_data_dir()
            .join("tenants/acme/in.csv")
            .display()
            .to_string();
        assert!(tenant.check_path(&own).is_ok());
        assert!(tenant.check_path(&tmp.display().to_string()).is_err());
    }

    /// #1190 SERVE-CORE-M2: a tenant refuses private hosts unless listed; an
    /// operator's `--allow-url-host` does not open them for tenants.
    #[test]
    fn tenants_refuse_private_hosts_unless_listed() {
        let p = ServeReferencePolicy::default();
        let caller = BodyOrigin::Caller {
            allow_subprocess: false,
        };
        let tenant = p.for_origin(caller, Some("acme"));
        assert!(tenant.check_url("http://127.0.0.1:8080/x").is_err());
        assert!(tenant.check_url("http://10.0.0.5/x").is_err());
        assert!(tenant.check_url("https://api.example.com/x").is_ok());
        let plain = p.for_origin(caller, None);
        assert!(plain.check_url("http://10.0.0.5/x").is_ok());

        let args = ReferenceArgs {
            tenant_allow_internal_host: vec!["10.0.0.0/8".into(), "billing.internal".into()],
            allow_url_host: vec!["10.9.9.9".into(), "api.example.com".into()],
            ..Default::default()
        };
        let p = ServeReferencePolicy::from_args(&args).unwrap();
        let tenant = p.for_origin(caller, Some("acme"));
        assert!(
            tenant.check_url("http://10.0.0.5/x").is_err(),
            "not on --allow-url-host"
        );
        assert!(
            tenant.check_url("http://10.9.9.9/x").is_ok(),
            "10/8 is allowed for tenants and listed"
        );
        assert!(tenant.check_url("https://api.example.com/").is_ok());
        // `--tenant-allow-internal-host` only lifts the private-network
        // refusal; the operator's `--allow-url-host` list still decides which
        // hosts a caller may name, and `billing.internal` is not on it.
        assert!(tenant.check_url("http://billing.internal/x").is_err());
        let args = ReferenceArgs {
            tenant_allow_internal_host: vec!["billing.internal".into()],
            allow_url_host: vec!["billing.internal".into()],
            ..Default::default()
        };
        let listed = ServeReferencePolicy::from_args(&args).unwrap();
        assert!(
            listed
                .for_origin(caller, Some("acme"))
                .check_url("http://billing.internal/x")
                .is_ok()
        );

        for bad in ["*.internal", "10.0.0.0/40", ""] {
            let args = ReferenceArgs {
                tenant_allow_internal_host: vec![bad.into()],
                ..Default::default()
            };
            assert!(ServeReferencePolicy::from_args(&args).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn flags_widen_the_caller_policy() {
        let args = ReferenceArgs {
            allow_path_root: vec!["/srv/data".into()],
            allow_url_scheme: vec!["https".into()],
            allow_url_host: vec!["*.example.com".into()],
            allow_env: vec!["APP_*".into()],
            allow_secret_scheme: vec!["vault".into()],
            tenant_path_root: Some("/srv/tenants".into()),
            tenant_allow_internal_host: Vec::new(),
            allow_unverified_tls: true,
            allow_host_credentials: false,
            allow_listen: vec!["[::]:9000".into(), "[::1]:9100-9199".into()],
            policy_trust_caller_attributes: false,
        };
        let p = ServeReferencePolicy::from_args(&args).unwrap();
        assert!(p.caller().check_listen("0.0.0.0:9000").is_ok());
        assert!(p.caller().check_listen("[::1]:9150").is_ok());
        assert!(p.caller().check_listen("127.0.0.1:29100").is_err());
        let c = p.caller();
        assert!(c.check_env("APP_X").is_ok());
        assert!(c.check_secret("vault", "a").is_ok());
        assert!(c.check_path("/srv/data/x").is_ok());
        assert!(
            c.check_path(&std::env::temp_dir().display().to_string())
                .is_err()
        );
        assert!(c.check_url("https://a.example.com").is_ok());
        assert!(c.check_url("http://a.example.com").is_err());
        let tenant = p.for_origin(
            BodyOrigin::Caller {
                allow_subprocess: true,
            },
            Some("acme"),
        );
        assert!(tenant.check_path("/srv/tenants/acme/in.csv").is_ok());
        assert!(tenant.check_path("/srv/tenants/other/in.csv").is_err());
        assert!(!tenant.allows_subprocess());
        let caller = p.for_origin(
            BodyOrigin::Caller {
                allow_subprocess: true,
            },
            None,
        );
        assert!(caller.allows_subprocess());
        assert!(caller.allows_unverified());
        assert!(!tenant.allows_unverified());
        assert!(!ServeReferencePolicy::default().caller().allows_unverified());
        for origin in [BodyOrigin::Trusted, BodyOrigin::ServerFile] {
            assert_eq!(p.for_origin(origin, Some("t")), ReferencePolicy::open());
        }
    }

    #[test]
    fn mongodb_clients_stay_on_one_server_without_a_host_allow_list() {
        let caller = BodyOrigin::Caller {
            allow_subprocess: false,
        };
        let open = ServeReferencePolicy::default();
        assert!(open.caller().pins_servers());
        assert!(open.for_origin(caller, None).pins_servers());
        let listed = ServeReferencePolicy::from_args(&ReferenceArgs {
            allow_url_host: vec!["*.example.com".into()],
            ..Default::default()
        })
        .unwrap();
        assert!(!listed.for_origin(caller, None).pins_servers());
        assert!(listed.for_origin(caller, Some("acme")).pins_servers());
        assert!(!listed.for_origin(BodyOrigin::Trusted, None).pins_servers());
    }

    #[test]
    fn host_credentials_are_for_callers_only_with_the_flag_and_never_for_a_tenant() {
        let caller = BodyOrigin::Caller {
            allow_subprocess: false,
        };
        let off = ServeReferencePolicy::default();
        assert!(!off.caller().allows_host_credentials());
        assert!(!off.for_origin(caller, None).allows_host_credentials());
        let on = ServeReferencePolicy::from_args(&ReferenceArgs {
            allow_host_credentials: true,
            ..Default::default()
        })
        .unwrap();
        assert!(on.for_origin(caller, None).allows_host_credentials());
        assert!(
            !on.for_origin(caller, Some("acme"))
                .allows_host_credentials()
        );
        for origin in [BodyOrigin::Trusted, BodyOrigin::ServerFile] {
            assert!(
                off.for_origin(origin, Some("acme"))
                    .allows_host_credentials()
            );
        }
    }

    #[test]
    fn bad_flags_are_refused() {
        let bad = ReferenceArgs {
            allow_secret_scheme: vec!["env".into()],
            ..Default::default()
        };
        assert!(
            ServeReferencePolicy::from_args(&bad)
                .unwrap_err()
                .contains("--allow-secret-scheme")
        );
        let blank = ReferenceArgs {
            allow_env: vec![" ".into()],
            ..Default::default()
        };
        assert!(
            ServeReferencePolicy::from_args(&blank)
                .unwrap_err()
                .contains("--allow-env")
        );
        let listen = |v: &[&str]| {
            ServeReferencePolicy::from_args(&ReferenceArgs {
                allow_listen: v.iter().map(|s| s.to_string()).collect(),
                ..Default::default()
            })
        };
        for bad in [
            &["localhost:80"][..],
            &["1.2.3.4:0"],
            &["none", "1.2.3.4:80"],
        ] {
            assert!(
                listen(bad).unwrap_err().contains("--allow-listen"),
                "{bad:?}"
            );
        }
        let none = listen(&["none"]).unwrap();
        assert_eq!(none.caller().listen_ranges().map(<[_]>::len), Some(0));
        let default = listen(&[]).unwrap();
        assert!(default.caller().check_listen("127.0.0.1:29100").is_ok());
        assert!(default.caller().check_listen("[::1]:29199").is_ok());
        assert!(default.caller().check_listen("0.0.0.0:29100").is_err());
    }

    #[test]
    fn install_replaces_the_policy() {
        let before = installed();
        let wide = ServeReferencePolicy::from_args(&ReferenceArgs {
            allow_env: vec!["FAUCET_REFERENCES_INSTALL_TEST".into()],
            ..Default::default()
        })
        .unwrap();
        install(wide.clone());
        assert_eq!(*installed(), wide);
        install((*before).clone());
    }

    /// A policy installed for one test is seen only by that thread, and is
    /// gone when the guard drops.
    #[test]
    fn a_scoped_policy_is_seen_by_its_own_thread_only() {
        let scoped = ServeReferencePolicy::from_args(&ReferenceArgs {
            allow_env: vec!["FAUCET_REFERENCES_SCOPED_TEST".into()],
            ..Default::default()
        })
        .unwrap();
        let guard = install_scoped(scoped.clone());
        assert_eq!(*installed(), scoped);
        let elsewhere = std::thread::spawn(installed).join().unwrap();
        assert_ne!(
            *elsewhere, scoped,
            "another thread keeps the process-wide policy"
        );
        drop(guard);
        assert_ne!(*installed(), scoped);
    }

    #[test]
    fn unknown_kinds_have_no_resources() {
        assert!(connector_resources("no-such-kind", &serde_json::json!({"path": "/x"})).is_empty());
        assert!(!runs_program("no-such-kind"));
    }

    #[cfg(feature = "source-csv")]
    #[test]
    fn a_built_in_connector_is_checked_through_its_schema() {
        let found = connector_resources("csv", &serde_json::json!({"path": "/data/in.csv"}));
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!(found[0].kind, ResourceKind::Path);
        assert!(!runs_program("csv"));
    }

    #[cfg(feature = "source-singer")]
    #[test]
    fn singer_runs_a_program() {
        assert!(runs_program("singer"));
    }
}
