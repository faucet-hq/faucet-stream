//! Tenant records (#709) — the stored side of multi-tenant embedded
//! integrations: tenants, their sealed connections, pending hosted-OAuth
//! connect sessions, which runs belong to which tenant, and the ledger of
//! state keys a tenant's runs used (so deleting a tenant can delete exactly
//! those keys).
//!
//! Credentials never reach this module in the clear. A connection's provider
//! config and a connect session's PKCE verifier are sealed by the server's
//! vault key before they are handed to storage; this module only carries the
//! ciphertext.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Longest tenant id. Matches `^[a-z0-9][a-z0-9_-]{0,62}$`.
pub const MAX_TENANT_ID_LEN: usize = 63;

/// Longest connection name. Same alphabet as a tenant id.
pub const MAX_CONNECTION_NAME_LEN: usize = 63;

/// How long a hosted-OAuth connect session stays valid.
pub const CONNECT_SESSION_TTL_SECS: i64 = 600;

/// Validate a tenant id or connection name: a lowercase slug of at most `max`
/// characters, starting with a letter or digit. `what` names it in the error.
pub fn validate_slug(s: &str, what: &str, max: usize) -> Result<(), String> {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return Err(format!("{what} must not be empty"));
    };
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(format!(
            "{what} '{s}' must start with a lowercase letter or a digit"
        ));
    }
    if s.len() > max {
        return Err(format!("{what} '{s}' is longer than {max} characters"));
    }
    if let Some(bad) = s
        .chars()
        .find(|c| !(c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '_' || *c == '-'))
    {
        return Err(format!(
            "{what} '{s}' contains '{bad}'; use lowercase letters, digits, '_' and '-'"
        ));
    }
    Ok(())
}

/// Validate a tenant id.
pub fn validate_tenant_id(id: &str) -> Result<(), String> {
    validate_slug(id, "tenant id", MAX_TENANT_ID_LEN)
}

/// Validate a connection name.
pub fn validate_connection_name(name: &str) -> Result<(), String> {
    validate_slug(name, "connection name", MAX_CONNECTION_NAME_LEN)
}

/// Per-tenant ceilings. The concurrency limit is enforced when a run is
/// submitted; the rest become a budget merged into every run for the tenant.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TenantLimits {
    /// Most runs for this tenant that may be queued or running at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_runs: Option<u32>,
    /// Most records one invocation may write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_records_per_run: Option<u64>,
    /// Most estimated bytes one invocation may write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes_per_run: Option<u64>,
    /// Longest one invocation may run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_duration_secs: Option<u64>,
    /// Most schedules the tenant may own, paused ones included (#1044).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_schedules: Option<u32>,
    /// Most feeds the tenant may have (#1034).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_feeds: Option<u32>,
    /// Most events a second the tenant's feeds accept together, per server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_feed_events_per_sec: Option<u32>,
    /// Most bytes the tenant's feeds may hold together; past it a feed
    /// refuses new events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_feed_bytes: Option<u64>,
}

impl TenantLimits {
    /// Reject zero ceilings: a zero limit would refuse every run, which is
    /// what suspending the tenant is for.
    pub fn validate(&self) -> Result<(), String> {
        let zero = |name: &str| Err(format!("limits.{name} must be greater than 0"));
        if self.max_concurrent_runs == Some(0) {
            return zero("max_concurrent_runs");
        }
        if self.max_records_per_run == Some(0) {
            return zero("max_records_per_run");
        }
        if self.max_bytes_per_run == Some(0) {
            return zero("max_bytes_per_run");
        }
        if self.max_duration_secs == Some(0) {
            return zero("max_duration_secs");
        }
        if self.max_schedules == Some(0) {
            return zero("max_schedules");
        }
        if self.max_feeds == Some(0) {
            return zero("max_feeds");
        }
        if self.max_feed_events_per_sec == Some(0) {
            return zero("max_feed_events_per_sec");
        }
        if self.max_feed_bytes == Some(0) {
            return zero("max_feed_bytes");
        }
        Ok(())
    }

    /// The per-run ceilings as a budget, or `None` when none is set.
    pub fn budget(&self) -> Option<faucet_core::BudgetSpec> {
        if self.max_records_per_run.is_none()
            && self.max_bytes_per_run.is_none()
            && self.max_duration_secs.is_none()
        {
            return None;
        }
        Some(faucet_core::BudgetSpec {
            max_records: self.max_records_per_run,
            max_bytes: self.max_bytes_per_run,
            max_duration_secs: self.max_duration_secs,
            allowed_sinks: Vec::new(),
        })
    }
}

/// One tenant.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TenantRecord {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub limits: TenantLimits,
    /// Notification rules for tenant-level events, in the shape a config's
    /// `notifications:` list takes. Kept as JSON here so storage does not
    /// depend on the `notify` feature; validated when the tenant is written.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notifications: Vec<serde_json::Value>,
    /// The `notifications:` list sealed under the vault key (webhook URLs,
    /// routing keys and HMAC secrets are credentials). When set, the plain
    /// list above is empty in storage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notifications_sealed: Option<String>,
    /// A suspended tenant's runs are refused until it is resumed.
    #[serde(default)]
    pub suspended: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub created_by: String,
}

/// Whether a connection can be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionStatus {
    #[default]
    Active,
    /// The provider revoked the grant; runs referencing the connection are
    /// refused until the tenant reconnects.
    NeedsReauth,
}

impl ConnectionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            ConnectionStatus::Active => "active",
            ConnectionStatus::NeedsReauth => "needs_reauth",
        }
    }
}

/// One stored connection: a provider spec sealed under the vault key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConnectionRecord {
    pub tenant: String,
    pub name: String,
    /// The provider `type` (`static`, `oauth2`, `oauth2_refresh`,
    /// `token_endpoint`, `flow`, …). Stored in the clear so listings can show
    /// it without unsealing.
    pub provider_type: String,
    /// The hosted-OAuth provider that created it, when it came from a connect
    /// flow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_provider: Option<String>,
    /// The sealed `{type, config}` provider spec.
    pub sealed: String,
    #[serde(default)]
    pub status: ConnectionStatus,
    /// Why the connection needs re-authorization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reauth_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub updated_by: String,
    /// A random id set each time the connection's credentials are stored
    /// (create, replace, connect flow) and kept by token rotation and
    /// re-auth marking. Empty on a record written by an earlier release.
    #[serde(default)]
    pub generation: String,
}

/// A fresh [`ConnectionRecord::generation`].
pub fn new_generation() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// The connection a connect flow started from; its callback writes only
/// over that same connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ConnectBase {
    /// No connection had the name when the flow started.
    Absent,
    /// The stored connection's generation and `updated_at` when the flow
    /// started. `updated_at` is compared only when `generation` is empty.
    Generation {
        generation: String,
        updated_at: DateTime<Utc>,
    },
}

impl ConnectBase {
    /// The base for the connection a flow starts from (`None` = absent).
    pub fn of(current: Option<&ConnectionRecord>) -> Self {
        match current {
            None => ConnectBase::Absent,
            Some(c) => ConnectBase::Generation {
                generation: c.generation.clone(),
                updated_at: c.updated_at,
            },
        }
    }

    /// Whether `current` is still the connection this base names.
    pub fn matches(&self, current: Option<&ConnectionRecord>) -> bool {
        match (self, current) {
            (ConnectBase::Absent, None) => true,
            (
                ConnectBase::Generation {
                    generation,
                    updated_at,
                },
                Some(c),
            ) => {
                c.generation == *generation
                    && (!generation.is_empty() || c.updated_at == *updated_at)
            }
            _ => false,
        }
    }
}

/// A pending hosted-OAuth connect flow. Single-use: taking it deletes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConnectSession {
    /// The OAuth `state` parameter — the session's key and its credential.
    pub state: String,
    pub tenant: String,
    pub provider: String,
    pub connection: String,
    /// Where the browser goes when the flow finishes.
    pub redirect: String,
    /// The sealed PKCE code verifier.
    pub sealed_verifier: String,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    /// The connection the flow started from. `None` on a session stored by
    /// an earlier release.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<ConnectBase>,
    /// The tenant's `created_at` when the flow started, so a tenant deleted
    /// and created again under the same id is not written to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant_created_at: Option<DateTime<Utc>>,
}

/// One state key a tenant run used, with the (possibly sealed) store spec
/// needed to delete it later. `spec` is `None` when the server had no way to
/// store the spec safely; deleting the tenant then reports the key instead of
/// deleting it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantStateRef {
    pub tenant: String,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec: Option<String>,
    /// Which state store holds the key: a digest of its spec without
    /// credentials. One key used in two stores (a migrated store) is
    /// recorded once per store (#1168 R267). `None` on entries written by an
    /// earlier release.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store: Option<String>,
}

impl TenantStateRef {
    /// The ledger's identity for this entry: the key, per store.
    pub fn ledger_key(&self) -> String {
        match &self.store {
            Some(store) => format!("{}\u{1f}{store}", self.key),
            None => self.key.clone(),
        }
    }
}

/// Which tenants a fan-out or a scheduled trigger targets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(untagged)]
pub enum TenantSelector {
    /// `"all"` — every tenant that is not suspended.
    All(String),
    /// Named tenants.
    Named(Vec<String>),
}

impl TenantSelector {
    /// Validate the selector's shape.
    pub fn validate(&self) -> Result<(), String> {
        match self {
            TenantSelector::All(s) if s == "all" => Ok(()),
            TenantSelector::All(s) => Err(format!(
                "tenants must be \"all\" or a list of tenant ids (got \"{s}\")"
            )),
            TenantSelector::Named(ids) if ids.is_empty() => {
                Err("tenants must name at least one tenant".into())
            }
            TenantSelector::Named(ids) => {
                let mut seen = std::collections::HashSet::new();
                ids.iter().try_for_each(|id| {
                    validate_tenant_id(id)?;
                    if seen.insert(id.as_str()) {
                        Ok(())
                    } else {
                        Err(format!("tenant '{id}' is listed more than once"))
                    }
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tenant_listed_twice_is_refused() {
        let dup: TenantSelector =
            serde_json::from_value(serde_json::json!(["acme", "beta", "acme"])).unwrap();
        let err = dup.validate().unwrap_err();
        assert!(err.contains("'acme' is listed more than once"), "{err}");
    }

    #[test]
    fn selector_shapes_validate() {
        let all: TenantSelector = serde_json::from_value(serde_json::json!("all")).unwrap();
        assert!(all.validate().is_ok());
        let named: TenantSelector = serde_json::from_value(serde_json::json!(["a", "b"])).unwrap();
        assert!(named.validate().is_ok());
        assert!(
            TenantSelector::All("every".into())
                .validate()
                .unwrap_err()
                .contains("\"all\"")
        );
        assert!(
            TenantSelector::Named(vec![])
                .validate()
                .unwrap_err()
                .contains("at least one")
        );
        assert!(
            TenantSelector::Named(vec!["Bad".into()])
                .validate()
                .is_err()
        );
    }

    #[test]
    fn tenant_ids_are_slugs() {
        assert!(validate_tenant_id("acme").is_ok());
        assert!(validate_tenant_id("acme-co_2").is_ok());
        assert!(validate_tenant_id("9lives").is_ok());
        assert!(validate_tenant_id(&"a".repeat(MAX_TENANT_ID_LEN)).is_ok());
        assert!(
            validate_tenant_id(&"a".repeat(MAX_TENANT_ID_LEN + 1))
                .unwrap_err()
                .contains("longer than")
        );
        assert!(validate_tenant_id("").unwrap_err().contains("empty"));
        assert!(validate_tenant_id("-x").unwrap_err().contains("start with"));
        assert!(
            validate_tenant_id("Acme")
                .unwrap_err()
                .contains("start with")
        );
        assert!(validate_tenant_id("a.b").unwrap_err().contains("'.'"));
        assert!(
            validate_connection_name("a/b")
                .unwrap_err()
                .starts_with("connection name")
        );
    }

    #[test]
    fn limits_validate_and_become_a_budget() {
        assert!(TenantLimits::default().validate().is_ok());
        assert_eq!(TenantLimits::default().budget(), None);
        for (limits, field) in [
            (
                TenantLimits {
                    max_concurrent_runs: Some(0),
                    ..Default::default()
                },
                "max_concurrent_runs",
            ),
            (
                TenantLimits {
                    max_records_per_run: Some(0),
                    ..Default::default()
                },
                "max_records_per_run",
            ),
            (
                TenantLimits {
                    max_bytes_per_run: Some(0),
                    ..Default::default()
                },
                "max_bytes_per_run",
            ),
            (
                TenantLimits {
                    max_duration_secs: Some(0),
                    ..Default::default()
                },
                "max_duration_secs",
            ),
            (
                TenantLimits {
                    max_schedules: Some(0),
                    ..Default::default()
                },
                "max_schedules",
            ),
        ] {
            assert!(limits.validate().unwrap_err().contains(field));
        }
        let only_concurrency = TenantLimits {
            max_concurrent_runs: Some(2),
            ..Default::default()
        };
        assert_eq!(only_concurrency.budget(), None);
        let b = TenantLimits {
            max_records_per_run: Some(10),
            max_bytes_per_run: Some(20),
            max_duration_secs: Some(30),
            ..Default::default()
        }
        .budget()
        .unwrap();
        assert_eq!(
            (b.max_records, b.max_bytes, b.max_duration_secs),
            (Some(10), Some(20), Some(30))
        );
        assert!(b.allowed_sinks.is_empty());
    }

    #[test]
    fn connection_status_strings() {
        assert_eq!(ConnectionStatus::Active.as_str(), "active");
        assert_eq!(ConnectionStatus::NeedsReauth.as_str(), "needs_reauth");
        assert_eq!(ConnectionStatus::default(), ConnectionStatus::Active);
        assert_eq!(
            serde_json::to_value(ConnectionStatus::NeedsReauth).unwrap(),
            "needs_reauth"
        );
    }

    fn connection(generation: &str, updated_at: DateTime<Utc>) -> ConnectionRecord {
        ConnectionRecord {
            tenant: "acme".into(),
            name: "crm".into(),
            provider_type: "static".into(),
            connect_provider: None,
            sealed: "x".into(),
            status: ConnectionStatus::Active,
            reauth_reason: None,
            created_at: updated_at,
            updated_at,
            updated_by: "t".into(),
            generation: generation.into(),
        }
    }

    #[test]
    fn a_connect_base_matches_only_the_connection_it_names() {
        let t0 = Utc::now();
        let t1 = t0 + chrono::Duration::seconds(1);
        let absent = ConnectBase::of(None);
        assert_eq!(absent, ConnectBase::Absent);
        assert!(absent.matches(None));
        assert!(!absent.matches(Some(&connection("g1", t0))));

        let g1 = ConnectBase::of(Some(&connection("g1", t0)));
        assert!(
            g1.matches(Some(&connection("g1", t1))),
            "a token rotation keeps it"
        );
        assert!(!g1.matches(Some(&connection("g2", t0))), "replaced");
        assert!(!g1.matches(None), "deleted");

        let legacy = ConnectBase::of(Some(&connection("", t0)));
        assert!(legacy.matches(Some(&connection("", t0))));
        assert!(
            !legacy.matches(Some(&connection("", t1))),
            "rewritten since"
        );
        assert!(
            !legacy.matches(Some(&connection("g3", t0))),
            "replaced by a newer release"
        );

        let back: ConnectBase = serde_json::from_value(serde_json::to_value(&g1).unwrap()).unwrap();
        assert_eq!(back, g1);
        assert_eq!(new_generation().len(), 32);
        assert_ne!(new_generation(), new_generation());
    }

    #[test]
    fn records_from_an_earlier_release_read_with_empty_fence_fields() {
        let t0 = Utc::now();
        let mut old = serde_json::to_value(connection("g", t0)).unwrap();
        old.as_object_mut().unwrap().remove("generation");
        let rec: ConnectionRecord = serde_json::from_value(old).unwrap();
        assert_eq!(rec.generation, "");
        let session: ConnectSession = serde_json::from_value(serde_json::json!({
            "state": "s", "tenant": "acme", "provider": "crm", "connection": "crm",
            "redirect": "https://app.example", "sealed_verifier": "v", "created_by": "op",
            "created_at": t0, "expires_at": t0,
        }))
        .unwrap();
        assert_eq!(session.base, None);
        assert_eq!(session.tenant_created_at, None);
    }
}
