//! Who an operation runs for, and how far its config is trusted.

/// Where an operation's config came from, which decides how it is screened
/// when it is loaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// A CLI command on the operator's machine: the operator's own files.
    Local,
    /// The server's operator or an admin wrote it (a registered template), or
    /// it was already admitted once (a stored run re-loaded on claim).
    Trusted,
    /// The request carried it. Subprocess connectors run only when the server
    /// allows them.
    Caller { allow_subprocess: bool },
    /// A file the server reads (the triggers file): trusted, and its SQL
    /// connectors keep host access.
    ServerFile,
}

/// The identity an operation runs as: who (for the audit log), for which
/// tenant (its scope, limits and state namespace), and from which [`Origin`].
#[derive(Debug, Clone)]
pub struct Principal {
    identity: String,
    tenant: Option<String>,
    origin: Origin,
    caller_body: bool,
    /// Hosts the operator wrote literally into the stored template body of a
    /// tenant's run: reachable by that run although private (#1194 review).
    /// `None`: a stored run that never recorded them (see
    /// [`crate::serve::history::RunRecord::operator_hosts`]).
    operator_hosts: Option<Vec<String>>,
    #[cfg(feature = "serve")]
    actor: Option<crate::serve::rbac::AuthContext>,
}

impl Principal {
    /// The operator running a CLI command.
    pub fn local() -> Self {
        Self {
            identity: "local".to_string(),
            tenant: None,
            origin: Origin::Local,
            caller_body: false,
            operator_hosts: Some(Vec::new()),
            #[cfg(feature = "serve")]
            actor: None,
        }
    }

    /// Who the operation is attributed to.
    pub fn identity(&self) -> &str {
        &self.identity
    }

    /// The tenant the operation runs for, if any.
    pub fn tenant(&self) -> Option<&str> {
        self.tenant.as_deref()
    }

    /// How the operation's config is screened when it is loaded.
    pub fn origin(&self) -> Origin {
        self.origin
    }

    /// Whether the config came from a caller, so its HTTP clients run under
    /// the caller reference policy (#881) — also when an already admitted
    /// body is re-loaded as [`Origin::Trusted`].
    pub fn caller_body(&self) -> bool {
        self.caller_body
    }

    /// Whether the body is the server operator's (a template, the triggers
    /// file, a run admitted from one) rather than a caller's or a local
    /// command's.
    pub fn operator_body(&self) -> bool {
        !self.caller_body && matches!(self.origin, Origin::Trusted | Origin::ServerFile)
    }

    /// The reference policy the operation's runtime HTTP clients check their
    /// requests and redirects against: the caller policy for a body a caller
    /// supplied; for a tenant's run on an operator's body, the tenant's
    /// private-network refusal; none otherwise.
    #[cfg(feature = "serve")]
    pub fn reference_policy(
        &self,
    ) -> Option<std::sync::Arc<faucet_core::resolve::ReferencePolicy>> {
        self.reference_policy_under(&crate::serve::references::installed())
    }

    /// [`reference_policy`](Self::reference_policy) built from `refs`, the
    /// server's own configured policy, rather than the process-wide one.
    #[cfg(feature = "serve")]
    pub fn reference_policy_under(
        &self,
        refs: &crate::serve::references::ServeReferencePolicy,
    ) -> Option<std::sync::Arc<faucet_core::resolve::ReferencePolicy>> {
        scoped_policy(
            refs,
            self.caller_body,
            matches!(self.origin, Origin::ServerFile),
            self.tenant.as_deref(),
            self.operator_hosts.as_deref(),
        )
    }

    /// The hosts the operator wrote into the stored template body of this
    /// tenant run ([`crate::serve::load::operator_written_hosts`]); `None`
    /// for a stored run that never recorded them.
    pub fn operator_hosts(&self) -> Option<&[String]> {
        self.operator_hosts.as_deref()
    }

    /// No runtime reference policy outside `faucet serve`.
    #[cfg(not(feature = "serve"))]
    pub fn reference_policy(
        &self,
    ) -> Option<std::sync::Arc<faucet_core::resolve::ReferencePolicy>> {
        None
    }
}

/// The runtime reference policy of a run: the caller policy for a body a
/// caller supplied; for a tenant's run on an operator's body, the tenant's
/// private-network refusal (a body the operator's own file supplied has host
/// access by design); none otherwise.
#[cfg(feature = "serve")]
fn scoped_policy(
    refs: &crate::serve::references::ServeReferencePolicy,
    caller_body: bool,
    server_file: bool,
    tenant: Option<&str>,
    operator_hosts: Option<&[String]>,
) -> Option<std::sync::Arc<faucet_core::resolve::ReferencePolicy>> {
    if caller_body {
        return Some(std::sync::Arc::new(refs.for_origin(
            crate::serve::load::BodyOrigin::Caller {
                allow_subprocess: false,
            },
            tenant,
        )));
    }
    if server_file {
        return None;
    }
    // A record without the list (an older release stored it) keeps the
    // behaviour it was admitted under; an empty list confines the run.
    tenant
        .zip(operator_hosts)
        .map(|(_, hosts)| std::sync::Arc::new(refs.tenant_runtime_with(hosts)))
}

/// The runtime reference policy a stored run executes under
/// ([`Principal::stored`]), for work done for it outside the run: a
/// `log_export_failed` notification shipped by another instance.
#[cfg(feature = "serve")]
pub fn record_reference_policy(
    rec: &crate::serve::history::RunRecord,
) -> Option<std::sync::Arc<faucet_core::resolve::ReferencePolicy>> {
    scoped_policy(
        &crate::serve::references::installed(),
        rec.caller_config,
        rec.host_access,
        rec.tenant.as_deref(),
        rec.operator_hosts.as_deref(),
    )
}

#[cfg(feature = "serve")]
impl Principal {
    /// A request's principal: `actor`, for its own tenant, with a body of
    /// `origin`.
    pub fn new(actor: crate::serve::rbac::AuthContext, origin: Origin) -> Self {
        Self {
            identity: actor.principal.clone(),
            tenant: actor.tenant.clone(),
            origin,
            caller_body: matches!(origin, Origin::Caller { .. }),
            operator_hosts: Some(Vec::new()),
            actor: Some(actor),
        }
    }

    /// `actor` with a config the request carried.
    pub fn caller(
        state: &crate::serve::state::ServerState,
        actor: crate::serve::rbac::AuthContext,
    ) -> Self {
        Self::new(actor, Origin::from(state.caller_origin()))
    }

    /// `actor` with a body the server's operator wrote (a template) when
    /// `trusted`, else one the request carried.
    pub fn for_body(
        state: &crate::serve::state::ServerState,
        actor: crate::serve::rbac::AuthContext,
        trusted: bool,
    ) -> Self {
        Self::new(actor, Origin::from(state.origin(trusted)))
    }

    /// The principal a stored run re-executes as: its own tenant and the
    /// origin it was submitted with, so a caller's body is screened and runs
    /// under the caller reference policy wherever it is re-loaded.
    pub fn stored(
        state: &crate::serve::state::ServerState,
        actor: crate::serve::rbac::AuthContext,
        rec: &crate::serve::history::RunRecord,
    ) -> Self {
        let origin = Origin::from(crate::serve::runner::stored_origin(state, rec));
        let mut p = Self::new(actor, origin);
        p.tenant = rec.tenant.clone();
        p.caller_body = rec.caller_config;
        p.operator_hosts = rec.operator_hosts.clone();
        p
    }

    /// Run for `tenant` instead of the actor's own (an unscoped admin acting
    /// on a tenant's behalf). The audit identity stays the actor's.
    pub fn on_behalf_of(mut self, tenant: Option<String>) -> Self {
        if tenant.is_some() {
            self.tenant = tenant;
        }
        self
    }

    /// This principal's tenant run may reach `hosts` although they are private:
    /// the hosts the operator wrote into the template body it runs.
    #[must_use]
    pub fn with_operator_hosts(mut self, hosts: Vec<String>) -> Self {
        self.operator_hosts = Some(hosts);
        self
    }

    /// The identity audit records and RBAC checks see.
    pub fn actor(&self) -> crate::serve::rbac::AuthContext {
        self.actor
            .clone()
            .unwrap_or_else(|| crate::serve::rbac::AuthContext::system(&self.identity))
    }

    /// How the loader screens this principal's body.
    pub fn body_origin(&self) -> crate::serve::load::BodyOrigin {
        use crate::serve::load::BodyOrigin;
        match self.origin {
            Origin::Trusted => BodyOrigin::Trusted,
            Origin::Caller { allow_subprocess } => BodyOrigin::Caller { allow_subprocess },
            Origin::Local | Origin::ServerFile => BodyOrigin::ServerFile,
        }
    }
}

#[cfg(feature = "serve")]
impl From<crate::serve::load::BodyOrigin> for Origin {
    fn from(o: crate::serve::load::BodyOrigin) -> Self {
        use crate::serve::load::BodyOrigin;
        match o {
            BodyOrigin::Trusted => Origin::Trusted,
            BodyOrigin::Caller { allow_subprocess } => Origin::Caller { allow_subprocess },
            BodyOrigin::ServerFile => Origin::ServerFile,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_local_principal_is_trusted_and_unscoped() {
        let p = Principal::local();
        assert_eq!(p.identity(), "local");
        assert_eq!(p.tenant(), None);
        assert_eq!(p.origin(), Origin::Local);
        assert!(!p.caller_body());
        assert!(p.reference_policy().is_none());
    }

    #[cfg(feature = "serve")]
    #[test]
    fn a_caller_principal_carries_the_reference_policy_and_its_tenant() {
        use crate::serve::load::BodyOrigin;
        let mut actor = crate::serve::rbac::AuthContext::system("t");
        actor.tenant = Some("acme".into());
        let p = Principal::new(
            actor,
            Origin::Caller {
                allow_subprocess: false,
            },
        );
        assert_eq!(p.tenant(), Some("acme"));
        assert!(p.caller_body());
        assert!(p.reference_policy().is_some());
        assert_eq!(
            p.body_origin(),
            BodyOrigin::Caller {
                allow_subprocess: false
            }
        );
        let other = p.clone().on_behalf_of(None);
        assert_eq!(other.tenant(), Some("acme"));
        let other = p.on_behalf_of(Some("beta".into()));
        assert_eq!(other.tenant(), Some("beta"));
        assert_eq!(other.actor().tenant.as_deref(), Some("acme"));
    }

    #[cfg(feature = "serve")]
    #[test]
    fn origins_map_both_ways() {
        use crate::serve::load::BodyOrigin;
        for o in [
            BodyOrigin::Trusted,
            BodyOrigin::ServerFile,
            BodyOrigin::Caller {
                allow_subprocess: true,
            },
        ] {
            let p = Principal::new(
                crate::serve::rbac::AuthContext::system("t"),
                Origin::from(o),
            );
            assert_eq!(p.body_origin(), o);
        }
        let local = Principal::local();
        assert_eq!(local.body_origin(), BodyOrigin::ServerFile);
        assert_eq!(local.actor().principal, "system:local");
    }

    #[cfg(feature = "serve")]
    #[test]
    fn a_stored_run_reloads_with_the_origin_it_was_submitted_with() {
        let state = crate::serve::test_support::test_state();
        let mut rec = crate::serve::history::RunRecord::queued(
            "r".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        rec.tenant = Some("acme".into());
        rec.caller_config = true;
        let runtime = crate::serve::rbac::AuthContext::runtime;
        let p = Principal::stored(&state, runtime(), &rec);
        assert!(
            matches!(p.origin(), Origin::Caller { .. }),
            "{:?}",
            p.origin()
        );
        assert_eq!(p.tenant(), Some("acme"));
        assert!(p.reference_policy().is_some());
        rec.caller_config = false;
        let p = Principal::stored(&state, runtime(), &rec);
        assert_eq!(p.origin(), Origin::Trusted);
        // A record that never stored the operator's host list (stored before
        // the field existed) runs unconfined, as it was admitted (R2S2).
        assert!(p.reference_policy().is_none());
        // PR #1194 review: a tenant's run on an operator's body, with the
        // list stored, runs under the tenant's private-network refusal.
        rec.operator_hosts = Some(Vec::new());
        let p = Principal::stored(&state, runtime(), &rec);
        let policy = p.reference_policy().expect("a tenant run is scoped");
        assert!(policy.refuses_local_hosts());
        assert!(policy.check_url("http://127.0.0.1:9/x").is_err());
        assert!(policy.check_url("https://api.example.com/x").is_ok());
        rec.tenant = None;
        let p = Principal::stored(&state, runtime(), &rec);
        assert!(
            p.reference_policy().is_none(),
            "no tenant, no operator scope"
        );
        rec.tenant = Some("acme".into());
        rec.host_access = true;
        let p = Principal::stored(&state, runtime(), &rec);
        assert_eq!(p.origin(), Origin::ServerFile);
        assert!(p.reference_policy().is_none());
    }

    /// #1194 review (S3): a tenant's run of an operator's template reaches the
    /// private hosts the operator wrote into the template, and no other; a
    /// record keeps the list for a claim on a peer and for work done for the
    /// run outside it; a run of the operator's own file is never confined.
    #[cfg(feature = "serve")]
    #[test]
    fn a_tenant_run_may_reach_only_the_private_hosts_the_operator_wrote() {
        let mut actor = crate::serve::rbac::AuthContext::system("t");
        actor.tenant = Some("acme".into());
        let p = Principal::new(actor, Origin::Trusted)
            .with_operator_hosts(vec!["billing.internal".into(), "10.9.9.9".into()]);
        assert!(p.operator_body());
        let policy = p.reference_policy().expect("a tenant run is confined");
        assert!(policy.check_url("http://billing.internal/x").is_ok());
        assert!(policy.check_url("http://10.9.9.9:8080/x").is_ok());
        assert!(policy.check_url("http://10.9.9.10/x").is_err());
        assert!(policy.check_url("http://localhost/x").is_err());
        assert!(policy.check_url("https://api.example.com/x").is_ok());
        assert!(policy.check_url("http://169.254.169.254/").is_err());

        let state = crate::serve::test_support::test_state();
        let mut rec = crate::serve::history::RunRecord::queued(
            "r".into(),
            None,
            Default::default(),
            None,
            chrono::Utc::now(),
        );
        rec.tenant = Some("acme".into());
        rec.operator_hosts = Some(vec!["billing.internal".into()]);
        let stored = Principal::stored(&state, crate::serve::rbac::AuthContext::runtime(), &rec);
        assert_eq!(
            stored.operator_hosts(),
            Some(&["billing.internal".to_string()][..])
        );
        let policy = stored.reference_policy().unwrap();
        assert!(policy.check_url("http://billing.internal/x").is_ok());
        assert!(policy.check_url("http://10.9.9.9/x").is_err());
        let outside = record_reference_policy(&rec).unwrap();
        assert!(outside.check_url("http://billing.internal/x").is_ok());
        assert!(outside.check_url("http://10.9.9.9/x").is_err());
        rec.host_access = true;
        assert!(record_reference_policy(&rec).is_none());
        rec.host_access = false;

        // PR #1194 round 2 (R2S2): a record an older release stored has no
        // list, and runs as it did then: not confined to an empty one. A
        // stored empty list does confine.
        rec.operator_hosts = None;
        assert!(record_reference_policy(&rec).is_none());
        let old = Principal::stored(&state, crate::serve::rbac::AuthContext::runtime(), &rec);
        assert!(old.operator_hosts().is_none() && old.reference_policy().is_none());
        rec.operator_hosts = Some(Vec::new());
        let policy = record_reference_policy(&rec).unwrap();
        assert!(policy.check_url("http://10.9.9.9/x").is_err());
    }

    /// The operator's own body keeps the server's identity even when the run
    /// is confined to a tenant's network (the tenant policy is `open()` plus a
    /// private-network refusal, and `with_reference_policy` grants host
    /// credentials as the policy allows).
    #[cfg(feature = "serve")]
    #[tokio::test]
    async fn a_confined_tenant_run_of_an_operator_body_keeps_host_credentials() {
        let mut actor = crate::serve::rbac::AuthContext::system("t");
        actor.tenant = Some("acme".into());
        let p = Principal::new(actor.clone(), Origin::Trusted);
        let seen = crate::runtime::under(&p, async {
            faucet_core::resolve::host_credentials_allowed()
        })
        .await;
        assert!(seen, "an operator's template keeps the server identity");
        let caller = Principal::new(
            actor,
            Origin::Caller {
                allow_subprocess: false,
            },
        );
        let seen = crate::runtime::under(&caller, async {
            faucet_core::resolve::host_credentials_allowed()
        })
        .await;
        assert!(!seen);
    }
}
