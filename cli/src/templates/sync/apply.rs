//! Execute a [`SyncPlan`] against the registry through the ordinary
//! `register` / `launch` / `set_deprecated` verbs, so every pulled template
//! passes the same structural validation a `faucet template register` would
//! and lands in the same append-only launch log.
//!
//! Per-template failures are collected, not propagated: one template that
//! fails validation must not stop the rest of the origin from syncing.

use serde::Serialize;

use super::plan::{SyncAction, SyncPlan};
use crate::error::CliResult;
use crate::serve::history::templates::VersionSelector;
use crate::templates::{RegisterRequest, TemplateStore};

/// A version appended by the sync.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Registered {
    pub id: String,
    pub version: u32,
    pub launched: bool,
}

/// A test-bundle run a sync recorded on a version it registered (#856).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Tested {
    pub id: String,
    pub version: u32,
    pub passed: bool,
    pub cases: usize,
    pub failed_cases: usize,
}

/// A per-template failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Failure {
    pub id: String,
    pub error: String,
}

/// What an applied plan did.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct ApplyOutcome {
    pub registered: Vec<Registered>,
    /// Launches planned on their own (not the launch folded into a register).
    pub launched: Vec<Registered>,
    pub revived: Vec<String>,
    pub deprecated: Vec<String>,
    /// Versions retired because the catalog deprecated them (#697).
    pub deprecated_versions: Vec<Registered>,
    /// Versions given sidecar channels that were not set (#1168 R236).
    #[serde(default)]
    pub promoted: Vec<Registered>,
    /// Versions whose catalog retirement was lifted upstream (#1168 R237).
    #[serde(default)]
    pub revived_versions: Vec<Registered>,
    pub unchanged: usize,
    pub orphaned: Vec<String>,
    pub skipped: Vec<(String, String)>,
    pub failed: Vec<Failure>,
    /// Bundles run on newly registered versions.
    pub tested: Vec<Tested>,
}

impl ApplyOutcome {
    /// Registry mutations performed.
    pub fn mutations(&self) -> usize {
        self.registered.len()
            + self.launched.len()
            + self.revived.len()
            + self.deprecated.len()
            + self.deprecated_versions.len()
            + self.promoted.len()
            + self.revived_versions.len()
    }
}

/// The newest registered version of `id`, when its body hashes like `body`.
async fn newest_with_body(store: &TemplateStore, id: &str, body: &str) -> CliResult<Option<u32>> {
    let Some(rec) = store
        .template_get(id, None)
        .await
        .map_err(|e| crate::templates::store::registry_err("template registry read", e))?
    else {
        return Ok(None);
    };
    let same = super::plan::stored_body_hash(&rec.body).ok() == super::plan::body_hash(body).ok();
    Ok(same.then_some(rec.version))
}

async fn run_action(
    store: &TemplateStore,
    origin: &str,
    actor: &str,
    action: SyncAction,
    out: &mut ApplyOutcome,
) -> CliResult<()> {
    match action {
        SyncAction::Register {
            id,
            body,
            format,
            description,
            launch,
            tags,
            ..
        } => {
            // Another pull (a cluster peer, or an HTTP sync racing the interval
            // one) may have registered this body since the plan was made:
            // registering it again would leave `previous` pointing at the same
            // config and make a rollback a no-op.
            if let Some(version) = newest_with_body(store, &id, &body).await? {
                out.unchanged += 1;
                tracing::debug!(template = %id, version, "body already registered by a concurrent pull");
                return Ok(());
            }
            let mut r = crate::templates::register_staged(
                store,
                RegisterRequest {
                    id: Some(id.clone()),
                    body,
                    format,
                    description,
                    tags: Vec::new(),
                    launch: false,
                    created_by: Some(actor.to_string()),
                },
            )
            .await?;
            let after = r.after.take();
            let version = r.record.version;
            if let Some(t) = &r.tests {
                out.tested.push(Tested {
                    id: id.clone(),
                    version,
                    passed: t.passed,
                    cases: t.cases.len(),
                    failed_cases: t.cases.iter().filter(|c| !c.passed).count(),
                });
            }
            out.registered.push(Registered {
                id: id.clone(),
                version,
                launched: false,
            });
            if let Some(e) = after {
                return Err(e);
            }
            // Channels and the launch need a passing version; a refusal leaves
            // the version registered and inert, and the failure names why.
            for tag in tags {
                crate::templates::store::promote_by(
                    store,
                    &id,
                    tag,
                    VersionSelector::Pinned(version),
                    Some(actor),
                )
                .await?;
            }
            if launch {
                crate::templates::launch(store, &id, VersionSelector::Pinned(version), Some(actor))
                    .await?;
                if let Some(last) = out.registered.last_mut() {
                    last.launched = true;
                }
            }
        }
        SyncAction::Launch { id, version } => {
            crate::templates::launch(store, &id, VersionSelector::Pinned(version), Some(actor))
                .await?;
            out.launched.push(Registered {
                id,
                version,
                launched: true,
            });
        }
        SyncAction::Revive { id } => {
            crate::templates::set_deprecated(store, &id, None, Some(actor), false).await?;
            out.revived.push(id);
        }
        SyncAction::Promote { id, version, tags } => {
            for tag in tags {
                crate::templates::store::promote_by(
                    store,
                    &id,
                    tag,
                    VersionSelector::Pinned(version),
                    Some(actor),
                )
                .await?;
            }
            out.promoted.push(Registered {
                id,
                version,
                launched: false,
            });
        }
        SyncAction::ReviveVersion { id, version } => {
            crate::templates::set_version_deprecated(store, &id, version, None, Some(actor), false)
                .await?;
            out.revived_versions.push(Registered {
                id,
                version,
                launched: false,
            });
        }
        SyncAction::Deprecate { id } => {
            crate::templates::set_deprecated(
                store,
                &id,
                Some(super::plan::removed_reason(origin)),
                Some(actor),
                true,
            )
            .await?;
            out.deprecated.push(id);
        }
        SyncAction::DeprecateVersion {
            id,
            version,
            reason,
        } => {
            // The catalog retired the version; recorded as the origin's
            // (`sync:<origin>`) whoever triggered the pull, so a later pull can
            // tell it from a person's retirement and lift it when the catalog
            // does (#1168 R237). The audit log keeps who triggered the pull.
            crate::templates::set_version_deprecated(
                store,
                &id,
                version,
                Some(reason),
                Some(&super::sync_actor(origin)),
                true,
            )
            .await?;
            out.deprecated_versions.push(Registered {
                id,
                version,
                launched: false,
            });
        }
        SyncAction::Unchanged { .. } => out.unchanged += 1,
        SyncAction::Orphaned { id } => out.orphaned.push(id),
        SyncAction::Skipped { name, reason } => out.skipped.push((name, reason)),
    }
    Ok(())
}

fn action_id(a: &SyncAction) -> String {
    match a {
        SyncAction::Register { id, .. }
        | SyncAction::Launch { id, .. }
        | SyncAction::Revive { id }
        | SyncAction::Promote { id, .. }
        | SyncAction::ReviveVersion { id, .. }
        | SyncAction::Unchanged { id, .. }
        | SyncAction::Orphaned { id }
        | SyncAction::Deprecate { id }
        | SyncAction::DeprecateVersion { id, .. } => id.clone(),
        SyncAction::Skipped { name, .. } => name.clone(),
    }
}

/// Apply every action in order. `actor` is recorded as `created_by` /
/// `launched_by` / `deprecated_by` (`sync:<origin>` from a pull; the
/// principal's name when a person triggers the sync over HTTP).
/// Every registered version that carries a `tests:` block has its bundle run
/// and recorded; channels and launches need a `passing` version (#856).
pub async fn apply(store: &TemplateStore, plan: SyncPlan, actor: &str) -> ApplyOutcome {
    apply_while_held(
        store,
        plan,
        actor,
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
}

/// [`apply`], stopping before the next action once `lost` is cancelled: the
/// pull's cluster lease was taken over, so a peer may be applying the same
/// origin (#1168 R238). The actions not applied are reported as failures.
pub async fn apply_while_held(
    store: &TemplateStore,
    plan: SyncPlan,
    actor: &str,
    lost: &tokio_util::sync::CancellationToken,
) -> ApplyOutcome {
    let mut out = ApplyOutcome::default();
    for action in plan.actions {
        let id = action_id(&action);
        if lost.is_cancelled() && action.is_mutation() {
            out.failed.push(Failure {
                id,
                error: format!(
                    "the template-sync lease for origin '{}' was lost; not applied",
                    plan.origin
                ),
            });
            continue;
        }
        if let Err(e) = run_action(store, &plan.origin, actor, action, &mut out).await {
            tracing::warn!(origin = %plan.origin, template = %id, error = %e, "template sync action failed");
            out.failed.push(Failure {
                id,
                error: e.to_string(),
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::history::memory::MemoryHistory;
    use crate::serve::history::templates::{TemplateStatus, VersionChannel};
    use crate::serve::load::ConfigFormat;
    use std::sync::Arc;
    use std::time::Duration;

    const BODY: &str = "version: 1\nname: t\npipeline:\n  source: {type: rest, config: {base_url: \"https://x\", path: /e}}\n  sink: {type: stdout, config: {}}\ntests:\n  suite:\n    auto: { defaults_baseline: true }\n";

    fn store() -> TemplateStore {
        Arc::new(MemoryHistory::new(Duration::from_secs(60)))
    }

    fn register(id: &str, launch: bool, tags: Vec<VersionChannel>) -> SyncAction {
        SyncAction::Register {
            id: id.into(),
            body: BODY.into(),
            format: ConfigFormat::Yaml,
            description: Some("from sync".into()),
            launch,
            tags,
            replaces: None,
        }
    }

    /// Two pulls planned against the same snapshot register the body once
    /// (#789 CLI-111).
    #[tokio::test]
    async fn a_body_a_concurrent_pull_registered_is_not_registered_again() {
        let s = store();
        let plan = |origin: &str| SyncPlan {
            origin: origin.into(),
            actions: vec![register("a", true, vec![])],
        };
        let first = apply(&s, plan("o"), "sync:o").await;
        assert_eq!(first.registered.len(), 1);
        let second = apply(&s, plan("o"), "sync:o").await;
        assert!(second.failed.is_empty(), "{:?}", second.failed);
        assert!(second.registered.is_empty());
        assert_eq!(second.unchanged, 1);
        let state = crate::templates::template_state(&s, "a").await.unwrap();
        assert_eq!(state.versions, vec![1]);
    }

    #[tokio::test]
    async fn register_launch_deprecate_revive_round_trip() {
        let s = store();
        let plan = SyncPlan {
            origin: "o".into(),
            actions: vec![
                register("a", false, vec![VersionChannel::parse("dev").unwrap()]),
                register("b", true, vec![]),
                SyncAction::Unchanged {
                    id: "z".into(),
                    version: 1,
                },
                SyncAction::Orphaned {
                    id: "orphan".into(),
                },
                SyncAction::Skipped {
                    name: "junk".into(),
                    reason: "bad".into(),
                },
            ],
        };
        let out = apply(&s, plan, "sync:o").await;
        assert!(out.failed.is_empty(), "{:?}", out.failed);
        assert_eq!(out.registered.len(), 2);
        assert_eq!(out.unchanged, 1);
        assert_eq!(out.orphaned, vec!["orphan"]);
        assert_eq!(out.skipped, vec![("junk".to_string(), "bad".to_string())]);
        assert_eq!(out.mutations(), 2);

        let a = crate::templates::template_state(&s, "a").await.unwrap();
        assert_eq!(
            a.status,
            TemplateStatus::Draft,
            "launch: false stays a draft"
        );
        assert_eq!(a.tags.get("dev"), Some(&1));
        let b = crate::templates::template_state(&s, "b").await.unwrap();
        assert_eq!(b.status, TemplateStatus::Launched);
        assert_eq!(b.stable, Some(1));
        let rec = s.template_get("a", Some(1)).await.unwrap().unwrap();
        assert_eq!(rec.created_by.as_deref(), Some("sync:o"));
        assert_eq!(rec.description.as_deref(), Some("from sync"));

        // Launch a draft, deprecate the other, then revive it.
        let plan = SyncPlan {
            origin: "o".into(),
            actions: vec![
                SyncAction::Launch {
                    id: "a".into(),
                    version: 1,
                },
                SyncAction::Deprecate { id: "b".into() },
            ],
        };
        let out = apply(&s, plan, "sync:o").await;
        assert!(out.failed.is_empty(), "{:?}", out.failed);
        assert_eq!(out.launched[0].version, 1);
        assert_eq!(out.deprecated, vec!["b"]);
        let a = crate::templates::template_state(&s, "a").await.unwrap();
        assert_eq!(a.stable, Some(1));
        let b = crate::templates::template_state(&s, "b").await.unwrap();
        assert_eq!(b.status, TemplateStatus::Deprecated);

        let out = apply(
            &s,
            SyncPlan {
                origin: "o".into(),
                actions: vec![SyncAction::Revive { id: "b".into() }],
            },
            "sync:o",
        )
        .await;
        assert_eq!(out.revived, vec!["b"]);
        let b = crate::templates::template_state(&s, "b").await.unwrap();
        assert_eq!(b.status, TemplateStatus::Launched);

        // #697: a catalog-retired version is retired here, attributed to sync.
        let out = apply(
            &s,
            SyncPlan {
                origin: "o".into(),
                actions: vec![SyncAction::DeprecateVersion {
                    id: "b".into(),
                    version: 1,
                    reason: "catalog v2 is deprecated: broken".into(),
                }],
            },
            "sync:o",
        )
        .await;
        assert!(out.failed.is_empty(), "{:?}", out.failed);
        assert_eq!(out.deprecated_versions[0].version, 1);
        assert_eq!(out.mutations(), 1);
        let b = crate::templates::template_state(&s, "b").await.unwrap();
        let d = b.version_deprecation(1).expect("v1 retired");
        assert_eq!(d.record.deprecated_by.as_deref(), Some("sync:o"));
        assert_eq!(
            d.record.reason.as_deref(),
            Some("catalog v2 is deprecated: broken")
        );
    }

    /// A catalog retirement is recorded as the origin's even when a person
    /// triggers the pull, and a lifted one is revived; an unset sidecar
    /// channel is assigned (#1168 R236, R237).
    #[tokio::test]
    async fn catalog_retirement_and_unset_channels_follow_the_origin() {
        let s = store();
        let out = apply(
            &s,
            SyncPlan {
                origin: "o".into(),
                actions: vec![register("a", false, vec![])],
            },
            "sync:o",
        )
        .await;
        assert!(out.failed.is_empty(), "{:?}", out.failed);
        let out = apply(
            &s,
            SyncPlan {
                origin: "o".into(),
                actions: vec![SyncAction::DeprecateVersion {
                    id: "a".into(),
                    version: 1,
                    reason: "retired upstream".into(),
                }],
            },
            "alice",
        )
        .await;
        assert!(out.failed.is_empty(), "{:?}", out.failed);
        let a = crate::templates::template_state(&s, "a").await.unwrap();
        assert_eq!(
            a.version_deprecation(1)
                .unwrap()
                .record
                .deprecated_by
                .as_deref(),
            Some("sync:o")
        );
        let out = apply(
            &s,
            SyncPlan {
                origin: "o".into(),
                actions: vec![
                    SyncAction::ReviveVersion {
                        id: "a".into(),
                        version: 1,
                    },
                    SyncAction::Promote {
                        id: "a".into(),
                        version: 1,
                        tags: vec![VersionChannel::parse("dev").unwrap()],
                    },
                ],
            },
            "sync:o",
        )
        .await;
        assert!(out.failed.is_empty(), "{:?}", out.failed);
        assert_eq!(out.revived_versions[0].version, 1);
        assert_eq!(out.promoted[0].version, 1);
        assert_eq!(out.mutations(), 2);
        let a = crate::templates::template_state(&s, "a").await.unwrap();
        assert!(a.version_deprecation(1).is_none());
        assert_eq!(a.tags.get("dev"), Some(&1));
    }

    /// One broken template must not stop the others: the failure is recorded
    /// per id and the rest of the plan still applies.
    #[tokio::test]
    async fn failures_are_collected_per_template() {
        let s = store();
        let plan = SyncPlan {
            origin: "o".into(),
            actions: vec![
                SyncAction::Register {
                    id: "bad".into(),
                    body: "version: 1\npipeline: {source: {type: nope, config: {}}, sink: {type: stdout, config: {}}}\n".into(),
                    format: ConfigFormat::Yaml,
                    description: None,
                    launch: false,
                    tags: vec![],
                    replaces: None,
                },
                SyncAction::Launch {
                    id: "missing".into(),
                    version: 7,
                },
                SyncAction::Deprecate { id: "missing".into() },
                register("good", false, vec![]),
            ],
        };
        let out = apply(&s, plan, "sync:o").await;
        assert_eq!(out.registered.len(), 1);
        assert_eq!(out.registered[0].id, "good");
        let failed: Vec<&str> = out.failed.iter().map(|f| f.id.as_str()).collect();
        assert_eq!(failed, vec!["bad", "missing", "missing"]);
        assert!(out.failed.iter().all(|f| !f.error.is_empty()));
    }
}
