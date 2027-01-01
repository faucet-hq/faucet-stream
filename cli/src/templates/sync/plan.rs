//! Pure sync planning: remote listing × local registry state → a list of
//! actions. No I/O, so every branch is unit-testable and a `--dry-run` is
//! exactly the plan the real run would execute.
//!
//! The invariants the plan preserves (RFC 0006):
//!
//! - **Pull only appends.** A changed body becomes a *new version*; nothing is
//!   ever overwritten or deleted. Idempotence comes from hashing the
//!   canonicalized body: an unchanged file plans `Unchanged`, so re-pulling is
//!   free and never inflates the version counter.
//! - **`launch: ignore` moves nobody.** Only `follow` (the sidecar asked) or
//!   `always` may move `stable`.
//! - **Orphans are reported or deprecated, never deleted.** A delete would
//!   cascade to the launch log and silently repoint `stable`.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use sha2::{Digest, Sha256};

use super::fetch::RemoteTemplate;
use super::spec::{LaunchPolicy, Origin, PrunePolicy, Sidecar};
use crate::error::{CliError, CliResult};
use crate::serve::history::templates::{TemplateId, TemplateStatus, VersionChannel};
use crate::serve::load::ConfigFormat;

/// What the planner needs to know about a locally registered template.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LocalTemplate {
    pub id: String,
    pub status: TemplateStatus,
    /// Highest registered version, deprecated or not.
    pub newest: Option<u32>,
    /// [`body_hash`] of the newest version's body.
    pub newest_hash: Option<String>,
    /// Whether that newest version is individually deprecated (#697).
    #[serde(default)]
    pub newest_deprecated: bool,
    /// Who retired that newest version, when it is retired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub newest_deprecated_by: Option<String>,
    /// The assignable channels set on the template, and their versions.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, u32>,
    /// The launched version, if any.
    pub stable: Option<u32>,
    /// Every version the launch log has ever made `stable`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub launched: Vec<u32>,
    /// Who deprecated the template and why, when it is deprecated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deprecated_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deprecation_reason: Option<String>,
}

/// The reason a `prune: deprecate` pull records on a template gone upstream.
pub fn removed_reason(origin: &str) -> String {
    format!("removed from origin '{origin}'")
}

impl LocalTemplate {
    /// Whether the template's deprecation was placed by `origin`'s own prune
    /// (and so is the origin's to lift). A human's deprecation is never undone
    /// by a pull.
    fn deprecated_by_origin(&self, origin: &str) -> bool {
        self.status == TemplateStatus::Deprecated
            && (self.deprecated_by.as_deref() == Some(super::sync_actor(origin).as_str())
                || self.deprecation_reason.as_deref() == Some(removed_reason(origin).as_str()))
    }
}

/// One planned step. Serializes with an `action` tag for `--json` / the HTTP
/// dry-run body; the body itself is omitted from the wire form.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum SyncAction {
    /// Append a new version (the template is new, or its body changed).
    Register {
        id: String,
        #[serde(skip)]
        body: String,
        #[serde(skip)]
        format: ConfigFormat,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        /// Launch the new version immediately (per the origin's launch policy).
        launch: bool,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        tags: Vec<VersionChannel>,
        /// The version this one supersedes, when the template already existed.
        #[serde(skip_serializing_if = "Option::is_none")]
        replaces: Option<u32>,
    },
    /// Launch an already-registered version that the policy says should be
    /// `stable` but is not (policy changed, or a sidecar flipped `launch`).
    Launch { id: String, version: u32 },
    /// Lift a deprecation this origin placed: the template is back upstream.
    Revive { id: String },
    /// Point sidecar channels that are not set at all at the registered
    /// version: an assignment a failed pull never made, or a channel the
    /// sidecar gained since (#1168 R236). A channel that is set is never moved.
    Promote {
        id: String,
        version: u32,
        tags: Vec<VersionChannel>,
    },
    /// Lift a version retirement this origin applied from its catalog: the
    /// catalog no longer retires that body (#1168 R237).
    ReviveVersion { id: String, version: u32 },
    /// Body identical to the newest registered version — nothing to do.
    Unchanged { id: String, version: u32 },
    /// Registered under this origin's prefix but gone upstream; `prune: keep`.
    Orphaned { id: String },
    /// Gone upstream; `prune: deprecate` marks it retired (never deleted).
    Deprecate { id: String },
    /// The catalog deprecated the version this body is, and it is already
    /// registered here as `version`: retire that version too (#697).
    DeprecateVersion {
        id: String,
        version: u32,
        reason: String,
    },
    /// A remote file the plan could not act on (bad id, unparseable body, bad
    /// sidecar tag). Reported, never fatal — one broken file must not block
    /// the rest of the origin.
    Skipped { name: String, reason: String },
}

impl SyncAction {
    /// Whether applying this action changes the registry.
    pub fn is_mutation(&self) -> bool {
        matches!(
            self,
            Self::Register { .. }
                | Self::Launch { .. }
                | Self::Revive { .. }
                | Self::Promote { .. }
                | Self::ReviveVersion { .. }
                | Self::Deprecate { .. }
                | Self::DeprecateVersion { .. }
        )
    }
}

/// The full plan for one origin.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SyncPlan {
    pub origin: String,
    pub actions: Vec<SyncAction>,
}

impl SyncPlan {
    /// Number of actions that would change the registry.
    pub fn mutations(&self) -> usize {
        self.actions.iter().filter(|a| a.is_mutation()).count()
    }
}

/// Content hash of a template body after canonicalization (comments stripped,
/// keys re-emitted in canonical YAML), so a formatting-only edit upstream does
/// not register a new version. JSON bodies canonicalize the same way.
pub fn body_hash(body: &str) -> CliResult<String> {
    memoized(b'r', body, || {
        let value: crate::yaml::Value = crate::yaml::from_str(body)
            .map_err(|e| CliError::Config(format!("body is not valid YAML/JSON: {e}")))?;
        canonical_hash(&value)
    })
}

/// Canonical hashes already computed, by (kind, SHA-256 of the body text): a
/// body an origin keeps serving is parsed and re-serialized once per process,
/// not on every pass (#1190, GAP5-L4). Bounded; a full memo starts over.
fn memoized(
    kind: u8,
    body: &str,
    compute: impl FnOnce() -> CliResult<String>,
) -> CliResult<String> {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    const MEMO_CAP: usize = 8_192;
    type Memo = Mutex<HashMap<(u8, [u8; 32]), String>>;
    static MEMO: OnceLock<Memo> = OnceLock::new();
    let key = (kind, <[u8; 32]>::from(Sha256::digest(body.as_bytes())));
    let memo = MEMO.get_or_init(Default::default);
    if let Some(hit) = memo.lock().unwrap_or_else(|e| e.into_inner()).get(&key) {
        return Ok(hit.clone());
    }
    let hash = compute()?;
    let mut memo = memo.lock().unwrap_or_else(|e| e.into_inner());
    if memo.len() >= MEMO_CAP {
        memo.clear();
    }
    memo.insert(key, hash.clone());
    Ok(hash)
}

/// [`body_hash`] of a **stored** version, leaving out what the registry
/// wrote into it (#856): tests it inherited and the lock of its shared
/// suites. An origin's body never carries those (registration refuses them),
/// so without this an origin body would never match its stored version.
pub fn stored_body_hash(body: &str) -> CliResult<String> {
    memoized(b's', body, || {
        let mut value: crate::yaml::Value = crate::yaml::from_str(body)
            .map_err(|e| CliError::Config(format!("body is not valid YAML/JSON: {e}")))?;
        if let Some(map) = value.as_mapping_mut() {
            let inherited = map
                .get("tests")
                .and_then(|t| t.get("inherited_from"))
                .is_some();
            if inherited {
                map.remove("tests");
            } else if let Some(t) = map.get_mut("tests").and_then(|t| t.as_mapping_mut()) {
                t.remove("locked_suites");
            }
        }
        canonical_hash(&value)
    })
}

fn canonical_hash(value: &crate::yaml::Value) -> CliResult<String> {
    let canonical = crate::yaml::to_string(value)
        .map_err(|e| CliError::Config(format!("body could not be canonicalized: {e}")))?;
    let digest = Sha256::digest(canonical.as_bytes());
    Ok(format!("{digest:x}"))
}

/// Decide whether a pulled version should be launched under `policy`.
fn should_launch(policy: LaunchPolicy, sidecar: &Sidecar) -> bool {
    match policy {
        LaunchPolicy::Ignore => false,
        LaunchPolicy::Follow => sidecar.launch,
        LaunchPolicy::Always => true,
    }
}

/// Build the plan for `origin`. `local` may hold templates outside the
/// origin's namespace; they are ignored (the origin only ever touches ids
/// carrying its prefix).
pub fn plan(origin: &Origin, remote: &[RemoteTemplate], local: &[LocalTemplate]) -> SyncPlan {
    let local_by_id: BTreeMap<&str, &LocalTemplate> = local
        .iter()
        .filter(|l| l.id.starts_with(&origin.prefix))
        .map(|l| (l.id.as_str(), l))
        .collect();

    let mut remote: Vec<&RemoteTemplate> = remote.iter().collect();
    remote.sort_by(|a, b| a.stem.cmp(&b.stem));

    let mut actions = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();

    for r in remote {
        if let Some(why) = &r.unusable {
            // A file the origin holds but that could not be read or paired is
            // still upstream: never an orphan, so never deprecated by a typo.
            seen.insert(format!("{}{}", origin.prefix, r.stem));
            actions.push(SyncAction::Skipped {
                name: r.stem.clone(),
                reason: why.clone(),
            });
            continue;
        }
        if let Some(why) = &r.retired {
            // A body the catalog retired is never registered. When it already is
            // (as the newest version here), the retirement follows it. Either way
            // the template is still upstream, so it is never an orphan.
            let id = format!("{}{}", origin.prefix, r.stem);
            seen.insert(id.clone());
            let registered = local_by_id.get(id.as_str()).and_then(|l| {
                let same = l.newest_hash.is_some() && body_hash(&r.body).ok() == l.newest_hash;
                (same && !l.newest_deprecated).then_some(l.newest).flatten()
            });
            match registered {
                Some(version) => actions.push(SyncAction::DeprecateVersion {
                    id,
                    version,
                    reason: why.clone(),
                }),
                None => actions.push(SyncAction::Skipped {
                    name: r.stem.clone(),
                    reason: why.clone(),
                }),
            }
            continue;
        }
        let id = format!("{}{}", origin.prefix, r.stem);
        if let Err(e) = TemplateId::parse(&id) {
            actions.push(SyncAction::Skipped {
                name: r.stem.clone(),
                reason: e.to_string(),
            });
            continue;
        }
        if !seen.insert(id.clone()) {
            actions.push(SyncAction::Skipped {
                name: r.stem.clone(),
                reason: format!("duplicate template id '{id}'"),
            });
            continue;
        }
        let hash = match body_hash(&r.body) {
            Ok(h) => h,
            Err(e) => {
                actions.push(SyncAction::Skipped {
                    name: r.stem.clone(),
                    reason: e.to_string(),
                });
                continue;
            }
        };
        let sidecar = r.sidecar.clone().unwrap_or_default();
        let tags: Vec<VersionChannel> = match sidecar
            .tags
            .iter()
            .map(|t| VersionChannel::parse(t))
            .collect::<CliResult<Vec<_>>>()
        {
            Ok(t) => t,
            Err(e) => {
                actions.push(SyncAction::Skipped {
                    name: r.stem.clone(),
                    reason: format!("sidecar tags: {e}"),
                });
                continue;
            }
        };
        // `stable`, `previous` and `newest` follow launches and registrations;
        // a promote of one would fail on every pull.
        if let Some(derived) = tags.iter().find(|t| t.is_derived()) {
            actions.push(SyncAction::Skipped {
                name: r.stem.clone(),
                reason: format!(
                    "sidecar tags: '{}' is derived from launches and cannot be assigned; \
                     use `launch:` in the sidecar instead",
                    derived.as_str()
                ),
            });
            continue;
        }
        let launch = should_launch(origin.launch, &sidecar);

        let local = local_by_id.get(id.as_str()).copied();
        // This origin lifts only a deprecation its own prune placed; while a
        // human's deprecation stands, nothing is launched into the template.
        let revive = local.is_some_and(|l| {
            origin.prune == PrunePolicy::Deprecate && l.deprecated_by_origin(&origin.name)
        });
        let retired = local.is_some_and(|l| l.status == TemplateStatus::Deprecated) && !revive;
        match local {
            Some(l) if l.newest.is_some() && l.newest_hash.as_deref() == Some(hash.as_str()) => {
                let newest = l.newest.expect("checked");
                let mut acted = false;
                if revive {
                    actions.push(SyncAction::Revive { id: id.clone() });
                    acted = true;
                }
                // The catalog no longer retires this body: lift a retirement
                // this origin applied (never one a person placed).
                let mut newest_deprecated = l.newest_deprecated;
                if newest_deprecated
                    && l.newest_deprecated_by.as_deref()
                        == Some(super::sync_actor(&origin.name).as_str())
                {
                    actions.push(SyncAction::ReviveVersion {
                        id: id.clone(),
                        version: newest,
                    });
                    newest_deprecated = false;
                    acted = true;
                }
                let unset: Vec<VersionChannel> = tags
                    .iter()
                    .copied()
                    .filter(|t| !l.tags.contains_key(t.as_str()))
                    .collect();
                if !unset.is_empty() && !retired && !newest_deprecated {
                    actions.push(SyncAction::Promote {
                        id: id.clone(),
                        version: newest,
                        tags: unset,
                    });
                    acted = true;
                }
                // Launch only a version that was never live: one the launch log
                // already holds was moved off by an operator (a rollback), and a
                // pull must not undo that.
                if launch
                    && !retired
                    && !newest_deprecated
                    && l.stable != Some(newest)
                    && !l.launched.contains(&newest)
                {
                    actions.push(SyncAction::Launch {
                        id: id.clone(),
                        version: newest,
                    });
                    acted = true;
                }
                if !acted {
                    actions.push(SyncAction::Unchanged {
                        id,
                        version: newest,
                    });
                }
            }
            other => {
                if revive {
                    actions.push(SyncAction::Revive { id: id.clone() });
                }
                actions.push(SyncAction::Register {
                    id,
                    body: r.body.clone(),
                    format: r.format,
                    description: sidecar.description.clone(),
                    launch: launch && !retired,
                    tags,
                    replaces: other.and_then(|l| l.newest),
                });
            }
        }
    }

    for (id, l) in local_by_id {
        if seen.contains(id) {
            continue;
        }
        match origin.prune {
            PrunePolicy::Keep => actions.push(SyncAction::Orphaned { id: id.to_string() }),
            PrunePolicy::Deprecate if l.status == TemplateStatus::Deprecated => {
                actions.push(SyncAction::Orphaned { id: id.to_string() })
            }
            PrunePolicy::Deprecate => actions.push(SyncAction::Deprecate { id: id.to_string() }),
        }
    }

    SyncPlan {
        origin: origin.name.clone(),
        actions,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::templates::sync::spec::{GithubSource, OriginSource};

    const BODY_A: &str = "version: 1\nname: a\npipeline:\n  source: {type: rest, config: {base_url: \"https://x\", path: /e}}\n  sink: {type: stdout, config: {}}\n";

    fn origin(prefix: &str, launch: LaunchPolicy, prune: PrunePolicy) -> Origin {
        Origin {
            name: "o".into(),
            source: OriginSource::Github(GithubSource {
                repo: "acme/t".into(),
                r#ref: "main".into(),
                path: String::new(),
                paths: Vec::new(),
                token: None,
                api_base: "https://api.github.com".into(),
            }),
            prefix: prefix.into(),
            launch,
            prune,
            interval_secs: None,
            trust: Vec::new(),
        }
    }

    fn remote(stem: &str, body: &str, sidecar: Option<Sidecar>) -> RemoteTemplate {
        RemoteTemplate {
            stem: stem.into(),
            body: body.into(),
            format: ConfigFormat::Yaml,
            sidecar,
            retired: None,
            unusable: None,
        }
    }

    fn local(
        id: &str,
        status: TemplateStatus,
        newest: u32,
        body: &str,
        stable: Option<u32>,
    ) -> LocalTemplate {
        LocalTemplate {
            id: id.into(),
            status,
            newest: Some(newest),
            newest_hash: Some(body_hash(body).unwrap()),
            newest_deprecated: false,
            newest_deprecated_by: None,
            tags: BTreeMap::new(),
            stable,
            launched: stable.into_iter().collect(),
            deprecated_by: (status == TemplateStatus::Deprecated).then(|| "sync:o".to_string()),
            deprecation_reason: (status == TemplateStatus::Deprecated).then(|| removed_reason("o")),
        }
    }

    fn ids(plan: &SyncPlan) -> Vec<String> {
        plan.actions
            .iter()
            .map(|a| match a {
                SyncAction::Register { id, .. }
                | SyncAction::Launch { id, .. }
                | SyncAction::Revive { id }
                | SyncAction::Promote { id, .. }
                | SyncAction::ReviveVersion { id, .. }
                | SyncAction::Unchanged { id, .. }
                | SyncAction::Orphaned { id }
                | SyncAction::Deprecate { id }
                | SyncAction::DeprecateVersion { id, .. } => id.clone(),
                SyncAction::Skipped { name, .. } => format!("skipped:{name}"),
            })
            .collect()
    }

    /// An unchanged body whose sidecar names a channel that is not set (a
    /// failed earlier assignment, or a channel the sidecar gained) plans the
    /// assignment; a channel set anywhere — even on another version, as an
    /// operator may have moved it — is left alone (#1168 R236).
    #[test]
    fn unchanged_body_assigns_only_unset_sidecar_channels() {
        let o = origin("", LaunchPolicy::Ignore, PrunePolicy::Keep);
        let sidecar = Sidecar {
            tags: vec!["dev".into(), "staging".into()],
            ..Sidecar::default()
        };
        let r = remote("a", BODY_A, Some(sidecar));
        let mut l = local("a", TemplateStatus::Draft, 3, BODY_A, None);
        l.tags.insert("staging".into(), 1);
        let p = plan(&o, std::slice::from_ref(&r), std::slice::from_ref(&l));
        assert_eq!(
            p.actions,
            vec![SyncAction::Promote {
                id: "a".into(),
                version: 3,
                tags: vec![VersionChannel::Dev],
            }]
        );
        l.tags.insert("dev".into(), 2);
        assert!(matches!(
            plan(&o, std::slice::from_ref(&r), std::slice::from_ref(&l)).actions[..],
            [SyncAction::Unchanged { version: 3, .. }]
        ));
        // A retired newest version gets no channel.
        l.tags.remove("dev");
        l.newest_deprecated = true;
        l.newest_deprecated_by = Some("alice".into());
        assert!(matches!(
            plan(&o, &[r], &[l]).actions[..],
            [SyncAction::Unchanged { .. }]
        ));
    }

    /// A body the catalog stopped retiring is revived when this origin
    /// applied the retirement, then launched as policy says; a retirement a
    /// person placed stays (#1168 R237).
    #[test]
    fn a_lifted_catalog_retirement_revives_the_version() {
        let o = origin("", LaunchPolicy::Always, PrunePolicy::Keep);
        let r = remote("a", BODY_A, None);
        let mut l = local("a", TemplateStatus::Launched, 3, BODY_A, Some(2));
        l.launched = vec![2];
        l.newest_deprecated = true;
        l.newest_deprecated_by = Some("sync:o".into());
        assert_eq!(
            plan(&o, std::slice::from_ref(&r), std::slice::from_ref(&l)).actions,
            vec![
                SyncAction::ReviveVersion {
                    id: "a".into(),
                    version: 3
                },
                SyncAction::Launch {
                    id: "a".into(),
                    version: 3
                },
            ]
        );
        l.newest_deprecated_by = Some("alice".into());
        assert!(matches!(
            plan(&o, &[r], &[l]).actions[..],
            [SyncAction::Unchanged { .. }]
        ));
    }

    /// Comments and key order do not change the hash; content does.
    /// A full memo starts over: an entry stored before the cap is recomputed.
    #[test]
    fn a_full_hash_memo_starts_over() {
        let mut calls = 0;
        let first_body = "name: cap-first\n";
        memoized(b'z', first_body, || {
            calls += 1;
            Ok("a".into())
        })
        .unwrap();
        for i in 0..8_300 {
            memoized(b'z', &format!("name: cap-{i}\n"), || Ok("x".into())).unwrap();
        }
        memoized(b'z', first_body, || {
            calls += 1;
            Ok("a".into())
        })
        .unwrap();
        assert_eq!(calls, 2, "the memo was cleared when it filled");
    }

    /// PR #1194 review (GAP5-L4): a hash is computed once per body text and
    /// kind; an invalid body is an error every time, never memoized.
    #[test]
    fn body_hashes_are_memoized_per_kind_and_errors_are_not() {
        let body = "version: 1\nname: memo\n";
        let mut calls = 0;
        let first = memoized(b'x', body, || {
            calls += 1;
            Ok("h1".into())
        })
        .unwrap();
        let again = memoized(b'x', body, || {
            calls += 1;
            Ok("other".into())
        })
        .unwrap();
        assert_eq!((first.as_str(), again.as_str(), calls), ("h1", "h1", 1));
        // Another kind of hash of the same text is its own entry.
        let other = memoized(b'y', body, || Ok("h2".into())).unwrap();
        assert_eq!(other, "h2");
        assert!(body_hash("a: [unclosed").is_err());
        assert!(body_hash("a: [unclosed").is_err());
    }

    #[test]
    fn body_hash_is_canonical() {
        let a = body_hash("version: 1\nname: a\n").unwrap();
        let b = body_hash("# hello\nversion:   1\nname: a   # trailing\n\n").unwrap();
        let c = body_hash("version: 1\nname: b\n").unwrap();
        assert_eq!(a, b);
        assert_ne!(a, c);
        // JSON canonicalizes to the same YAML.
        assert_eq!(a, body_hash(r#"{"version":1,"name":"a"}"#).unwrap());
        // What the registry writes into a version is not origin content.
        let stored = "version: 1\nname: a\ntests:\n  inherited_from: 2\n  suite: { auto: { defaults_baseline: true } }\n";
        assert_eq!(a, stored_body_hash(stored).unwrap());
        assert_ne!(
            a,
            body_hash(stored).unwrap(),
            "an origin body is hashed as written"
        );
        let own = "version: 1\nname: a\ntests:\n  requires_suites: [{ name: s, version: '1' }]\n";
        let locked = format!(
            "{own}  locked_suites: [{{ name: s, range: '1', release: 1.0.0, suite: {{}} }}]\n"
        );
        assert_eq!(body_hash(own).unwrap(), stored_body_hash(&locked).unwrap());
        assert_ne!(a, body_hash(own).unwrap());
        assert!(body_hash(": : :").is_err());
    }

    #[test]
    fn new_template_registers_with_prefix_and_policy() {
        let o = origin("plat-", LaunchPolicy::Ignore, PrunePolicy::Keep);
        let p = plan(&o, &[remote("sync", BODY_A, None)], &[]);
        assert_eq!(p.actions.len(), 1);
        match &p.actions[0] {
            SyncAction::Register {
                id,
                launch,
                replaces,
                tags,
                ..
            } => {
                assert_eq!(id, "plat-sync");
                assert!(!launch, "launch: ignore never launches");
                assert_eq!(*replaces, None);
                assert!(tags.is_empty());
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(p.mutations(), 1);
    }

    #[test]
    fn unchanged_body_is_a_noop_and_changed_body_appends() {
        let o = origin("", LaunchPolicy::Ignore, PrunePolicy::Keep);
        let l = [local("sync", TemplateStatus::Launched, 3, BODY_A, Some(3))];
        let p = plan(&o, &[remote("sync", ": : :", None)], &l);
        assert!(matches!(&p.actions[0], SyncAction::Skipped { .. }), "{p:?}");

        let p = plan(&o, &[remote("sync", BODY_A, None)], &l);
        assert_eq!(
            p.actions,
            vec![SyncAction::Unchanged {
                id: "sync".into(),
                version: 3
            }]
        );
        assert_eq!(p.mutations(), 0);

        let changed = BODY_A.replace("path: /e", "path: /e2");
        let p = plan(&o, &[remote("sync", &changed, None)], &l);
        match &p.actions[0] {
            SyncAction::Register { replaces, .. } => assert_eq!(*replaces, Some(3)),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn launch_policy_follow_reads_the_sidecar_and_always_ignores_it() {
        let side = Sidecar {
            launch: true,
            description: Some("d".into()),
            tags: vec!["dev".into()],
            ..Default::default()
        };
        let follow = origin("", LaunchPolicy::Follow, PrunePolicy::Keep);
        let p = plan(&follow, &[remote("a", BODY_A, Some(side.clone()))], &[]);
        match &p.actions[0] {
            SyncAction::Register {
                launch,
                description,
                tags,
                ..
            } => {
                assert!(launch);
                assert_eq!(description.as_deref(), Some("d"));
                assert_eq!(tags, &[VersionChannel::parse("dev").unwrap()]);
            }
            other => panic!("{other:?}"),
        }
        // No sidecar under `follow` → not launched.
        let p = plan(&follow, &[remote("a", BODY_A, None)], &[]);
        assert!(matches!(
            &p.actions[0],
            SyncAction::Register { launch: false, .. }
        ));
        // `always` launches with or without a sidecar.
        let always = origin("", LaunchPolicy::Always, PrunePolicy::Keep);
        let p = plan(&always, &[remote("a", BODY_A, None)], &[]);
        assert!(matches!(
            &p.actions[0],
            SyncAction::Register { launch: true, .. }
        ));
    }

    /// Policy flipped to `always` after the version was pulled: the body is
    /// unchanged, but `stable` lags — plan a launch, not a re-register.
    #[test]
    fn unchanged_but_unlaunched_plans_a_launch_under_launch_policies() {
        let always = origin("", LaunchPolicy::Always, PrunePolicy::Keep);
        let l = [local("a", TemplateStatus::Draft, 2, BODY_A, None)];
        let p = plan(&always, &[remote("a", BODY_A, None)], &l);
        assert_eq!(
            p.actions,
            vec![SyncAction::Launch {
                id: "a".into(),
                version: 2
            }]
        );
        // Already stable → unchanged.
        let l = [local("a", TemplateStatus::Launched, 2, BODY_A, Some(2))];
        let p = plan(&always, &[remote("a", BODY_A, None)], &l);
        assert!(matches!(&p.actions[0], SyncAction::Unchanged { .. }));
        // `ignore` never launches, even when stable lags.
        let ignore = origin("", LaunchPolicy::Ignore, PrunePolicy::Keep);
        let l = [local("a", TemplateStatus::Draft, 2, BODY_A, None)];
        let p = plan(&ignore, &[remote("a", BODY_A, None)], &l);
        assert!(matches!(&p.actions[0], SyncAction::Unchanged { .. }));
    }

    #[test]
    fn orphans_are_reported_under_keep_and_deprecated_under_deprecate() {
        let keep = origin("p-", LaunchPolicy::Ignore, PrunePolicy::Keep);
        let l = [
            local("p-gone", TemplateStatus::Launched, 1, BODY_A, Some(1)),
            local("other-ns", TemplateStatus::Launched, 1, BODY_A, Some(1)),
        ];
        let p = plan(&keep, &[], &l);
        assert_eq!(ids(&p), vec!["p-gone"]);
        assert!(matches!(&p.actions[0], SyncAction::Orphaned { .. }));
        assert_eq!(p.mutations(), 0, "keep never mutates");

        let dep = origin("p-", LaunchPolicy::Ignore, PrunePolicy::Deprecate);
        let p = plan(&dep, &[], &l);
        assert_eq!(
            p.actions,
            vec![SyncAction::Deprecate {
                id: "p-gone".into()
            }]
        );

        // Already deprecated → just reported, not re-deprecated.
        let l = [local(
            "p-gone",
            TemplateStatus::Deprecated,
            1,
            BODY_A,
            Some(1),
        )];
        let p = plan(&dep, &[], &l);
        assert_eq!(
            p.actions,
            vec![SyncAction::Orphaned {
                id: "p-gone".into()
            }]
        );
    }

    /// A template this origin deprecated comes back upstream: under `prune:
    /// deprecate` the origin owns that marker and lifts it. Under `keep` a
    /// deprecation was placed by a human, so sync leaves it alone.
    #[test]
    fn a_returning_template_is_revived_only_when_sync_owns_deprecation() {
        let l = [local("a", TemplateStatus::Deprecated, 1, BODY_A, Some(1))];
        let dep = origin("", LaunchPolicy::Ignore, PrunePolicy::Deprecate);
        let p = plan(&dep, &[remote("a", BODY_A, None)], &l);
        assert_eq!(p.actions, vec![SyncAction::Revive { id: "a".into() }]);

        let keep = origin("", LaunchPolicy::Ignore, PrunePolicy::Keep);
        let p = plan(&keep, &[remote("a", BODY_A, None)], &l);
        assert!(matches!(&p.actions[0], SyncAction::Unchanged { .. }));

        // Revive + launch when the policy also wants it live: revive comes
        // first, because `launch` refuses a deprecated template.
        let always = origin("", LaunchPolicy::Always, PrunePolicy::Deprecate);
        let l = [local("a", TemplateStatus::Deprecated, 2, BODY_A, Some(1))];
        let p = plan(&always, &[remote("a", BODY_A, None)], &l);
        assert_eq!(
            p.actions,
            vec![
                SyncAction::Revive { id: "a".into() },
                SyncAction::Launch {
                    id: "a".into(),
                    version: 2
                },
            ]
        );
    }

    /// An operator rolled back off the newest version: a `launch: always`
    /// pull of the unchanged body must not re-launch it (#789 CLI-68), nor
    /// launch a version this registry retired.
    #[test]
    fn a_rolled_back_or_retired_version_is_not_relaunched() {
        let always = origin("", LaunchPolicy::Always, PrunePolicy::Keep);
        let mut l = local("a", TemplateStatus::Launched, 2, BODY_A, Some(1));
        l.launched = vec![1, 2];
        let p = plan(
            &always,
            &[remote("a", BODY_A, None)],
            std::slice::from_ref(&l),
        );
        assert!(
            matches!(&p.actions[0], SyncAction::Unchanged { .. }),
            "{p:?}"
        );
        let mut retired = local("a", TemplateStatus::Launched, 2, BODY_A, Some(1));
        retired.newest_deprecated = true;
        let p = plan(&always, &[remote("a", BODY_A, None)], &[retired]);
        assert!(
            matches!(&p.actions[0], SyncAction::Unchanged { .. }),
            "{p:?}"
        );
        // A new body is a new version: launched as before.
        let changed = BODY_A.replace("path: /e", "path: /e2");
        let p = plan(&always, &[remote("a", &changed, None)], &[l]);
        assert!(matches!(
            &p.actions[0],
            SyncAction::Register { launch: true, .. }
        ));
    }

    /// A human's deprecation is never lifted by a pull, and a pull launches
    /// nothing into a template a human retired (#789 CLI-110, CLI-114).
    #[test]
    fn a_human_deprecation_survives_a_pull() {
        let dep = origin("", LaunchPolicy::Always, PrunePolicy::Deprecate);
        let mut l = local("a", TemplateStatus::Deprecated, 1, BODY_A, Some(1));
        l.deprecated_by = Some("alice".into());
        l.deprecation_reason = Some("superseded".into());
        let p = plan(&dep, &[remote("a", BODY_A, None)], std::slice::from_ref(&l));
        assert!(
            matches!(&p.actions[0], SyncAction::Unchanged { .. }),
            "{p:?}"
        );
        let changed = BODY_A.replace("path: /e", "path: /e2");
        let p = plan(
            &dep,
            &[remote("a", &changed, None)],
            std::slice::from_ref(&l),
        );
        assert_eq!(p.actions.len(), 1, "{p:?}");
        assert!(matches!(
            &p.actions[0],
            SyncAction::Register { launch: false, .. }
        ));
        // A deprecation this origin placed (possibly by an HTTP-triggered pull
        // under a principal's name) is revived before a changed body launches.
        l.deprecated_by = Some("bob".into());
        l.deprecation_reason = Some(removed_reason("o"));
        let p = plan(&dep, &[remote("a", &changed, None)], &[l]);
        assert_eq!(p.actions[0], SyncAction::Revive { id: "a".into() });
        assert!(matches!(
            &p.actions[1],
            SyncAction::Register { launch: true, .. }
        ));
    }

    /// A template whose file could not be read or paired is still upstream,
    /// so `prune: deprecate` must not retire it (#789 CLI-109, CLI-113).
    #[test]
    fn an_unusable_file_is_skipped_but_never_orphaned() {
        let dep = origin("p-", LaunchPolicy::Ignore, PrunePolicy::Deprecate);
        let mut r = remote("live", BODY_A, None);
        r.unusable = Some("sidecar 'live.faucet.yaml' is invalid".into());
        let l = [local(
            "p-live",
            TemplateStatus::Launched,
            1,
            BODY_A,
            Some(1),
        )];
        let p = plan(&dep, &[r], &l);
        assert_eq!(
            p.actions,
            vec![SyncAction::Skipped {
                name: "live".into(),
                reason: "sidecar 'live.faucet.yaml' is invalid".into(),
            }]
        );
    }

    #[test]
    fn a_body_the_catalog_retired_is_skipped_with_its_reason() {
        // #691: never register a version the catalog deprecated.
        let o = origin("", LaunchPolicy::Always, PrunePolicy::Keep);
        let mut r = remote("acme/erp", BODY_A, None);
        r.retired = Some("catalog v3 is deprecated: drops invoices".into());
        let p = plan(&o, &[r], &[]);
        assert_eq!(
            p.actions,
            vec![SyncAction::Skipped {
                name: "acme/erp".into(),
                reason: "catalog v3 is deprecated: drops invoices".into(),
            }]
        );
        assert_eq!(p.mutations(), 0);
    }

    #[test]
    fn a_retired_body_already_registered_retires_that_version() {
        // #697: the catalog deprecated the version this registry already holds
        // as its newest, so the retirement follows it here.
        let o = origin("", LaunchPolicy::Always, PrunePolicy::Keep);
        let mut r = remote("acme/erp", BODY_A, None);
        r.retired = Some("catalog v3 is deprecated: drops invoices".into());
        let l = local("acme/erp", TemplateStatus::Launched, 5, BODY_A, Some(5));
        let p = plan(&o, std::slice::from_ref(&r), std::slice::from_ref(&l));
        assert_eq!(
            p.actions,
            vec![SyncAction::DeprecateVersion {
                id: "acme/erp".into(),
                version: 5,
                reason: "catalog v3 is deprecated: drops invoices".into(),
            }]
        );
        assert_eq!(p.mutations(), 1);

        // Under `prune: deprecate` the template is still upstream, so it is not
        // retired as a whole.
        let prune = origin("", LaunchPolicy::Always, PrunePolicy::Deprecate);
        assert_eq!(
            plan(&prune, std::slice::from_ref(&r), std::slice::from_ref(&l))
                .actions
                .len(),
            1
        );

        // Already retired here, or a different body: just skipped.
        let done = LocalTemplate {
            newest_deprecated: true,
            ..l.clone()
        };
        assert!(matches!(
            plan(&o, std::slice::from_ref(&r), &[done]).actions[0],
            SyncAction::Skipped { .. }
        ));
        let other = local(
            "acme/erp",
            TemplateStatus::Launched,
            5,
            "version: 1\nname: other\n",
            Some(5),
        );
        assert!(matches!(
            plan(&o, &[r], &[other]).actions[0],
            SyncAction::Skipped { .. }
        ));
    }

    /// A sidecar naming a derived channel is skipped with a reason, for a
    /// new template and for an unchanged one alike, instead of planning a
    /// promote that would fail on every pull.
    #[test]
    fn a_sidecar_naming_a_derived_channel_is_skipped() {
        let o = origin("", LaunchPolicy::Follow, PrunePolicy::Keep);
        let side = Sidecar {
            tags: vec!["stable".into()],
            ..Default::default()
        };
        let l = [local("sync", TemplateStatus::Launched, 3, BODY_A, Some(3))];
        for local_set in [&l[..], &[]] {
            let p = plan(&o, &[remote("sync", BODY_A, Some(side.clone()))], local_set);
            match &p.actions[..] {
                [SyncAction::Skipped { name, reason }] => {
                    assert_eq!(name, "sync");
                    assert!(reason.contains("'stable' is derived"), "{reason}");
                }
                other => panic!("{other:?}"),
            }
            assert_eq!(p.mutations(), 0);
        }
    }

    #[test]
    fn bad_ids_tags_and_duplicates_are_skipped_not_fatal() {
        let o = origin("", LaunchPolicy::Ignore, PrunePolicy::Keep);
        let bad_tag = Sidecar {
            tags: vec!["latest".into()],
            ..Default::default()
        };
        let p = plan(
            &o,
            &[
                remote("Has Space", BODY_A, None),
                remote("ok", BODY_A, Some(bad_tag)),
                remote("fine", BODY_A, None),
                remote("fine", BODY_A, None),
            ],
            &[],
        );
        let skipped: Vec<&str> = p
            .actions
            .iter()
            .filter_map(|a| match a {
                SyncAction::Skipped { name, reason } => {
                    assert!(!reason.is_empty());
                    Some(name.as_str())
                }
                _ => None,
            })
            .collect();
        assert_eq!(skipped, vec!["Has Space", "fine", "ok"]);
        assert_eq!(p.mutations(), 1, "the first `fine` still registers");
    }

    #[test]
    fn actions_serialize_with_a_tag_and_without_the_body() {
        let a = SyncAction::Register {
            id: "x".into(),
            body: "secret-ish body".into(),
            format: ConfigFormat::Yaml,
            description: None,
            launch: true,
            tags: vec![],
            replaces: Some(1),
        };
        let v = serde_json::to_value(&a).unwrap();
        assert_eq!(v["action"], "register");
        assert_eq!(v["replaces"], 1);
        assert!(v.get("body").is_none());
        assert!(v.get("description").is_none());
    }
}
