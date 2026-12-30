//! Copies of a matrix row for the engines that run it again on their own:
//! backfill units, mirror snapshots, verify repairs and DLQ replays.
//!
//! A derived run reads a slice (a window, a snapshot, a few repaired keys or
//! dead letters) and runs alone, so the row's state identity, its forward
//! ordering and its forward-sync monitoring must not come with it. [`derive`]
//! builds the copy field by field, so a new [`ExpandedNode`] field does not
//! compile until it is decided here how a derived run treats it.

use std::sync::Arc;

use crate::error::{CliError, CliResult};
use crate::expand::{ExpandedNode, NodeRole};
use crate::pipeline_state::lease::{LeaseGuard, try_acquire};
use crate::pipeline_state::markers::RunMarkers;
use faucet_core::{DeliveryGuarantee, DeliveryMode, EffectivelyOnceMechanism, StateStore};
use tokio_util::sync::{CancellationToken, DropGuard};

pub(crate) struct WriteAdmission {
    scope: String,
    lease: LeaseGuard,
}

impl WriteAdmission {
    pub(crate) async fn open(node: &ExpandedNode, pipeline: &str) -> CliResult<Option<Self>> {
        let Some(spec) = node.state.as_ref().filter(|spec| spec.kind != "memory") else {
            return Ok(None);
        };
        let store = crate::state::build_state_store(spec).await?;
        Self::acquire(node, pipeline, store).await.map(Some)
    }

    pub(crate) async fn acquire(
        node: &ExpandedNode,
        pipeline: &str,
        store: Arc<dyn StateStore>,
    ) -> CliResult<Self> {
        let key = faucet_core::StateKey::pipeline(pipeline);
        let scope = key.clone().with_row(node.id.as_str()).render();
        if !store.supports_compare_and_put() {
            return Err(faucet_core::FaucetError::State(format!(
                "the original run lease for '{scope}' requires atomic compare-and-put"
            ))
            .into());
        }
        let run_id = uuid::Uuid::now_v7().to_string();
        let lease = try_acquire(store.clone(), &scope, &run_id, false)
            .await
            .map_err(|held| CliError::LeaseHeld(held.message(&scope)))?
            .ok_or_else(|| {
                faucet_core::FaucetError::State(format!(
                    "could not acquire the original run lease for '{scope}'"
                ))
            })?;
        let admission = Self { scope, lease };
        let result = async {
            crate::rollback::refuse_pending(store.as_ref(), &admission.scope, None).await?;
            for id in node.legacy_state_ids.iter().filter(|id| *id != &node.id) {
                let alias = key.clone().with_row(id.as_str()).render();
                crate::rollback::refuse_pending(store.as_ref(), &alias, None).await?;
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            return admission.finish(Err(error)).await;
        }
        Ok(admission)
    }

    pub(crate) fn stop_on_loss(&self, run: &CancellationToken) -> DropGuard {
        let watch = CancellationToken::new();
        let (lost, run, stop) = (self.lease.lost(), run.clone(), watch.clone());
        if lost.is_cancelled() {
            run.cancel();
        }
        tokio::spawn(async move {
            tokio::select! {
                _ = lost.cancelled() => run.cancel(),
                _ = stop.cancelled() => {}
            }
        });
        watch.drop_guard()
    }

    pub(crate) async fn finish<T>(self, result: CliResult<T>) -> CliResult<T> {
        let lost = self.lease.lost();
        self.lease.release().await;
        if lost.is_cancelled() {
            return Err(RunMarkers::lease_lost_error(&self.scope));
        }
        result
    }
}

/// The engine a derived run belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubRun {
    /// One window of `faucet backfill` (keeps the state block; the unit has a
    /// namespaced key).
    Backfill,
    /// The bulk snapshot of `faucet mirror` (keeps the state block).
    MirrorSnapshot,
    /// A `verify` repair (no state).
    VerifyRepair,
    /// A `faucet dlq replay` (no state).
    DlqReplay,
}

impl SubRun {
    fn keeps_state(self) -> bool {
        matches!(self, SubRun::Backfill | SubRun::MirrorSnapshot)
    }
}

/// A copy of the root `node` named `id` for a `purpose` run: no adopted
/// bookmark history (`legacy_state_ids`), no `depends_on` (it runs alone), no
/// scoped cleanup (its read is not the complete set), no SLA or profiling
/// (their baselines describe the forward sync), at-least-once delivery (the
/// keyed-upsert guarantee stays), no pre-built source; state kept only for
/// backfill and mirror snapshots (a mirror snapshot under a per-attempt id,
/// `{id}::snapshot::{epoch}`, so a new snapshot never reads the previous one's
/// bookmark). Everything else is copied for the caller to
/// adjust.
pub(crate) fn derive(node: &ExpandedNode, purpose: SubRun, id: String) -> ExpandedNode {
    debug_assert!(
        matches!(node.role, NodeRole::Root),
        "derived runs start from a root row"
    );
    let ExpandedNode {
        id: _,
        opt_outs,
        row_index,
        weight,
        role,
        source,
        sink,
        transforms,
        state,
        dlq,
        sla,
        profiling,
        #[cfg(feature = "policy")]
        policy,
        #[cfg(feature = "quality")]
        quality,
        #[cfg(feature = "contract")]
        contract,
        #[cfg(feature = "masking")]
        masking,
        sink_ref,
        sink_attested,
        sink_destination_static,
        dlq_attested,
        schema,
        delivery: _,
        delivery_guarantee,
        depends_on,
        status,
        tags,
        deferred_refs,
        source_override: _,
        legacy_state_ids,
        cleanup_scope,
        metadata_columns,
        #[cfg(feature = "catalog")]
        local_outputs,
    } = node.clone();
    if cleanup_scope.is_some() && purpose == SubRun::Backfill {
        tracing::warn!(
            row = %node.id,
            "backfill: the row's `complete_for` cleanup is skipped — a unit fetches one window, \
             so a sweep would delete every in-scope row outside it"
        );
    }
    tracing::debug!(
        row = %node.id,
        derived = %id,
        ?purpose,
        legacy_state_ids = legacy_state_ids.len(),
        depends_on = depends_on.len(),
        cleanup = cleanup_scope.is_some(),
        sla = sla.is_some(),
        profiling = profiling.is_some(),
        "derived run drops the row's bookmark history, ordering, cleanup and monitoring"
    );
    let delivery_guarantee = match delivery_guarantee {
        g @ DeliveryGuarantee::EffectivelyOnce(EffectivelyOnceMechanism::KeyedUpsert) => g,
        _ => DeliveryGuarantee::AtLeastOnce,
    };
    ExpandedNode {
        id,
        opt_outs,
        row_index,
        weight,
        role,
        source,
        sink,
        transforms,
        state: if purpose.keeps_state() { state } else { None },
        dlq,
        sla: None,
        profiling: None,
        #[cfg(feature = "policy")]
        policy,
        #[cfg(feature = "quality")]
        quality,
        #[cfg(feature = "contract")]
        contract,
        #[cfg(feature = "masking")]
        masking,
        sink_ref,
        sink_attested,
        sink_destination_static,
        dlq_attested,
        schema,
        delivery: DeliveryMode::AtLeastOnce,
        delivery_guarantee,
        depends_on: Vec::new(),
        status,
        tags,
        deferred_refs,
        source_override: None,
        legacy_state_ids: Vec::new(),
        cleanup_scope: None,
        metadata_columns,
        #[cfg(feature = "catalog")]
        local_outputs,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A store with only plain writes, or with a lease value it cannot read,
    /// refuses a derived run's write admission instead of running unleased.
    #[tokio::test]
    async fn write_admission_refuses_a_store_it_cannot_lease() {
        struct PlainOnly(faucet_core::MemoryStateStore);

        #[faucet_core::async_trait]
        impl StateStore for PlainOnly {
            async fn get(
                &self,
                key: &str,
            ) -> Result<Option<serde_json::Value>, faucet_core::FaucetError> {
                self.0.get(key).await
            }
            async fn put(
                &self,
                key: &str,
                value: &serde_json::Value,
            ) -> Result<(), faucet_core::FaucetError> {
                self.0.put(key, value).await
            }
            async fn delete(&self, key: &str) -> Result<(), faucet_core::FaucetError> {
                self.0.delete(key).await
            }
        }

        let node = root();
        let plain: Arc<dyn StateStore> = Arc::new(PlainOnly(faucet_core::MemoryStateStore::new()));
        let err = WriteAdmission::acquire(&node, "p", plain)
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("requires atomic compare-and-put"), "{err}");

        let store: Arc<dyn StateStore> = Arc::new(faucet_core::MemoryStateStore::new());
        let scope = faucet_core::StateKey::pipeline("p")
            .with_row(node.id.as_str())
            .render();
        store
            .put(
                &crate::pipeline_state::keys::lease_key(&scope),
                &serde_json::json!("not a lease"),
            )
            .await
            .unwrap();
        let err = WriteAdmission::acquire(&node, "p", store)
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(
            err.contains("could not acquire the original run lease"),
            "{err}"
        );
    }

    fn root() -> ExpandedNode {
        let cfg = crate::config::parse_with_extension(
            r#"version: 1
name: p
pipeline:
  source: { type: csv, config: { path: in.csv } }
  sink: { type: jsonl, config: { path: out.jsonl } }
  state: { type: memory }
matrix:
  - id: a
    sink: { config: { path: a.jsonl } }
  - id: b
    depends_on: [a]
"#,
            "yaml",
        )
        .unwrap();
        let mut n = crate::expand::expand(&cfg)
            .unwrap()
            .into_iter()
            .find(|n| n.id == "b")
            .unwrap();
        n.legacy_state_ids = vec!["old".into()];
        n.cleanup_scope = Some(Default::default());
        n.sla =
            Some(serde_json::from_value(serde_json::json!({"max_staleness_secs": 60})).unwrap());
        n.profiling = Some(Default::default());
        n.delivery = DeliveryMode::ExactlyOnce;
        n
    }

    #[test]
    fn every_purpose_clears_history_ordering_cleanup_and_monitoring() {
        let node = root();
        assert_eq!(node.depends_on, vec!["a".to_string()]);
        for purpose in [
            SubRun::Backfill,
            SubRun::MirrorSnapshot,
            SubRun::VerifyRepair,
            SubRun::DlqReplay,
        ] {
            let d = derive(&node, purpose, "x".into());
            assert_eq!(d.id, "x");
            assert!(d.legacy_state_ids.is_empty(), "{purpose:?}");
            assert!(d.depends_on.is_empty(), "{purpose:?}");
            assert!(d.cleanup_scope.is_none(), "{purpose:?}");
            assert!(d.sla.is_none() && d.profiling.is_none(), "{purpose:?}");
            assert_eq!(d.delivery, DeliveryMode::AtLeastOnce);
            assert_eq!(d.delivery_guarantee, DeliveryGuarantee::AtLeastOnce);
            assert!(d.source_override.is_none());
            assert_eq!(d.state.is_some(), purpose.keeps_state(), "{purpose:?}");
            assert_eq!(d.sink.config, node.sink.config);
        }
    }

    #[test]
    fn the_keyed_upsert_guarantee_is_kept() {
        let mut node = root();
        let keyed = DeliveryGuarantee::EffectivelyOnce(EffectivelyOnceMechanism::KeyedUpsert);
        node.delivery_guarantee = keyed;
        assert_eq!(
            derive(&node, SubRun::Backfill, "x".into()).delivery_guarantee,
            keyed
        );
    }
}
