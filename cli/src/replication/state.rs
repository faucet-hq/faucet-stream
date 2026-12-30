//! Persistent phase/position marker for `faucet replicate`, plus the pure
//! phase-decision logic. The marker lives at `{name}::__replication__`; the CDC
//! bookmark lives at `{name}::cdc` (the CDC node's executor state key).

use crate::error::{CliError, CliResult};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Replication phase recorded in the marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Snapshot,
    Cdc,
}

/// The durable replication marker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplicationState {
    pub phase: Phase,
    pub snapshot_done: bool,
    /// CDC start position captured at bootstrap (a CDC bookmark `Value`).
    pub position: Value,
    /// Which snapshot the per-attempt snapshot state belongs to (R219): `1`
    /// from the bootstrap of this marker, absent (`0`) in a marker an older
    /// release wrote. An older binary that rewrites the marker drops it.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub epoch: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

impl ReplicationState {
    pub fn to_value(&self) -> CliResult<Value> {
        serde_json::to_value(self)
            .map_err(|e| CliError::Internal(format!("replication state serialize: {e}")))
    }
    pub fn from_value(v: Value) -> CliResult<Self> {
        serde_json::from_value(v)
            .map_err(|e| CliError::Config(format!("replication state parse: {e}")))
    }
}

/// State key holding the replication phase marker.
pub fn marker_key(pipeline_name: &str) -> String {
    faucet_core::StateKey::pipeline(pipeline_name)
        .with_suffix(faucet_core::KeySuffix::Replication)
        .render()
}

/// State key the CDC node will read/advance (must match the executor's key for
/// a root node whose id is `cdc`: `{name}::cdc`).
pub fn cdc_state_key(pipeline_name: &str) -> String {
    crate::executor::build_state_key(pipeline_name, "cdc", None)
}

/// Remove one snapshot epoch's per-attempt state keys: the snapshot node's
/// own key (`{pipeline}::{base_id}::{epoch}`) and everything under it (a
/// sharded run's per-shard keys), through [`faucet_core::StateKey`] so the
/// rendering matches the executor's. The trailing separator of the children
/// prefix keeps a sibling (`orders` against `orders_archive`, epoch `1` against
/// `10`) out of the sweep. The unversioned key earlier releases used
/// (`{pipeline}::{base_id}`) is deleted too, exactly and alone. Best effort:
/// a failure is logged, because a leftover key is inert — no later epoch is
/// ever given a key an earlier one wrote.
pub async fn clear_snapshot_keys(
    store: &dyn faucet_core::StateStore,
    pipeline: &str,
    base_id: &str,
    epoch: u64,
) {
    let epoch_key =
        faucet_core::StateKey::invocation(pipeline, base_id).with_shard(epoch.to_string());
    let mut keys = vec![epoch_key.render()];
    if store.supports_list() {
        match store.list(&epoch_key.children_prefix()).await {
            Ok(children) => keys.extend(children),
            Err(e) => tracing::warn!(
                pipeline,
                error = %e,
                "mirror: listing the snapshot state to clear failed"
            ),
        }
    }
    keys.push(faucet_core::StateKey::invocation(pipeline, base_id).render());
    for key in keys {
        if let Err(e) = store.delete(&key).await {
            tracing::warn!(pipeline, key = %key, error = %e, "mirror: clearing a snapshot state key failed");
        }
    }
}

/// What the orchestrator should do given the loaded marker (`None` = fresh).
#[derive(Debug, PartialEq, Eq)]
pub enum Plan {
    /// No marker yet: capture position, seed the CDC bookmark, then snapshot.
    Bootstrap,
    /// Marker present, snapshot not yet complete: redo the snapshot (idempotent
    /// under upsert), then CDC.
    ResumeSnapshot,
    /// Marker present, snapshot done: go straight to CDC (resume from bookmark).
    ResumeCdc,
}

/// Decide the next action from a loaded marker.
pub fn plan_from_marker(marker: Option<&ReplicationState>) -> Plan {
    match marker {
        None => Plan::Bootstrap,
        Some(s) if s.snapshot_done => Plan::ResumeCdc,
        Some(_) => Plan::ResumeSnapshot,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn marker_round_trips() {
        let s = ReplicationState {
            phase: Phase::Cdc,
            snapshot_done: true,
            position: json!({ "last_lsn": "0/16A4F88" }),
            epoch: 3,
        };
        let back = ReplicationState::from_value(s.to_value().unwrap()).unwrap();
        assert_eq!(back, s);
    }

    /// R219 (single-table marker): the epoch is stored, absent in an older
    /// marker (0), and round-trips.
    #[test]
    fn the_marker_epoch_defaults_to_zero_and_round_trips() {
        let old: ReplicationState = ReplicationState::from_value(json!({
            "phase": "snapshot", "snapshot_done": false, "position": "p"
        }))
        .unwrap();
        assert_eq!(old.epoch, 0);
        assert!(old.to_value().unwrap().get("epoch").is_none());
        let mut next = old;
        next.epoch = 1;
        let back = ReplicationState::from_value(next.to_value().unwrap()).unwrap();
        assert_eq!(back.epoch, 1);
    }

    /// R219: clearing an epoch removes its key, its children and the
    /// unversioned key of earlier releases, and nothing of a sibling table or
    /// a later epoch.
    #[tokio::test]
    async fn clearing_a_snapshot_epoch_leaves_siblings_and_later_epochs_alone() {
        use faucet_core::StateStore as _;
        let store = faucet_core::MemoryStateStore::new();
        let key = |id: &str| faucet_core::StateKey::invocation("m", id.to_string()).render();
        let put = |k: String| {
            let store = &store;
            async move { store.put(&k, &json!(1)).await.unwrap() }
        };
        put(key("orders::snapshot")).await;
        put(key("orders::snapshot::1")).await;
        put(format!("{}::s0", key("orders::snapshot::1"))).await;
        put(key("orders::snapshot::10")).await;
        put(key("orders_archive::snapshot::1")).await;
        put(key("orders::snapshot::2")).await;
        clear_snapshot_keys(&store, "m", "orders::snapshot", 1).await;
        let left = store.list("m::").await.unwrap();
        assert_eq!(
            left,
            vec![
                key("orders::snapshot::10"),
                key("orders::snapshot::2"),
                key("orders_archive::snapshot::1"),
            ]
        );
    }

    /// A store that lists nothing and refuses every delete: clearing a
    /// snapshot epoch is best effort and never fails the caller.
    struct Refusing {
        deletes: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl faucet_core::StateStore for Refusing {
        async fn get(&self, _k: &str) -> Result<Option<Value>, faucet_core::FaucetError> {
            Ok(None)
        }
        async fn put(&self, _k: &str, _v: &Value) -> Result<(), faucet_core::FaucetError> {
            Ok(())
        }
        async fn delete(&self, _k: &str) -> Result<(), faucet_core::FaucetError> {
            self.deletes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(faucet_core::FaucetError::State("read-only".into()))
        }
        fn supports_list(&self) -> bool {
            true
        }
        async fn list(&self, _p: &str) -> Result<Vec<String>, faucet_core::FaucetError> {
            Err(faucet_core::FaucetError::State("cannot list".into()))
        }
    }

    #[tokio::test]
    async fn clearing_survives_a_store_that_cannot_list_or_delete() {
        let store = Refusing {
            deletes: Default::default(),
        };
        clear_snapshot_keys(&store, "m", "orders::snapshot", 1).await;
        // The epoch key and the unversioned key are both attempted.
        assert_eq!(store.deletes.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[test]
    fn keys_have_expected_shape() {
        assert_eq!(marker_key("orders"), "orders::__replication__");
        assert_eq!(cdc_state_key("orders"), "orders::cdc");
    }

    #[test]
    fn plan_decisions() {
        assert_eq!(plan_from_marker(None), Plan::Bootstrap);
        let snap = ReplicationState {
            phase: Phase::Snapshot,
            snapshot_done: false,
            position: json!(null),
            epoch: 0,
        };
        assert_eq!(plan_from_marker(Some(&snap)), Plan::ResumeSnapshot);
        let done = ReplicationState {
            phase: Phase::Cdc,
            snapshot_done: true,
            position: json!(null),
            epoch: 0,
        };
        assert_eq!(plan_from_marker(Some(&done)), Plan::ResumeCdc);
    }

    #[test]
    fn marker_key_is_valid_state_key() {
        faucet_core::state::validate_state_key(&marker_key("orders")).unwrap();
        faucet_core::state::validate_state_key(&cdc_state_key("orders")).unwrap();
    }
}
