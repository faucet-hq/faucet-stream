//! The durable per-run marker that makes a run undoable: what the bookmark and
//! the exactly-once watermark were **before** the run, and how the run wrote.
//! Lives in the row's state store next to the bookmark, keyed
//! `{state_key}::__rollback__::{run_id}`, with an index of retained run ids at
//! `{state_key}::__rollback__`.

use chrono::{DateTime, FixedOffset, Utc};
use faucet_core::DeliveryMode;
use faucet_core::rollback::RollbackMode;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Suffix of every rollback key under a row's state key.
pub const MARKER_SUFFIX: &str = "__rollback__";

/// `{state_key}::__rollback__` — the retained-run index.
pub fn index_key(state_key: &str) -> String {
    faucet_core::StateKey::from_rendered(state_key)
        .with_suffix(faucet_core::KeySuffix::RollbackIndex)
        .render()
}

/// `{state_key}::__rollback__::{run_id}` — one run's marker.
pub fn marker_key(state_key: &str, run_id: &str) -> String {
    faucet_core::StateKey::from_rendered(state_key)
        .with_suffix(faucet_core::KeySuffix::RollbackRun(run_id.to_owned()))
        .render()
}

/// What a run looked like before it wrote, and how it wrote.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunMarker {
    pub run_id: String,
    pub pipeline: String,
    pub row: String,
    pub state_key: String,
    pub started_at: DateTime<Utc>,
    /// The `${now.*}` clock the run resolved its configs with, so the rollback
    /// addresses the same dated table / path.
    pub clock: DateTime<FixedOffset>,
    pub sink_kind: String,
    pub sink_uri: String,
    pub mode: RollbackMode,
    pub delivery: DeliveryMode,
    /// The destination column carrying the run id.
    pub run_id_column: String,
    /// The row's bookmark before the run (`None` = there was none).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bookmark_before: Option<Value>,
    /// The sink's exactly-once commit token before the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_before: Option<String>,
    /// A rollback of this run that reached the destination: set before the
    /// sink's undo and updated once it committed, so a retry after a failure
    /// between the undo and the state rewind finishes the rewind instead of
    /// finding nothing to undo and leaving the bookmark past the undone rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undo: Option<UndoProgress>,
    /// Who asked for the rollback in flight and with what, kept beside
    /// [`undo`](Self::undo) so an interrupted one can be finished exactly as
    /// requested (#1168 O3). A marker an older release rewrote has none: it is
    /// never completed automatically, only by an explicit retry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undo_request: Option<UndoRequest>,
    /// Digest of the rollback-relevant sink settings at the time of the run
    /// (kind, destination, write mode, key, column mapping, scope, run-id
    /// column). An automatic completion runs only against the same settings;
    /// a marker without one (written by an older release) is never completed
    /// automatically.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_digest: Option<String>,
}

/// The request behind an in-flight rollback (see [`RunMarker::undo_request`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UndoRequest {
    /// Who asked (a principal, or `cli`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_at: Option<DateTime<Utc>>,
    /// `--force` was part of the request. A completion never adds it.
    #[serde(default)]
    pub force: bool,
    /// Attempts made, including the first.
    #[serde(default)]
    pub attempt: u32,
}

/// How far a rollback of a run got (see [`RunMarker::undo`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UndoProgress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rewind: Option<bool>,
    /// The destination undo committed; only the state rewind remains.
    #[serde(default)]
    pub applied: bool,
    /// Rows the committed undo deleted.
    #[serde(default)]
    pub deleted: u64,
    /// Rows the committed undo restored.
    #[serde(default)]
    pub restored: u64,
}

/// Retained run ids for one row, oldest first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunIndex {
    #[serde(default)]
    pub runs: Vec<String>,
    /// Runs pruned after a successful run whose journal rows the sink has not
    /// dropped yet (pruning happens where no sink is at hand; the next run's
    /// `prepare` drops them).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub forget: Vec<String>,
}

impl RunIndex {
    /// Decode a stored index (`None` / malformed = empty).
    pub fn decode(v: Option<&Value>) -> Self {
        v.and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default()
    }

    /// Append `run_id` (moving it to newest if already present) and drop the
    /// oldest entries beyond `retain`. Returns the dropped ids.
    pub fn push(&mut self, run_id: &str, retain: usize) -> Vec<String> {
        self.runs.retain(|r| r != run_id);
        self.runs.push(run_id.to_string());
        self.prune(retain)
    }

    /// Drop the oldest entries beyond `retain` (at least one is kept).
    /// Returns the dropped ids.
    pub fn prune(&mut self, retain: usize) -> Vec<String> {
        let keep = retain.max(1);
        if self.runs.len() <= keep {
            return Vec::new();
        }
        let drop = self.runs.len() - keep;
        self.runs.drain(..drop).collect()
    }

    /// Remove one id (after its run was rolled back or forgotten).
    pub fn remove(&mut self, run_id: &str) {
        self.runs.retain(|r| r != run_id);
    }

    /// The retained runs newer than `run_id`, oldest first (empty when it is
    /// the newest or not retained).
    pub fn later(&self, run_id: &str) -> Vec<String> {
        match self.runs.iter().position(|r| r == run_id) {
            Some(i) => self.runs[i + 1..].to_vec(),
            None => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_nest_under_the_state_key() {
        assert_eq!(index_key("p::r"), "p::r::__rollback__");
        assert_eq!(marker_key("p::r", "abc"), "p::r::__rollback__::abc");
    }

    #[test]
    fn later_lists_the_newer_runs() {
        let idx = RunIndex {
            runs: vec!["a".into(), "b".into(), "c".into()],
            ..Default::default()
        };
        assert_eq!(idx.later("a"), vec!["b".to_string(), "c".to_string()]);
        assert!(idx.later("c").is_empty());
        assert!(idx.later("zzz").is_empty());
    }

    #[test]
    fn index_pushes_and_prunes_oldest_first() {
        let mut idx = RunIndex::default();
        assert!(idx.push("a", 2).is_empty());
        assert!(idx.push("b", 2).is_empty());
        assert_eq!(idx.push("c", 2), vec!["a".to_string()]);
        assert_eq!(idx.runs, vec!["b", "c"]);
        // Re-pushing an id moves it to newest without duplicating.
        assert!(idx.push("b", 2).is_empty());
        assert_eq!(idx.runs, vec!["c", "b"]);
        idx.remove("c");
        assert_eq!(idx.runs, vec!["b"]);
        // retain 0 is treated as 1.
        assert_eq!(idx.push("z", 0), vec!["b".to_string()]);
    }

    #[test]
    fn index_decodes_leniently() {
        assert_eq!(RunIndex::decode(None), RunIndex::default());
        assert_eq!(
            RunIndex::decode(Some(&serde_json::json!({"runs": ["x"]}))).runs,
            vec!["x"]
        );
        assert_eq!(
            RunIndex::decode(Some(&serde_json::json!("garbage"))),
            RunIndex::default()
        );
    }

    #[test]
    fn marker_round_trips() {
        let m = RunMarker {
            run_id: "r".into(),
            pipeline: "p".into(),
            row: "row".into(),
            state_key: "p::row".into(),
            started_at: Utc::now(),
            clock: Utc::now().fixed_offset(),
            sink_kind: "sqlite".into(),
            sink_uri: "sqlite:///x#t".into(),
            mode: RollbackMode::Upsert,
            delivery: DeliveryMode::AtLeastOnce,
            run_id_column: "_faucet_run_id".into(),
            bookmark_before: Some(serde_json::json!({"updated_at": "2026-01-01"})),
            token_before: None,
            undo: None,
            undo_request: None,
            sink_digest: None,
        };
        let v = serde_json::to_value(&m).unwrap();
        assert!(v.get("token_before").is_none());
        assert!(v.get("undo").is_none());
        assert!(v.get("undo_request").is_none() && v.get("sink_digest").is_none());
        assert_eq!(serde_json::from_value::<RunMarker>(v).unwrap(), m);
    }

    /// A marker an older release wrote has neither new field and still reads;
    /// one rewritten by that release drops them again (so it is never
    /// completed automatically), and one with them survives a round trip.
    #[test]
    fn a_marker_reads_with_and_without_the_completion_fields() {
        let old = serde_json::json!({
            "run_id": "r", "pipeline": "p", "row": "row", "state_key": "p::row",
            "started_at": "2026-01-01T00:00:00Z", "clock": "2026-01-01T00:00:00+00:00",
            "sink_kind": "sqlite", "sink_uri": "sqlite:///x#t", "mode": "append",
            "delivery": "at_least_once", "run_id_column": "_faucet_run_id",
            "undo": { "rewind": true, "applied": false }
        });
        let m: RunMarker = serde_json::from_value(old).unwrap();
        assert!(m.undo.is_some() && m.undo_request.is_none() && m.sink_digest.is_none());
        let mut new = m.clone();
        new.sink_digest = Some("abc".into());
        new.undo_request = Some(UndoRequest {
            requested_by: Some("alice".into()),
            requested_at: Some(Utc::now()),
            force: true,
            attempt: 2,
        });
        let back: RunMarker = serde_json::from_value(serde_json::to_value(&new).unwrap()).unwrap();
        assert_eq!(back, new);
        assert!(UndoProgress::default() == UndoProgress::default());
    }
}
