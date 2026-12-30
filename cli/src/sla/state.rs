//! Persisted SLA history: last-success timestamp + rolling volume baseline.
//!
//! Stored in the pipeline's `StateStore` under `{base_state_key}::__sla__`
//! (mirroring the `{name}::__replication__` reserved-suffix convention), so
//! the history rides whatever durability the user configured for bookmarks.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Reserved suffix appended to the invocation's state key.
pub const SLA_STATE_SUFFIX: &str = "__sla__";

/// The SLA-history key for one invocation: `{base}::__sla__`.
pub fn sla_state_key(base: &str) -> String {
    faucet_core::StateKey::from_rendered(base)
        .with_suffix(faucet_core::KeySuffix::Sla)
        .render()
}

/// How far past the local clock a stored last-success timestamp may be before
/// it is treated as clock skew between hosts (S11).
pub const SKEW_ALLOWANCE_SECS: i64 = 300;

/// The last-success timestamp as evaluated against `now_unix`: a stored value
/// further in the future than [`SKEW_ALLOWANCE_SECS`] is clamped to `now_unix`
/// (one warning), so a skewed host cannot make a pipeline look fresher.
pub fn effective_last_success(last: i64, now_unix: i64) -> i64 {
    if last > now_unix.saturating_add(SKEW_ALLOWANCE_SECS) {
        tracing::warn!(
            last_success_unix = last,
            now_unix,
            "stored last success is in the future; clock skew between hosts?"
        );
        now_unix
    } else {
        last
    }
}

/// Rolling SLA history for one root invocation.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SlaState {
    /// Unix seconds of the most recent successful run.
    pub last_success_unix: Option<i64>,
    /// Records written by recent successful runs, oldest first, trimmed to the
    /// configured window.
    pub volumes: Vec<u64>,
}

impl SlaState {
    /// Decode a stored value; a corrupt/foreign shape degrades to an empty
    /// history (with a warning) rather than failing the run.
    pub fn from_value(v: Value) -> Self {
        match serde_json::from_value(v) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "unreadable SLA state — starting a fresh baseline");
                Self::default()
            }
        }
    }

    /// Encode for the state store.
    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    /// Fold a successful run into the history, trimming to `window` volumes.
    ///
    /// The freshness marker is monotone (R165): an older update, such as a
    /// delayed topology write or a re-fold after a compare-and-put conflict,
    /// never moves it backwards. It is also bounded to `now + SKEW_ALLOWANCE_SECS`
    /// so a host with a fast clock cannot pin a far-future timestamp that would
    /// hide real staleness.
    pub fn record_success(&mut self, rows: u64, now_unix: i64, window: usize) {
        let newest = self
            .last_success_unix
            .map_or(now_unix, |prev| prev.max(now_unix));
        self.last_success_unix = Some(newest.min(now_unix.saturating_add(SKEW_ALLOWANCE_SECS)));
        self.volumes.push(rows);
        if self.volumes.len() > window {
            let excess = self.volumes.len() - window;
            self.volumes.drain(..excess);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn key_is_suffixed() {
        assert_eq!(sla_state_key("orders::default"), "orders::default::__sla__");
    }

    #[test]
    fn round_trips_through_value() {
        let mut s = SlaState::default();
        s.record_success(100, 1_750_000_000, 20);
        s.record_success(120, 1_750_003_600, 20);
        let v = s.to_value();
        assert_eq!(SlaState::from_value(v), s);
        assert_eq!(s.volumes, vec![100, 120]);
        assert_eq!(s.last_success_unix, Some(1_750_003_600));
    }

    #[test]
    fn corrupt_value_degrades_to_default() {
        assert_eq!(
            SlaState::from_value(json!({"volumes": "not-an-array"})),
            SlaState::default()
        );
        assert_eq!(SlaState::from_value(json!([1, 2, 3])), SlaState::default());
    }

    #[test]
    fn missing_fields_default() {
        // A future field addition must not invalidate old stored state.
        let s = SlaState::from_value(json!({"last_success_unix": 5}));
        assert_eq!(s.last_success_unix, Some(5));
        assert!(s.volumes.is_empty());
    }

    #[test]
    fn record_success_never_moves_the_timestamp_back() {
        let mut s = SlaState::default();
        s.record_success(10, 200, 20);
        s.record_success(20, 100, 20);
        assert_eq!(s.last_success_unix, Some(200));
        assert_eq!(s.volumes, vec![10, 20]);
    }

    #[test]
    fn future_timestamp_is_clamped_on_read() {
        assert_eq!(effective_last_success(10_000, 1_000), 1_000);
        assert_eq!(effective_last_success(1_200, 1_000), 1_200);
    }

    #[test]
    fn read_clamp_covers_the_allowance_window() {
        assert_eq!(
            effective_last_success(1_000 + SKEW_ALLOWANCE_SECS, 1_000),
            1_000 + SKEW_ALLOWANCE_SECS
        );
        assert_eq!(
            effective_last_success(1_000 + SKEW_ALLOWANCE_SECS + 1, 1_000),
            1_000
        );
    }

    #[test]
    fn future_timestamp_is_not_extended_by_fold() {
        let mut s = SlaState {
            last_success_unix: Some(1_000 + SKEW_ALLOWANCE_SECS),
            volumes: vec![],
        };
        s.record_success(1, 1_000, 20);
        assert_eq!(s.last_success_unix, Some(1_000 + SKEW_ALLOWANCE_SECS));
    }

    #[test]
    fn fold_rewrites_a_far_future_value_down_to_now_plus_skew() {
        let mut s = SlaState {
            last_success_unix: Some(9_999_999),
            volumes: vec![],
        };
        s.record_success(1, 1_000, 20);
        assert_eq!(s.last_success_unix, Some(1_000 + SKEW_ALLOWANCE_SECS));
    }

    #[test]
    fn window_trims_oldest_first() {
        let mut s = SlaState::default();
        for i in 0..25u64 {
            s.record_success(i, i as i64, 20);
        }
        assert_eq!(s.volumes.len(), 20);
        assert_eq!(s.volumes[0], 5);
        assert_eq!(*s.volumes.last().unwrap(), 24);
    }
}
