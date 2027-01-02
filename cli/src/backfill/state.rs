//! Durable progress marker for `faucet backfill` — one JSON document per
//! backfill range at `{name}::__backfill__::{range_hash}` in the pipeline's
//! state store, recording each unit's terminal outcome so `--resume` re-runs
//! only failed/pending units. Kept separate from every live bookmark key
//! (`{name}::{row}`) and every unit's scoped key (`{name}::backfill::{range_hash}::{unit}`).

use crate::backfill::plan::BackfillUnit;
use crate::error::{CliError, CliResult};
use chrono::{DateTime, FixedOffset, Utc};
use faucet_core::time::{Zone, changed_since_2025b};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Terminal outcome of one unit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "status")]
pub enum UnitOutcome {
    /// Written by releases before #1116: the unit id alone, no end.
    Done,
    /// The unit finished over `[id, end)`; `end` is UTC RFC 3339 with `Z`. A
    /// release that predates this tag refuses the marker rather than reading
    /// it as done.
    DoneRange { end: String },
    Failed {
        #[serde(default)]
        error: String,
    },
    /// Not a unit: the entry a version 2 marker carries under [`V2_SENTINEL`]
    /// so a release that does not know the compact layout refuses the marker
    /// (an unknown `status`) instead of reading it as having no finished units.
    SeeDoneSpans,
}

/// The `units` key of the version 2 sentinel entry. Never a unit id (ids are
/// `YYYYMMDDTHHMMSSZ` or `bookmark`).
const V2_SENTINEL: &str = "~v2";

/// How many finished units a marker records one by one (the version 1 layout
/// every release reads) before the finished time units are folded into merged
/// intervals (version 2). Below it the marker stays readable by older
/// releases; above it a per-unit layout would make every rewrite grow with
/// the range (CLI-CMD-L12), so the compact layout is written, behind a
/// sentinel entry an older release refuses instead of misreading.
const COMPACT_AFTER: usize = 512;

/// Finished time units past [`COMPACT_AFTER`] are stored as merged intervals:
/// one `[start, end)` per contiguous run of finished units, not one entry per
/// unit, so a marker for 10,000 contiguous units stays a few bytes and each
/// per-unit rewrite stays cheap (CLI-CMD-L12). The instants are UTC, so they
/// do not depend on the tzdata release that planned the units.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoneSpan {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

/// The durable backfill marker. Version 1 (one `units` entry per finished
/// unit) is written while the range is small; once more than
/// [`COMPACT_AFTER`] units have finished the compact version 2 is written.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BackfillState {
    /// Identity of the backfill, used to validate the progress marker key.
    pub descriptor: String,
    pub(crate) bookmark_clock: Option<DateTime<FixedOffset>>,
    /// Unit id → terminal outcome for failed units, units recorded by releases
    /// before #1116 (`done`, no end) and non-time units. Pending units are
    /// absent.
    pub units: BTreeMap<String, UnitOutcome>,
    /// Finished time units, merged.
    done_spans: Vec<DoneSpan>,
    /// How many units `done_spans` stands for.
    span_units: u64,
    /// Fingerprint of the planned unit boundaries (ids and UTC ends) the
    /// spans were recorded against; only written with version 2.
    plan_fingerprint: Option<String>,
}

/// The on-disk shape.
#[derive(Serialize, Deserialize)]
struct Wire {
    descriptor: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bookmark_clock: Option<DateTime<FixedOffset>>,
    #[serde(default)]
    units: BTreeMap<String, UnitOutcome>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    done_spans: Vec<DoneSpan>,
    #[serde(default, skip_serializing_if = "is_zero")]
    span_units: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan_fingerprint: Option<String>,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

impl Serialize for BackfillState {
    fn serialize<S: serde::Serializer>(&self, ser: S) -> Result<S::Ok, S::Error> {
        let mut units = self.units.clone();
        if !self.done_spans.is_empty() {
            units.insert(V2_SENTINEL.to_string(), UnitOutcome::SeeDoneSpans);
        }
        Wire {
            descriptor: self.descriptor.clone(),
            bookmark_clock: self.bookmark_clock,
            units,
            done_spans: self.done_spans.clone(),
            span_units: self.span_units,
            // Version 1 carries no field an older release does not know.
            plan_fingerprint: if self.done_spans.is_empty() {
                None
            } else {
                self.plan_fingerprint.clone()
            },
        }
        .serialize(ser)
    }
}

impl<'de> Deserialize<'de> for BackfillState {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        let wire = Wire::deserialize(de)?;
        let mut units = wire.units;
        // The sentinel is not a unit; a version 1 marker has none.
        units.remove(V2_SENTINEL);
        Ok(BackfillState {
            descriptor: wire.descriptor,
            bookmark_clock: wire.bookmark_clock,
            units,
            done_spans: wire.done_spans,
            span_units: wire.span_units,
            plan_fingerprint: wire.plan_fingerprint,
        })
    }
}

/// The start a time unit's id names (`YYYYMMDDTHHMMSSZ`, UTC).
fn unit_start(id: &str) -> Option<DateTime<Utc>> {
    chrono::NaiveDateTime::parse_from_str(id, "%Y%m%dT%H%M%SZ")
        .ok()
        .map(|n| n.and_utc())
}

impl BackfillState {
    pub fn new(descriptor: impl Into<String>) -> Self {
        Self {
            descriptor: descriptor.into(),
            ..Self::default()
        }
    }

    pub fn to_value(&self) -> CliResult<Value> {
        serde_json::to_value(self)
            .map_err(|e| CliError::Internal(format!("backfill state serialize: {e}")))
    }

    pub fn from_value(v: Value) -> CliResult<Self> {
        serde_json::from_value(v)
            .map_err(|e| CliError::Config(format!("backfill state parse: {e}")))
    }

    /// Record a finished unit by id alone, as releases before #1116 did.
    pub fn mark_done(&mut self, unit: &str) {
        self.units.insert(unit.to_string(), UnitOutcome::Done);
    }

    /// Add `[start, end)` to the finished intervals, merging what it touches.
    /// A window already inside one adds nothing.
    fn add_span(&mut self, start: DateTime<Utc>, end: DateTime<Utc>) {
        if self
            .done_spans
            .iter()
            .any(|s| s.start <= start && end <= s.end)
        {
            return;
        }
        self.span_units += 1;
        self.done_spans.push(DoneSpan { start, end });
        self.done_spans.sort_by_key(|s| s.start);
        let mut merged: Vec<DoneSpan> = Vec::with_capacity(self.done_spans.len());
        for s in self.done_spans.drain(..) {
            match merged.last_mut() {
                Some(last) if s.start <= last.end => last.end = last.end.max(s.end),
                _ => merged.push(s),
            }
        }
        self.done_spans = merged;
    }

    /// Record a finished unit with the end it was planned with. Units are
    /// recorded one by one (version 1); past [`COMPACT_AFTER`] of them the
    /// finished time units fold into intervals (version 2).
    pub fn mark_done_range(&mut self, unit: &BackfillUnit) {
        self.units.insert(
            unit.id.clone(),
            UnitOutcome::DoneRange {
                end: utc_text(unit.end),
            },
        );
        let recorded = self
            .units
            .values()
            .filter(|o| matches!(o, UnitOutcome::DoneRange { .. }))
            .count();
        // Once the compact form is in use every finished unit folds at once:
        // the marker is already refused by older releases, and stays small.
        if recorded > COMPACT_AFTER || !self.done_spans.is_empty() {
            self.compact();
        }
    }

    /// Fold every `done_range` time unit into the finished intervals. Units
    /// with an id that is not a time (a bookmark run), or an end that does not
    /// parse, and legacy `done` units stay as they were.
    fn compact(&mut self) {
        let ids: Vec<String> = self
            .units
            .iter()
            .filter(|(_, o)| matches!(o, UnitOutcome::DoneRange { .. }))
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            let Some(UnitOutcome::DoneRange { end }) = self.units.get(&id) else {
                continue;
            };
            if let (Some(start), Ok(end)) = (unit_start(&id), end.parse::<DateTime<Utc>>()) {
                self.units.remove(&id);
                self.add_span(start, end);
            }
        }
    }

    /// Record the planned unit boundaries (ids and UTC ends) this run works
    /// against. Returns `false` when a version 2 marker was written against
    /// other boundaries (a window, range or tzdata change moved them): its
    /// finished intervals still count only where they contain a whole window,
    /// so nothing unread is skipped, but some units may run again.
    pub fn record_plan(&mut self, plan: &[BackfillUnit]) -> bool {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        for u in plan {
            hash.update(u.id.as_bytes());
            hash.update(b"|");
            hash.update(utc_text(u.end).as_bytes());
            hash.update(b"\n");
        }
        let now = format!("{:x}", hash.finalize());
        let same = self
            .plan_fingerprint
            .as_deref()
            .is_none_or(|was| was == now);
        self.plan_fingerprint = Some(now);
        same
    }

    pub fn mark_failed(&mut self, unit: &str, error: impl Into<String>) {
        self.units.insert(
            unit.to_string(),
            UnitOutcome::Failed {
                error: error.into(),
            },
        );
    }

    /// Whether a finished record exists for this unit id, whatever its end.
    pub fn is_done(&self, unit: &str) -> bool {
        matches!(
            self.units.get(unit),
            Some(UnitOutcome::Done | UnitOutcome::DoneRange { .. })
        ) || unit_start(unit)
            .is_some_and(|t| self.done_spans.iter().any(|s| s.start <= t && t < s.end))
    }

    /// Whether `unit` already ran over exactly its planned window in `zone`.
    /// A finished interval counts when it contains the whole window (every
    /// instant of it was read); a `done_range` counts only with the same end;
    /// a legacy `done` (no end) counts only where tzdata 2025b and the current
    /// release plan the same window (#1116).
    pub fn covers(&self, unit: &BackfillUnit, zone: Zone) -> bool {
        let (start, end) = (unit.start.with_timezone(&Utc), unit.end.with_timezone(&Utc));
        if self
            .done_spans
            .iter()
            .any(|s| s.start <= start && end <= s.end)
        {
            return true;
        }
        match self.units.get(&unit.id) {
            Some(UnitOutcome::DoneRange { end }) => end
                .parse::<DateTime<Utc>>()
                .is_ok_and(|e| e == unit.end.with_timezone(&Utc)),
            Some(UnitOutcome::Done) => legacy_done_counts(unit, zone),
            _ => false,
        }
    }

    pub fn done_count(&self) -> usize {
        self.span_units as usize
            + self
                .units
                .values()
                .filter(|o| matches!(o, UnitOutcome::Done | UnitOutcome::DoneRange { .. }))
                .count()
    }

    pub fn failed_count(&self) -> usize {
        self.units
            .values()
            .filter(|o| matches!(o, UnitOutcome::Failed { .. }))
            .count()
    }
}

/// State key holding a range's progress marker.
pub fn marker_key(pipeline_name: &str, range_hash: &str) -> String {
    faucet_core::StateKey::pipeline(pipeline_name)
        .with_suffix(faucet_core::KeySuffix::Backfill(range_hash.to_owned()))
        .render()
}

/// State key a unit's pipeline invocation reads/advances — the executor's key
/// for a root node whose id is `backfill::{range_hash}::{unit}`: namespaced away
/// from the live `{name}::{row}` key, and per range (which includes the row), so
/// one backfill never resumes another's bookmark.
pub fn unit_state_key(pipeline_name: &str, range_hash: &str, unit_id: &str) -> String {
    crate::executor::build_state_key(pipeline_name, &unit_row_id(range_hash, unit_id), None)
}

/// The synthesized row id for a unit's node.
pub fn unit_row_id(range_hash: &str, unit_id: &str) -> String {
    faucet_core::state_key::backfill_unit_row(range_hash, unit_id)
}

fn utc_text(at: DateTime<FixedOffset>) -> String {
    at.with_timezone(&Utc)
        .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
}

/// A legacy `done` record names only the unit's start. It proves the unit's
/// current window ran when the zone is fixed or the window overlaps no period
/// where tzdata 2025b gave the zone another offset.
fn legacy_done_counts(unit: &BackfillUnit, zone: Zone) -> bool {
    zone.is_fixed()
        || !changed_since_2025b::overlaps(zone.name(), unit.start.timestamp(), unit.end.timestamp())
}

/// Split the plan into (to-run, already-done) against a loaded marker: done
/// units are skipped, failed and pending units run. A fresh marker runs
/// everything. A legacy `done` unit whose window may have changed runs again
/// (duplicates, never loss), with one WARN naming the zone.
pub fn split_remaining(
    plan: Vec<BackfillUnit>,
    state: &BackfillState,
    zone: Zone,
) -> (Vec<BackfillUnit>, usize) {
    let (done, todo): (Vec<_>, Vec<_>) = plan.into_iter().partition(|u| state.covers(u, zone));
    let rerun = todo
        .iter()
        .filter(|u| matches!(state.units.get(&u.id), Some(UnitOutcome::Done)))
        .count();
    if rerun > 0 {
        tracing::warn!(
            zone = zone.name(),
            units = rerun,
            "backfill units recorded by a release on tzdata 2025b may cover a shorter window \
             in this zone; running them again"
        );
    }
    (todo, done.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backfill::plan::{parse_boundary, plan_windows};

    fn units(n: usize) -> Vec<BackfillUnit> {
        let utc: faucet_core::time::ChronoZone = "UTC".parse().unwrap();
        let from = parse_boundary("2026-06-01", utc).unwrap();
        let to = parse_boundary(&format!("2026-06-{:02}", n + 1), utc).unwrap();
        plan_windows(
            from,
            to,
            Some(crate::backfill::plan::WindowStep::Days(1)),
            utc,
        )
        .unwrap()
    }

    #[test]
    fn marker_round_trips() {
        let mut s = BackfillState::new("2026-06-01|2026-07-01|1d");
        s.mark_done_range(&units(1)[0]);
        s.mark_failed("20260602T000000Z", "connection refused");
        let back = BackfillState::from_value(s.to_value().unwrap()).unwrap();
        assert_eq!(back, s);
        assert_eq!(back.done_count(), 1);
        assert_eq!(back.failed_count(), 1);
    }

    #[test]
    fn keys_are_valid_and_namespaced() {
        let marker = marker_key("orders", "0123456789abcdef");
        assert_eq!(marker, "orders::__backfill__::0123456789abcdef");
        faucet_core::state::validate_state_key(&marker).unwrap();

        let unit = unit_state_key("orders", "0123456789abcdef", "20260601T000000Z");
        assert_eq!(unit, "orders::backfill::0123456789abcdef::20260601T000000Z");
        faucet_core::state::validate_state_key(&unit).unwrap();

        // The invariant that protects the live bookmark: no unit key ever
        // equals the forward-sync key for any plausible row id.
        assert_ne!(
            unit,
            crate::executor::build_state_key("orders", "default", None)
        );
    }

    #[test]
    fn split_remaining_skips_done_retries_failed() {
        let plan = units(3);
        let mut state = BackfillState::new("d");
        state.mark_done_range(&plan[0]);
        state.mark_failed(&plan[1].id, "boom");
        let (todo, skipped) = split_remaining(plan.clone(), &state, Zone::UTC);
        assert_eq!(skipped, 1);
        let ids: Vec<&str> = todo.iter().map(|u| u.id.as_str()).collect();
        assert_eq!(ids, vec![plan[1].id.as_str(), plan[2].id.as_str()]);

        // Failed→done transition removes it from the failed set.
        state.mark_done_range(&plan[1]);
        assert_eq!(state.failed_count(), 0);
    }

    #[test]
    fn legacy_done_unit_whose_window_grew_is_read_again() {
        let casablanca: faucet_core::time::ChronoZone = "Africa/Casablanca".parse().unwrap();
        let from = parse_boundary("2026-09-20", casablanca).unwrap();
        let to = parse_boundary("2026-09-22", casablanca).unwrap();
        let plan = plan_windows(
            from,
            to,
            Some(crate::backfill::plan::WindowStep::Days(1)),
            casablanca,
        )
        .unwrap();
        assert_eq!(plan[0].id, "20260919T230000Z");
        assert_eq!(
            plan[0].end.with_timezone(&chrono::Utc).to_rfc3339(),
            "2026-09-21T00:00:00+00:00",
            "Morocco keeps UTC from 2026-09-20 (tzdata 2026c)"
        );
        let legacy = BackfillState::from_value(serde_json::json!({
            "descriptor": "d",
            "units": { "20260919T230000Z": { "status": "done" } }
        }))
        .unwrap();
        let (todo, _) = split_remaining(plan, &legacy, casablanca.zone());
        let lost: chrono::DateTime<chrono::Utc> = "2026-09-20T23:30:00Z".parse().unwrap();
        assert!(
            todo.iter().any(|u| u.start <= lost && lost < u.end),
            "the hour [2026-09-20T23:00Z, 2026-09-21T00:00Z) is never read: {todo:?}"
        );
    }

    #[test]
    fn fresh_marker_runs_everything() {
        let plan = units(2);
        let (todo, skipped) = split_remaining(plan.clone(), &BackfillState::new("d"), Zone::UTC);
        assert_eq!(todo, plan);
        assert_eq!(skipped, 0);
    }

    /// `n` one-day units from 2000-01-01.
    fn days(n: usize) -> Vec<BackfillUnit> {
        let utc: faucet_core::time::ChronoZone = "UTC".parse().unwrap();
        let from = parse_boundary("2000-01-01", utc).unwrap();
        let to = from + chrono::Duration::days(n as i64);
        plan_windows(
            from,
            to,
            Some(crate::backfill::plan::WindowStep::Days(1)),
            utc,
        )
        .unwrap()
    }

    #[test]
    fn done_range_is_written_with_its_utc_end() {
        let plan = units(1);
        let mut s = BackfillState::new("d");
        s.mark_done_range(&plan[0]);
        assert_eq!(
            s.to_value().unwrap()["units"]["20260601T000000Z"],
            serde_json::json!({"status": "done_range", "end": "2026-06-02T00:00:00Z"})
        );
        assert!(s.covers(&plan[0], Zone::UTC));
        assert!(s.is_done(&plan[0].id));
        let mut longer = plan[0].clone();
        longer.end += chrono::Duration::hours(1);
        assert!(!s.covers(&longer, Zone::UTC), "a different end runs again");
        // A small marker is version 1: no sentinel, no intervals.
        let v = s.to_value().unwrap();
        assert!(v.get("done_spans").is_none() && v["units"].get("~v2").is_none());
    }

    /// Past [`COMPACT_AFTER`] finished units the marker switches to the
    /// compact version 2: merged intervals, a sentinel entry an older release
    /// refuses, and the plan fingerprint.
    #[test]
    fn past_the_threshold_finished_units_are_written_as_merged_intervals() {
        let plan = days(COMPACT_AFTER + 88);
        let mut s = BackfillState::new("d");
        for u in plan.iter().take(COMPACT_AFTER) {
            s.mark_done_range(u);
        }
        assert!(
            s.to_value().unwrap().get("done_spans").is_none(),
            "at the threshold the marker is still version 1"
        );
        // Out of order, as concurrent units finish.
        s.mark_done_range(&plan[COMPACT_AFTER + 1]);
        s.mark_done_range(&plan[COMPACT_AFTER]);
        assert!(s.record_plan(&plan));
        let v = s.to_value().unwrap();
        assert_eq!(
            v["done_spans"],
            serde_json::json!([{"start": "2000-01-01T00:00:00Z", "end": "2001-05-29T00:00:00Z"}])
        );
        assert_eq!(v["span_units"], COMPACT_AFTER + 2);
        assert_eq!(
            v["units"],
            serde_json::json!({"~v2": {"status": "see_done_spans"}})
        );
        assert!(v["plan_fingerprint"].is_string());
        assert_eq!(s.done_count(), COMPACT_AFTER + 2);
        assert!(
            plan.iter()
                .take(COMPACT_AFTER + 2)
                .all(|u| s.covers(u, Zone::UTC))
        );
        assert!(!s.covers(&plan[COMPACT_AFTER + 2], Zone::UTC));
        assert!(s.is_done(&plan[COMPACT_AFTER + 1].id));
        assert!(
            !s.is_done(&plan[COMPACT_AFTER + 2].id),
            "the interval is half-open: the unit starting at its end is not done"
        );
        // A window that reaches past every finished interval runs again.
        let mut longer = plan[0].clone();
        longer.end += chrono::Duration::days(2 * COMPACT_AFTER as i64);
        assert!(!s.covers(&longer, Zone::UTC), "a longer window runs again");
        s.mark_done_range(&plan[COMPACT_AFTER]);
        assert_eq!(
            s.done_count(),
            COMPACT_AFTER + 2,
            "a covered unit adds nothing"
        );
        assert_eq!(BackfillState::from_value(v).unwrap(), s);
    }

    #[test]
    fn a_gap_keeps_two_intervals_and_a_failed_unit_stays_pending() {
        let plan = days(COMPACT_AFTER + 5);
        let mut s = BackfillState::new("d");
        for u in plan.iter().take(COMPACT_AFTER) {
            s.mark_done_range(u);
        }
        s.mark_failed(&plan[COMPACT_AFTER].id, "boom");
        s.mark_done_range(&plan[COMPACT_AFTER + 2]);
        let spans = |s: &BackfillState| {
            s.to_value().unwrap()["done_spans"]
                .as_array()
                .unwrap()
                .len()
        };
        assert_eq!(spans(&s), 2);
        assert_eq!((s.done_count(), s.failed_count()), (COMPACT_AFTER + 1, 1));
        let (todo, skipped) = split_remaining(plan.clone(), &s, Zone::UTC);
        assert_eq!(skipped, COMPACT_AFTER + 1);
        assert_eq!(todo.len(), 4);
        // The failed unit finishing later merges the intervals and clears it.
        s.mark_done_range(&plan[COMPACT_AFTER]);
        s.mark_done_range(&plan[COMPACT_AFTER + 1]);
        assert_eq!(spans(&s), 1);
        assert_eq!((s.done_count(), s.failed_count()), (COMPACT_AFTER + 3, 0));
    }

    /// The frozen version 1 marker (one entry per unit) reads and is written
    /// back unchanged in layout: it is below the threshold.
    #[test]
    fn a_frozen_version_1_marker_reads_and_stays_version_1() {
        let v1: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/backfill/marker-v1.json"))
                .unwrap();
        let s = BackfillState::from_value(v1.clone()).unwrap();
        assert_eq!((s.done_count(), s.failed_count()), (3, 1));
        let plan = units(4);
        assert!(s.covers(&plan[0], Zone::UTC) && s.covers(&plan[1], Zone::UTC));
        assert!(!s.covers(&plan[2], Zone::UTC), "the failed unit runs again");
        assert!(
            s.covers(&plan[3], Zone::UTC),
            "a legacy done unit in UTC counts"
        );
        assert_eq!(s.to_value().unwrap(), v1);
    }

    /// The frozen version 2 marker: intervals, a failed and a legacy `done`
    /// unit, the sentinel and the fingerprint. Reads, keeps its layout, and
    /// an older release refuses it.
    #[test]
    fn a_frozen_version_2_marker_reads_round_trips_and_is_refused_by_an_older_release() {
        let raw = include_str!("../../tests/fixtures/backfill/marker-v2.json");
        let v2: Value = serde_json::from_str(raw).unwrap();
        let s = BackfillState::from_value(v2.clone()).unwrap();
        assert_eq!((s.done_count(), s.failed_count()), (17 + 1, 1));
        assert_eq!(s.to_value().unwrap(), v2);
        let err = serde_json::from_value::<OldBackfillState>(v2).unwrap_err();
        assert!(err.to_string().contains("see_done_spans"), "{err}");
        // The fingerprint is compared with the plan of the next run.
        let mut s = s;
        assert!(!s.record_plan(&days(3)), "other boundaries are reported");
        assert!(s.record_plan(&days(3)), "then the new ones are the record");
    }

    /// The sentinel entry on its own is not a unit and is never counted.
    #[test]
    fn the_frozen_sentinel_is_refused_by_an_older_release_and_is_not_a_unit() {
        let v: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/backfill/marker-sentinel.json"
        ))
        .unwrap();
        let s = BackfillState::from_value(v.clone()).unwrap();
        assert_eq!((s.done_count(), s.failed_count()), (0, 0));
        assert!(s.units.is_empty());
        let err = serde_json::from_value::<OldBackfillState>(v).unwrap_err();
        assert!(err.to_string().contains("see_done_spans"), "{err}");
    }

    /// 10,000 contiguous finished units stay a constant-size marker.
    #[test]
    fn a_long_contiguous_backfill_marker_stays_small() {
        let utc: faucet_core::time::ChronoZone = "UTC".parse().unwrap();
        let from = parse_boundary("2000-01-01", utc).unwrap();
        let to = parse_boundary("2027-01-01", utc).unwrap();
        let plan = plan_windows(
            from,
            to,
            Some(crate::backfill::plan::WindowStep::Days(1)),
            utc,
        )
        .unwrap();
        assert!(plan.len() >= 9_800);
        let mut s = BackfillState::new("d");
        for u in &plan {
            s.mark_done_range(u);
        }
        assert_eq!(s.done_count(), plan.len());
        assert!(serde_json::to_vec(&s).unwrap().len() < 400);
    }

    /// What a release before #1116 deserialized a marker into.
    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "snake_case", tag = "status")]
    #[allow(dead_code)]
    enum OldUnitOutcome {
        Done,
        Failed {
            #[serde(default)]
            error: String,
        },
    }

    #[derive(Debug, Deserialize)]
    #[allow(dead_code)]
    struct OldBackfillState {
        descriptor: String,
        #[serde(default)]
        units: BTreeMap<String, OldUnitOutcome>,
    }

    #[test]
    fn an_older_release_refuses_a_done_range_marker() {
        let mut s = BackfillState::new("d");
        s.mark_done_range(&units(1)[0]);
        let err = serde_json::from_value::<OldBackfillState>(s.to_value().unwrap()).unwrap_err();
        assert!(err.to_string().contains("done_range"), "{err}");
    }

    #[test]
    fn legacy_done_in_utc_or_an_unchanged_zone_is_not_run_again() {
        let plan = units(3);
        let legacy = BackfillState::from_value(serde_json::json!({
            "descriptor": "d",
            "units": { "20260601T000000Z": { "status": "done" } }
        }))
        .unwrap();
        let (todo, skipped) = split_remaining(plan.clone(), &legacy, Zone::UTC);
        assert_eq!((todo.len(), skipped), (2, 1));
        let (_, skipped) = split_remaining(plan, &legacy, Zone::parse("Europe/London").unwrap());
        assert_eq!(skipped, 1);
        assert_eq!(legacy.done_count(), 1);
    }
}
