//! The pure half of the `dataset_updated` trigger (#1184): its parameters,
//! the stored state, and the decisions made over a list of dataset events.
//! No IO and no clock: every time is passed in (the watcher reads it from the
//! history database's clock), so each rule is a plain function a test can
//! drive.
//!
//! The state is moved only by compare-and-set on the history's settings
//! store, and a fire's idempotency key comes from the state (`epoch` + `gen`),
//! never from what one replica happened to read, so every replica that submits
//! a pending fire submits the same key and the claim returns one run.

use super::enqueue::FireOutcome;
use super::spec::{StartAt, TriggerKind, WaitFor};
use crate::serve::history::DatasetEvent;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Resubmissions a pending fire gets after errors before it is dropped.
pub const MAX_ATTEMPTS: u32 = 5;

/// Whether `reference` is a catalog dataset id: 16 lowercase hex characters.
pub fn is_catalog_id(reference: &str) -> bool {
    reference.len() == 16
        && reference
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The catalog dataset id a trigger's `datasets:` entry names: an id as
/// written, else a URI hashed as given (no `${now.*}` folding: a trigger has
/// no writer config or run clock to fold with).
pub fn reference_id(reference: &str) -> String {
    let reference = reference.trim();
    if is_catalog_id(reference) {
        reference.to_string()
    } else {
        crate::serve::history::catalog::dataset_id(reference)
    }
}

/// A `dataset_updated` trigger's settings, with the dataset references
/// resolved to ids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Params {
    /// The watched dataset ids, in the order written.
    pub datasets: Vec<String>,
    /// The references as written, for messages (credential-redacted).
    pub references: Vec<String>,
    pub wait_for: WaitFor,
    pub within_secs: u64,
    pub quiet_secs: u64,
    pub max_wait_secs: u64,
    pub min_records: u64,
    pub max_quarantined: u64,
    pub require_completed_run: bool,
    pub max_chain_depth: u32,
    pub start_at: StartAt,
    pub poll_interval_secs: u64,
    pub poll_timeout_secs: Option<u64>,
}

impl Params {
    /// The settings of a `dataset_updated` trigger; `None` for another kind.
    pub fn from_kind(kind: &TriggerKind) -> Option<Self> {
        let TriggerKind::DatasetUpdated {
            datasets,
            wait_for,
            within_secs,
            quiet_secs,
            max_wait_secs,
            min_records,
            max_quarantined,
            require_completed_run,
            max_chain_depth,
            start_at,
            poll_interval_secs,
            poll_timeout_secs,
        } = kind
        else {
            return None;
        };
        Some(Self {
            datasets: datasets.iter().map(|d| reference_id(d)).collect(),
            references: datasets
                .iter()
                .map(|d| crate::serve::history::catalog::display_uri(d.trim()))
                .collect(),
            wait_for: *wait_for,
            within_secs: *within_secs,
            quiet_secs: *quiet_secs,
            max_wait_secs: max_wait_secs.unwrap_or_else(|| quiet_secs.saturating_mul(10)),
            min_records: *min_records,
            max_quarantined: *max_quarantined,
            require_completed_run: *require_completed_run,
            max_chain_depth: *max_chain_depth,
            start_at: *start_at,
            poll_interval_secs: *poll_interval_secs,
            poll_timeout_secs: *poll_timeout_secs,
        })
    }

    /// A digest of what decides which events count and when they fire: the
    /// datasets, the join, and the two filters. A changed digest resets the
    /// stored state (a new epoch), so a edited trigger never inherits the
    /// position of the old one. The tenant selector is not part of it: each
    /// tenant has its own state, so a tenant joining the selector starts one.
    pub fn fingerprint(&self) -> String {
        use sha2::{Digest, Sha256};
        let mut ids = self.datasets.clone();
        ids.sort();
        ids.dedup();
        let doc = serde_json::json!({
            "datasets": ids,
            "wait_for": match self.wait_for { WaitFor::All => "all", WaitFor::Any => "any" },
            "min_records": self.min_records,
            "max_quarantined": self.max_quarantined,
        });
        let digest = Sha256::digest(doc.to_string().as_bytes());
        digest.iter().take(8).map(|b| format!("{b:02x}")).collect()
    }
}

/// One consumed update, kept in the pending fire so a resubmission builds the
/// same event and a rollback can be checked against it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingEvent {
    pub seq: i64,
    pub run_id: String,
    pub dataset_id: String,
    pub dataset_uri: String,
    pub records: u64,
    pub depth: u32,
    pub finished_at: DateTime<Utc>,
}

impl PendingEvent {
    pub fn of(e: &DatasetEvent) -> Self {
        Self {
            seq: e.seq,
            run_id: e.run_id.clone(),
            dataset_id: e.dataset_id.clone(),
            dataset_uri: e.dataset_uri.clone(),
            records: e.records,
            depth: e.depth,
            finished_at: e.finished_at,
        }
    }
}

/// A fire decided and recorded in the state but not yet settled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    /// The idempotency key: `trig:<name>:<epoch>:<gen>`.
    pub key: String,
    /// The updates it consumes.
    pub events: Vec<PendingEvent>,
    /// 1 + the deepest consumed update's chain depth.
    pub depth: u32,
    /// Submissions that ended in an error so far.
    #[serde(default)]
    pub attempts: u32,
    /// When the last counted attempt was made (the database's clock). Errors
    /// are counted once per poll interval cluster-wide, not once per
    /// replica's poll. Only written while every live member understands it
    /// ([`crate::serve::history::CAP_TRIGGER_STATE_V2`]); absent otherwise
    /// and in a state from an older release (#1190, DSTRIG-M2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_attempt_at: Option<DateTime<Utc>>,
    /// A drop outcome (queue full, tenant limit) for this fire was counted
    /// once already, by whichever replica recorded it here; the others do not
    /// count it again. Same capability rule as `last_attempt_at` (#1190,
    /// DSTRIG-L13).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub kept: bool,
}

impl Pending {
    /// The newest consumed `seq` of each dataset.
    pub fn consumed(&self) -> BTreeMap<String, i64> {
        let mut out: BTreeMap<String, i64> = BTreeMap::new();
        for e in &self.events {
            let slot = out.entry(e.dataset_id.clone()).or_insert(e.seq);
            *slot = (*slot).max(e.seq);
        }
        out
    }

    /// The upstream runs, newest update first, each once.
    pub fn upstream_runs(&self) -> Vec<String> {
        let mut events: Vec<&PendingEvent> = self.events.iter().collect();
        events.sort_by_key(|e| std::cmp::Reverse(e.seq));
        let mut out: Vec<String> = Vec::new();
        for e in events {
            if !out.contains(&e.run_id) {
                out.push(e.run_id.clone());
            }
        }
        out
    }

    /// The datasets covered, in first-consumed order of `seq`, each once.
    pub fn dataset_ids(&self) -> Vec<String> {
        let mut events: Vec<&PendingEvent> = self.events.iter().collect();
        events.sort_by_key(|e| e.seq);
        let mut out: Vec<String> = Vec::new();
        for e in events {
            if !out.contains(&e.dataset_id) {
                out.push(e.dataset_id.clone());
            }
        }
        out
    }

    /// The one dataset's URI when the fire covers exactly one.
    pub fn single_uri(&self) -> Option<String> {
        let ids = self.dataset_ids();
        if ids.len() != 1 {
            return None;
        }
        self.events
            .iter()
            .rev()
            .find(|e| e.dataset_id == ids[0])
            .map(|e| e.dataset_uri.clone())
    }

    /// Records the consumed updates wrote.
    pub fn records(&self) -> u64 {
        self.events.iter().map(|e| e.records).sum()
    }

    /// The newest consumed update's time, for the lag metric.
    pub fn newest_at(&self) -> Option<DateTime<Utc>> {
        self.events.iter().map(|e| e.finished_at).max()
    }
}

/// The stored state of one trigger (one per tenant under `tenants:`), in the
/// history's settings store under [`state_key`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct State {
    /// [`Params::fingerprint`] the state was made under.
    pub spec: String,
    /// A random id minted when the state is created or reset, so a reset or a
    /// deleted and re-added trigger never reuses a claimed key.
    pub epoch: String,
    /// Fires decided so far under this epoch.
    pub generation: u64,
    /// The newest event `seq` the state had seen when it was created or last
    /// settled a fire. Kept for the status view; decisions go by query.
    pub cursor: i64,
    /// Per dataset, the highest `seq` already consumed (or skipped at start).
    pub used: BTreeMap<String, i64>,
    /// A fire recorded but not settled.
    pub pending: Option<Pending>,
    /// When the state was created or reset, by the database's clock. With
    /// `start_at: now`, an update recorded before it is not new, however late
    /// it is recorded (an upgrade sweep stamps recovered events with their
    /// run's own finish time). Absent in a state from before it was kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<DateTime<Utc>>,
    /// The instance that last wrote the state. A replica that finds a state
    /// made under another definition yields to a writer that is still a live
    /// cluster member instead of resetting it back and forth (#1190,
    /// DSTRIG-L10). Absent in a state from before it, or one an older replica
    /// rewrote: the state is then reset as it always was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer: Option<String>,
}

impl State {
    /// A fresh state. `start_at: now` marks everything recorded so far
    /// (`newest_seq`) as used; `beginning` leaves nothing used.
    pub fn fresh(params: &Params, epoch: String, newest_seq: i64, now: DateTime<Utc>) -> Self {
        let used = match params.start_at {
            StartAt::Now => params
                .datasets
                .iter()
                .map(|d| (d.clone(), newest_seq))
                .collect(),
            StartAt::Beginning => BTreeMap::new(),
        };
        Self {
            spec: params.fingerprint(),
            epoch,
            generation: 0,
            cursor: match params.start_at {
                StartAt::Now => newest_seq,
                StartAt::Beginning => 0,
            },
            used,
            pending: None,
            created_at: Some(now),
            writer: None,
        }
    }

    /// The instant events must not predate: the state's creation under
    /// `start_at: now`, nothing under `beginning`.
    pub fn not_before(&self, params: &Params) -> Option<DateTime<Utc>> {
        match params.start_at {
            StartAt::Now => self.created_at,
            StartAt::Beginning => None,
        }
    }

    /// The `seq` past which a dataset's events are new.
    pub fn used_of(&self, dataset: &str) -> i64 {
        self.used.get(dataset).copied().unwrap_or(0)
    }

    /// The idempotency key of the fire this state decides next.
    pub fn next_key(&self, trigger: &str) -> String {
        format!("trig:{trigger}:{}:{}", self.epoch, self.generation)
    }

    /// This state with `pending` recorded.
    pub fn with_pending(&self, pending: Pending) -> Self {
        Self {
            pending: Some(pending),
            ..self.clone()
        }
    }

    /// This state after its pending fire is settled: every consumed update is
    /// used, the generation moves on, nothing is pending.
    pub fn settled(&self, newest_seq: i64) -> Self {
        let mut next = self.clone();
        if let Some(p) = &self.pending {
            for (d, seq) in p.consumed() {
                let slot = next.used.entry(d).or_insert(0);
                *slot = (*slot).max(seq);
            }
        }
        next.pending = None;
        next.generation += 1;
        next.cursor = next.cursor.max(newest_seq);
        next
    }

    /// This state after an erroring submission: one more attempt.
    pub fn attempted(&self) -> Self {
        let mut next = self.clone();
        if let Some(p) = next.pending.as_mut() {
            p.attempts += 1;
        }
        next
    }

    /// Whether an error at `now` is a new attempt: at least `gap` since the
    /// last counted one (or none yet), so N replicas polling together count
    /// once per interval (#1190, DSTRIG-M2).
    pub fn attempt_due(&self, now: DateTime<Utc>, gap: chrono::Duration) -> bool {
        match self.pending.as_ref().and_then(|p| p.last_attempt_at) {
            Some(last) => now.signed_duration_since(last) >= gap,
            None => true,
        }
    }

    /// [`attempted`](Self::attempted) that records when, for
    /// [`attempt_due`](Self::attempt_due).
    pub fn attempted_at(&self, now: DateTime<Utc>) -> Self {
        let mut next = self.attempted();
        if let Some(p) = next.pending.as_mut() {
            p.last_attempt_at = Some(now);
        }
        next
    }

    /// This state with its pending fire marked as counted once for a drop.
    pub fn kept(&self) -> Self {
        let mut next = self.clone();
        if let Some(p) = next.pending.as_mut() {
            p.kept = true;
        }
        next
    }

    /// This state after events were dropped without a fire (a chain past its
    /// depth limit): the events are used, the generation moves on.
    pub fn skipped(&self, consumed: &BTreeMap<String, i64>, newest_seq: i64) -> Self {
        let mut next = self.clone();
        for (d, seq) in consumed {
            let slot = next.used.entry(d.clone()).or_insert(0);
            *slot = (*slot).max(*seq);
        }
        next.generation += 1;
        next.cursor = next.cursor.max(newest_seq);
        next
    }
}

/// What every dataset trigger's state key starts with.
pub const STATE_PREFIX: &str = "trigger_dataset:";

/// The settings-store key of a trigger's state (a tenant's under `tenants:`).
pub fn state_key(trigger: &str, tenant: Option<&str>) -> String {
    match tenant {
        Some(t) => format!("{STATE_PREFIX}{trigger}:{t}"),
        None => format!("{STATE_PREFIX}{trigger}"),
    }
}

/// A watched dataset's qualifying update, with when its oldest still-unused
/// qualifying update was recorded (for the `max_wait_secs` bound).
#[derive(Debug, Clone)]
pub struct Candidate {
    /// The newest qualifying event past the dataset's `used` seq.
    pub newest: DatasetEvent,
    /// The `finished_at` of the oldest qualifying event past `used`.
    pub oldest_at: DateTime<Utc>,
}

/// What a poll's decision is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Nothing qualifying is waiting.
    Idle,
    /// Something is waiting for its quiet period, its max wait or the other
    /// datasets of an `all` join.
    Wait,
    /// Fire for these updates.
    Fire(Vec<PendingEvent>),
}

fn age_secs(now: DateTime<Utc>, at: DateTime<Utc>) -> i64 {
    (now - at).num_seconds()
}

fn secs(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// Decide what the candidates (one per dataset at most) do at `now`.
///
/// - `any`: a dataset fires when its newest update is `quiet_secs` old, or
///   its oldest unused update is `max_wait_secs` old; every such dataset goes
///   in the one fire.
/// - `all`: every watched dataset needs an update newer than `within_secs`;
///   the fire goes when all of them are `quiet_secs` old, or when
///   `max_wait_secs` have passed since the join became complete (the last
///   dataset's first unused update), so updates arriving without a pause
///   cannot hold it forever.
pub fn decide(params: &Params, candidates: &[Candidate], now: DateTime<Utc>) -> Decision {
    if candidates.is_empty() {
        return Decision::Idle;
    }
    let quiet = secs(params.quiet_secs);
    let max_wait = secs(params.max_wait_secs);
    match params.wait_for {
        WaitFor::Any => {
            let ready: Vec<PendingEvent> = candidates
                .iter()
                .filter(|c| {
                    age_secs(now, c.newest.finished_at) >= quiet
                        || age_secs(now, c.oldest_at) >= max_wait
                })
                .map(|c| PendingEvent::of(&c.newest))
                .collect();
            if ready.is_empty() {
                Decision::Wait
            } else {
                Decision::Fire(ready)
            }
        }
        WaitFor::All => {
            let within = secs(params.within_secs);
            let fresh: Vec<&Candidate> = candidates
                .iter()
                .filter(|c| age_secs(now, c.newest.finished_at) <= within)
                .collect();
            let complete = params
                .datasets
                .iter()
                .all(|d| fresh.iter().any(|c| &c.newest.dataset_id == d));
            if !complete {
                return Decision::Wait;
            }
            let quiet_enough = fresh
                .iter()
                .all(|c| age_secs(now, c.newest.finished_at) >= quiet);
            // The wait is counted from when the join became complete: the
            // moment its last dataset got its first unused update. A dataset
            // that arrives hours after the others still gets its quiet
            // period.
            let waited_out = fresh
                .iter()
                .map(|c| c.oldest_at)
                .max()
                .is_some_and(|completed| age_secs(now, completed) >= max_wait);
            if quiet_enough || waited_out {
                Decision::Fire(fresh.iter().map(|c| PendingEvent::of(&c.newest)).collect())
            } else {
                Decision::Wait
            }
        }
    }
}

/// The chain depth of a fire over `events`: 1 + the deepest update's.
pub fn fire_depth(events: &[PendingEvent]) -> u32 {
    events
        .iter()
        .map(|e| e.depth)
        .max()
        .unwrap_or(0)
        .saturating_add(1)
}

/// What a fire's outcome does to the pending fire (F4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settle {
    /// The run started (or an earlier fire of the same key did): clear the
    /// pending fire and advance.
    Done,
    /// A refusal a retry cannot fix: clear and advance past the consumed
    /// updates, report it, and let later fires proceed.
    Failed(String),
    /// A drop (queue full, tenant limit): keep the pending fire for the next
    /// poll, without counting an attempt.
    Keep,
    /// An error: keep it and count an attempt; `drop` once the attempts are
    /// used up.
    Error { message: String, drop: bool },
}

/// Map a fire outcome onto what happens to `pending`.
pub fn settle(pending: &Pending, outcome: &FireOutcome) -> Settle {
    settle_counting(pending, outcome, true)
}

/// [`settle`] where an error counts as an attempt only when `counts` (the
/// interval since the last counted one has passed); an error that does not
/// count is never the one that exhausts the attempts.
pub fn settle_counting(pending: &Pending, outcome: &FireOutcome, counts: bool) -> Settle {
    match outcome {
        FireOutcome::Enqueued(_) | FireOutcome::Coalesced => Settle::Done,
        FireOutcome::Failed(e) | FireOutcome::Refused(e) => Settle::Failed(e.clone()),
        FireOutcome::Dropped(_) => Settle::Keep,
        FireOutcome::Error(e) => Settle::Error {
            message: e.clone(),
            drop: counts && pending.attempts + 1 >= MAX_ATTEMPTS,
        },
    }
}

/// Whether a stored event qualifies under `params` (the same rule the history
/// query applies), for the parts the watcher evaluates itself.
pub fn qualifies(params: &Params, e: &DatasetEvent) -> bool {
    !e.rolled_back
        && e.records >= params.min_records
        && e.quarantined <= params.max_quarantined
        && (!params.require_completed_run
            || e.run_status == crate::serve::history::RunStatus::Completed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::history::RunStatus;

    fn params(wait_for: WaitFor, datasets: &[&str]) -> Params {
        Params {
            datasets: datasets.iter().map(|d| d.to_string()).collect(),
            references: datasets.iter().map(|d| d.to_string()).collect(),
            wait_for,
            within_secs: 3600,
            quiet_secs: 60,
            max_wait_secs: 600,
            min_records: 1,
            max_quarantined: 0,
            require_completed_run: true,
            max_chain_depth: 8,
            start_at: StartAt::Now,
            poll_interval_secs: 15,
            poll_timeout_secs: None,
        }
    }

    fn t(secs: i64) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp(1_800_000_000 + secs, 0).unwrap()
    }

    fn event(seq: i64, dataset: &str, at: i64, depth: u32) -> DatasetEvent {
        DatasetEvent {
            seq,
            run_id: format!("run-{seq}"),
            tenant: None,
            dataset_id: dataset.into(),
            dataset_uri: format!("file:///{dataset}"),
            records: 10,
            quarantined: 0,
            run_status: RunStatus::Completed,
            finished_at: t(at),
            depth,
            rolled_back: false,
        }
    }

    fn cand(seq: i64, dataset: &str, at: i64, oldest: i64) -> Candidate {
        Candidate {
            newest: event(seq, dataset, at, 0),
            oldest_at: t(oldest),
        }
    }

    #[test]
    fn a_reference_is_an_id_as_written_or_a_uri_hashed_as_given() {
        assert_eq!(reference_id("3f9a1c0b7d2e4a61"), "3f9a1c0b7d2e4a61");
        assert_eq!(reference_id(" 3f9a1c0b7d2e4a61 "), "3f9a1c0b7d2e4a61");
        let uri = "bigquery://proj/warehouse/customers";
        assert_eq!(
            reference_id(uri),
            crate::serve::history::catalog::dataset_id(uri)
        );
        // Not folded: a dated path is hashed as written.
        let dated = "s3://b/dt=${now.date}/out";
        assert_eq!(
            reference_id(dated),
            crate::serve::history::catalog::dataset_id(dated)
        );
        // 16 characters that are not all lowercase hex are a URI.
        assert!(!is_catalog_id("3F9A1C0B7D2E4A61"));
        assert!(!is_catalog_id("3f9a1c0b7d2e4a6"));
        assert_ne!(reference_id("3F9A1C0B7D2E4A61"), "3F9A1C0B7D2E4A61");
    }

    #[test]
    fn the_fingerprint_follows_datasets_join_and_filters_only() {
        let a = params(WaitFor::All, &["a", "b"]);
        let mut b = a.clone();
        b.datasets = vec!["b".into(), "a".into()];
        assert_eq!(a.fingerprint(), b.fingerprint(), "order is not meaning");
        for changed in [
            params(WaitFor::Any, &["a", "b"]),
            params(WaitFor::All, &["a"]),
            Params {
                min_records: 5,
                ..a.clone()
            },
            Params {
                max_quarantined: 3,
                ..a.clone()
            },
        ] {
            assert_ne!(a.fingerprint(), changed.fingerprint());
        }
        for same in [
            Params {
                quiet_secs: 1,
                ..a.clone()
            },
            Params {
                max_wait_secs: 1,
                ..a.clone()
            },
            Params {
                within_secs: 1,
                ..a.clone()
            },
            Params {
                max_chain_depth: 1,
                ..a.clone()
            },
            Params {
                poll_interval_secs: 1,
                ..a.clone()
            },
        ] {
            assert_eq!(a.fingerprint(), same.fingerprint());
        }
    }

    #[test]
    fn a_fresh_state_applies_start_at() {
        let mut p = params(WaitFor::All, &["a", "b"]);
        let now = State::fresh(&p, "e1".into(), 42, t(0));
        assert_eq!(now.used_of("a"), 42);
        assert_eq!(now.used_of("b"), 42);
        assert_eq!(now.cursor, 42);
        p.start_at = StartAt::Beginning;
        let beginning = State::fresh(&p, "e2".into(), 42, t(0));
        assert_eq!(beginning.used_of("a"), 0);
        assert_eq!(beginning.cursor, 0);
        assert_eq!(beginning.next_key("orders"), "trig:orders:e2:0");
        assert_eq!(
            now.not_before(&params(WaitFor::All, &["a", "b"])),
            Some(t(0))
        );
        assert_eq!(beginning.not_before(&p), None);
    }

    #[test]
    fn an_any_join_waits_for_quiet_then_fires_each_ready_dataset() {
        let p = params(WaitFor::Any, &["a", "b"]);
        assert_eq!(decide(&p, &[], t(0)), Decision::Idle);
        // a updated 10 s ago: still inside the quiet period.
        let wait = decide(&p, &[cand(1, "a", 0, 0)], t(10));
        assert_eq!(wait, Decision::Wait);
        // 60 s later a is quiet; b (5 s old) is not.
        let fire = decide(&p, &[cand(1, "a", 0, 0), cand(2, "b", 55, 55)], t(60));
        match fire {
            Decision::Fire(events) => {
                assert_eq!(events.len(), 1);
                assert_eq!(events[0].dataset_id, "a");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn continuous_updates_cannot_starve_a_fire_past_max_wait() {
        let p = params(WaitFor::Any, &["a"]);
        // The newest update is always 1 s old, but the oldest unused one is
        // 700 s old: past max_wait_secs (600).
        let c = cand(9, "a", 699, 0);
        assert!(matches!(
            decide(&p, std::slice::from_ref(&c), t(700)),
            Decision::Fire(_)
        ));
        assert_eq!(decide(&p, &[c], t(500)), Decision::Wait);
        let all = params(WaitFor::All, &["a"]);
        assert!(matches!(
            decide(&all, &[cand(9, "a", 699, 0)], t(700)),
            Decision::Fire(_)
        ));
    }

    #[test]
    fn an_all_join_needs_every_dataset_and_a_late_one_still_joins_an_early_update() {
        let p = params(WaitFor::All, &["a", "b"]);
        // Only a has an update: wait, however old it is.
        assert_eq!(decide(&p, &[cand(1, "a", 0, 0)], t(5_000)), Decision::Wait);
        // b arrives 20 minutes after a: a's early update is still found
        // (decide-by-query) and, once b is quiet, both fire.
        let both = [cand(1, "a", 0, 0), cand(2, "b", 1200, 1200)];
        assert_eq!(decide(&p, &both, t(1230)), Decision::Wait);
        match decide(&p, &both, t(1260)) {
            Decision::Fire(events) => {
                let mut ids: Vec<_> = events.iter().map(|e| e.dataset_id.clone()).collect();
                ids.sort();
                assert_eq!(ids, ["a", "b"]);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn an_all_join_ignores_an_update_older_than_within_secs() {
        let mut p = params(WaitFor::All, &["a", "b"]);
        p.within_secs = 600;
        // a is 700 s old: outside the window, so the join is incomplete.
        let both = [cand(1, "a", 0, 0), cand(2, "b", 690, 690)];
        assert_eq!(decide(&p, &both, t(700)), Decision::Wait);
    }

    #[test]
    fn the_chain_depth_is_one_past_the_deepest_update() {
        let events: Vec<PendingEvent> = [(1, 0), (2, 3), (3, 1)]
            .iter()
            .map(|(seq, depth)| PendingEvent::of(&event(*seq, "a", 0, *depth)))
            .collect();
        assert_eq!(fire_depth(&events), 4);
        assert_eq!(fire_depth(&[]), 1);
    }

    fn pending(attempts: u32) -> Pending {
        let events = vec![
            PendingEvent::of(&event(5, "a", 0, 0)),
            PendingEvent::of(&event(7, "b", 0, 2)),
            PendingEvent::of(&event(3, "a", 0, 0)),
        ];
        Pending {
            key: "trig:t:e:0".into(),
            depth: fire_depth(&events),
            events,
            attempts,
            last_attempt_at: None,
            kept: false,
        }
    }

    /// A state written by the release before the v2 pending fields reads, and
    /// writes back byte for byte when nothing new is set: an older replica
    /// and this one can share it (#1190, DSTRIG-M2 / L13, review item 15).
    #[test]
    fn a_v1_state_round_trips_unchanged_and_the_v2_fields_are_additive() {
        for text in [
            include_str!("../../../tests/fixtures/triggers/dataset-state-v1.json"),
            include_str!("../../../tests/fixtures/triggers/dataset-state-v1-idle.json"),
        ] {
            let parsed: State = serde_json::from_str(text).unwrap();
            let want: serde_json::Value = serde_json::from_str(text).unwrap();
            assert_eq!(serde_json::to_value(&parsed).unwrap(), want);
        }
        let parsed: State = serde_json::from_str(include_str!(
            "../../../tests/fixtures/triggers/dataset-state-v1.json"
        ))
        .unwrap();
        let pending = parsed.pending.as_ref().unwrap();
        assert_eq!(
            (pending.attempts, pending.last_attempt_at, pending.kept),
            (2, None, false)
        );
        // Set, the new fields are there; an older reader ignores them.
        let v2 = parsed.attempted_at(t(10)).kept();
        let json = serde_json::to_value(&v2).unwrap();
        assert!(json["pending"]["last_attempt_at"].is_string());
        assert_eq!(json["pending"]["kept"], true);
        assert_eq!(json["pending"]["attempts"], 3);
    }

    /// A frozen v2 state (`last_attempt_at`, `kept` set) reads and writes back
    /// byte for byte, a v1 reader's view of it still decodes, and the
    /// capabilities a writer must wait for are advertised (PR #1194 review).
    #[test]
    fn a_v2_state_is_frozen_and_its_capabilities_are_advertised() {
        let text = include_str!("../../../tests/fixtures/triggers/dataset-state-v2.json");
        let parsed: State = serde_json::from_str(text).unwrap();
        let want: serde_json::Value = serde_json::from_str(text).unwrap();
        assert_eq!(serde_json::to_value(&parsed).unwrap(), want);
        let pending = parsed.pending.as_ref().unwrap();
        assert_eq!(pending.attempts, 3);
        assert!(pending.kept);
        assert_eq!(
            pending.last_attempt_at,
            Some("2027-01-01T00:00:10Z".parse::<DateTime<Utc>>().unwrap())
        );
        // An older release's reader ignores the v2 fields it does not know.
        let mut v1_view = want.clone();
        for key in ["last_attempt_at", "kept"] {
            v1_view["pending"].as_object_mut().unwrap().remove(key);
        }
        let old: State = serde_json::from_value(v1_view).unwrap();
        assert_eq!(old.pending.as_ref().unwrap().last_attempt_at, None);
        for cap in [
            crate::serve::history::CAP_TRIGGER_STATE_V2,
            crate::serve::history::CAP_SHARD_START,
        ] {
            assert!(
                crate::serve::history::INSTANCE_CAPABILITIES.contains(&cap),
                "{cap}"
            );
        }
    }

    #[test]
    fn errors_count_once_per_interval() {
        let st = State::fresh(&params(WaitFor::Any, &["a"]), "e".into(), 0, t(0))
            .with_pending(pending(0));
        let gap = chrono::Duration::seconds(15);
        assert!(st.attempt_due(t(1), gap), "no attempt yet");
        let after = st.attempted_at(t(1));
        assert_eq!(after.pending.as_ref().unwrap().attempts, 1);
        assert!(!after.attempt_due(t(10), gap), "inside the interval");
        assert!(after.attempt_due(t(16), gap));
        // An error that does not count never exhausts the attempts.
        let last = pending(MAX_ATTEMPTS - 1);
        let err = FireOutcome::Error("down".into());
        assert!(matches!(
            settle_counting(&last, &err, true),
            Settle::Error { drop: true, .. }
        ));
        assert!(matches!(
            settle_counting(&last, &err, false),
            Settle::Error { drop: false, .. }
        ));
    }

    #[test]
    fn a_pending_fire_describes_what_it_consumes() {
        let p = pending(0);
        assert_eq!(p.consumed()["a"], 5);
        assert_eq!(p.consumed()["b"], 7);
        assert_eq!(p.upstream_runs(), ["run-7", "run-5", "run-3"]);
        assert_eq!(p.dataset_ids(), ["a", "b"]);
        assert_eq!(p.records(), 30);
        assert_eq!(p.single_uri(), None);
        assert_eq!(p.depth, 3);
        let single = Pending {
            events: vec![PendingEvent::of(&event(5, "a", 0, 0))],
            ..p
        };
        assert_eq!(single.single_uri().as_deref(), Some("file:///a"));
    }

    #[test]
    fn the_state_settles_advancing_used_and_the_generation() {
        let p = params(WaitFor::All, &["a", "b"]);
        let base = State::fresh(&p, "e".into(), 2, t(0));
        let with = base.with_pending(pending(0));
        assert_eq!(with.pending.as_ref().unwrap().key, "trig:t:e:0");
        let done = with.settled(9);
        assert_eq!(done.pending, None);
        assert_eq!(done.generation, 1);
        assert_eq!(done.used_of("a"), 5);
        assert_eq!(done.used_of("b"), 7);
        assert_eq!(done.cursor, 9);
        assert_eq!(done.next_key("t"), "trig:t:e:1");
        // used never moves back.
        let mut high = with.clone();
        high.used.insert("a".into(), 50);
        assert_eq!(high.settled(0).used_of("a"), 50);
        // An attempt counts on the pending fire only.
        assert_eq!(with.attempted().pending.unwrap().attempts, 1);
        assert_eq!(base.attempted(), base);
        // Skipped events are used without a pending fire.
        let skipped = base.skipped(&pending(0).consumed(), 9);
        assert_eq!(skipped.used_of("b"), 7);
        assert_eq!(skipped.generation, 1);
    }

    #[test]
    fn each_fire_outcome_maps_onto_the_pending_fire() {
        let p = pending(0);
        assert_eq!(settle(&p, &FireOutcome::Enqueued("r".into())), Settle::Done);
        assert_eq!(settle(&p, &FireOutcome::Coalesced), Settle::Done);
        assert_eq!(
            settle(&p, &FireOutcome::Failed("gone".into())),
            Settle::Failed("gone".into())
        );
        assert_eq!(
            settle(&p, &FireOutcome::Refused("bad".into())),
            Settle::Failed("bad".into())
        );
        assert_eq!(
            settle(&p, &FireOutcome::Dropped("queue_full")),
            Settle::Keep
        );
        assert_eq!(
            settle(&p, &FireOutcome::Error("db".into())),
            Settle::Error {
                message: "db".into(),
                drop: false
            }
        );
        // The fifth failed attempt drops it.
        assert_eq!(
            settle(&pending(MAX_ATTEMPTS - 1), &FireOutcome::Error("db".into())),
            Settle::Error {
                message: "db".into(),
                drop: true
            }
        );
    }

    #[test]
    fn qualifying_follows_the_filters() {
        let p = params(WaitFor::Any, &["a"]);
        let ok = event(1, "a", 0, 0);
        assert!(qualifies(&p, &ok));
        let mut few = ok.clone();
        few.records = 0;
        assert!(!qualifies(&p, &few));
        let mut dlq = ok.clone();
        dlq.quarantined = 1;
        assert!(!qualifies(&p, &dlq));
        let mut failed = ok.clone();
        failed.run_status = RunStatus::Failed;
        assert!(!qualifies(&p, &failed));
        let lenient = Params {
            require_completed_run: false,
            ..p.clone()
        };
        assert!(qualifies(&lenient, &failed));
        let mut back = ok;
        back.rolled_back = true;
        assert!(!qualifies(&p, &back));
    }

    #[test]
    fn the_state_survives_a_round_trip_and_has_a_stable_key() {
        let p = params(WaitFor::All, &["a"]);
        let s = State::fresh(&p, "e".into(), 1, t(0)).with_pending(pending(2));
        let text = serde_json::to_string(&s).unwrap();
        let back: State = serde_json::from_str(&text).unwrap();
        assert_eq!(back, s);
        assert_eq!(state_key("orders", None), "trigger_dataset:orders");
        assert_eq!(
            state_key("orders", Some("acme")),
            "trigger_dataset:orders:acme"
        );
    }
}
