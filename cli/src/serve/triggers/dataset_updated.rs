//! The `dataset_updated` trigger (#1184): fires when completed runs have
//! written the datasets it watches. The decisions are the pure functions in
//! [`super::dataset_state`]; this watcher reads the dataset events the run
//! history records with every terminal run write, keeps the trigger's state
//! with compare-and-set, and fires through [`super::enqueue`].
//!
//! Every replica polls. A fire is decided once: the replica whose
//! compare-and-set records the `pending` fire in the shared state submits it,
//! and a replica that finds `pending` in the state submits it again with the
//! stored key, so a crash after the CAS or after the submit loses nothing and
//! doubles nothing (the idempotency claim returns the one run).

use super::compiled::CompiledTrigger;
use super::context::TriggerEvent;
use super::dataset_state::{self as ds, Candidate, Decision, Params, Pending, Settle, State};
use super::enqueue::{self, FireOutcome};
use super::health::DatasetTriggerStatus;
use super::metrics;
use super::spec::WaitFor;
use super::watcher::{PollError, Watcher};
use crate::serve::history::{
    CAP_DATASET_EVENTS, CAP_TRIGGER_STATE_V2, EventScope, NewestEvents, RunHistory,
};
use crate::serve::state::ServerState;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Most events one query reads per dataset: the backlog count and the oldest
/// unused update come from it.
const EVENT_PAGE: usize = 1000;

/// The most fires one scope makes in one poll: after a fire is settled the
/// scope is evaluated again, so a backlog is counted true and a leftover or a
/// second ready dataset is not left waiting for an unrelated event (#1190,
/// DSTRIG-M3 / M4). Past it the scope stays busy for the next poll.
const MAX_FIRES_PER_POLL: usize = 8;

/// The most fires a trigger makes per minute on one replica. A loop between
/// triggers runs at most this fast (and `max_chain_depth` bounds each chain);
/// past it a pending fire waits for the next poll instead of submitting
/// (#1190, DSTRIG-M1: the startup refusal of a suspected loop is advisory).
pub const MAX_FIRES_PER_MINUTE: usize = 60;

pub struct DatasetUpdatedWatcher {
    compiled: Arc<CompiledTrigger>,
    name: String,
    params: Params,
    poll: Duration,
    poll_timeout: Option<Duration>,
    /// Every scope has been evaluated since this watcher started.
    swept: bool,
    /// The newest event `seq` the last complete poll saw.
    last_seq: i64,
    /// Scopes with something waiting (a quiet period, a join, a pending
    /// fire), evaluated again whether or not new events arrived.
    busy: BTreeSet<Option<String>>,
    /// The last fire that was refused for good; cleared by the next fire that
    /// goes through.
    last_failure: Option<String>,
    /// References nothing has named, as of the last check.
    never_seen: Vec<String>,
    /// References an event or catalog record has named, for good.
    seen_refs: BTreeSet<String>,
    /// When this replica submitted its recent fires, per tenant scope (for
    /// [`MAX_FIRES_PER_MINUTE`]).
    fire_rate: FireRate,
    /// The pending fire each scope already counted a "kept" outcome for, so
    /// a queue that stays full is counted once, not on every poll.
    kept_noted: BTreeMap<Option<String>, String>,
    cursors: BTreeMap<Option<String>, i64>,
    backlogs: BTreeMap<Option<String>, u64>,
    /// Every live member keeps the v2 pending fields, so attempts and kept
    /// drops are counted cluster-wide (re-read each poll).
    state_v2: bool,
    /// This process's instance id, stamped on every state write.
    writer: String,
    /// One fence per poll (newest `seq` + the database clock), taken the first
    /// time a state must be created in it (#1190, DSTRIG-L4, decision 10).
    fence: Option<(i64, DateTime<Utc>)>,
    /// The database clock at the start of the last complete poll: a state
    /// created for a scope that appeared since starts there (DSTRIG-L11).
    last_sweep_at: Option<DateTime<Utc>>,
    /// A problem with the definition itself (a window longer than retention).
    config_problem: Option<String>,
    /// Scopes whose state another live server's definition owns; this
    /// server skips them (DSTRIG-L10).
    held: BTreeSet<Option<String>>,
}

/// The fire-rate window of each tenant scope of one trigger, and which scopes
/// are in a throttled episode (so one is reported once, not on every poll).
#[derive(Debug, Default)]
struct FireRate {
    fires: BTreeMap<Option<String>, std::collections::VecDeque<Instant>>,
    throttled: BTreeSet<Option<String>>,
}

impl FireRate {
    /// Take a slot for a fire of `scope`: `Ok` when fewer than `limit` fires
    /// started in the last `window`, else `Err(first)` where `first` is true
    /// for the first refusal of an episode.
    fn take(
        &mut self,
        scope: &Option<String>,
        now: Instant,
        limit: usize,
        window: Duration,
    ) -> Result<(), bool> {
        let fires = self.fires.entry(scope.clone()).or_default();
        while fires
            .front()
            .is_some_and(|t| now.saturating_duration_since(*t) >= window)
        {
            fires.pop_front();
        }
        if fires.len() >= limit {
            return Err(self.throttled.insert(scope.clone()));
        }
        fires.push_back(now);
        self.throttled.remove(scope);
        Ok(())
    }
}

/// What reading a scope's state came to.
#[allow(clippy::large_enum_variant)] // short-lived, one per scope per poll
enum Loaded {
    State(State, String),
    /// Another replica moved it first; found again next poll.
    Lost,
    /// A live server with another definition owns it.
    Held,
}

impl DatasetUpdatedWatcher {
    /// A watcher for `compiled`, which must be a `dataset_updated` trigger.
    pub fn new(compiled: Arc<CompiledTrigger>) -> Option<Self> {
        let params = Params::from_kind(&compiled.spec.kind)?;
        let poll = Duration::from_secs(params.poll_interval_secs);
        Some(Self {
            name: compiled.name().to_string(),
            poll_timeout: params.poll_timeout_secs.map(Duration::from_secs),
            params,
            poll,
            compiled,
            swept: false,
            last_seq: 0,
            busy: BTreeSet::new(),
            last_failure: None,
            never_seen: Vec::new(),
            seen_refs: BTreeSet::new(),
            fire_rate: FireRate::default(),
            kept_noted: BTreeMap::new(),
            cursors: BTreeMap::new(),
            backlogs: BTreeMap::new(),
            state_v2: false,
            writer: String::new(),
            fence: None,
            last_sweep_at: None,
            held: BTreeSet::new(),
            config_problem: None,
        })
    }

    /// Count a fire that was kept for a later poll: a drop, once; it has not
    /// fired, so `fired` is not counted (#1190, DSTRIG-L13).
    fn note_kept(&self, outcome: &FireOutcome) {
        if let FireOutcome::Dropped(reason) = outcome {
            metrics::dropped(&self.name, reason);
        }
    }

    /// Report `problem` as a standing problem of the trigger's definition.
    pub fn with_config_problem(mut self, problem: Option<String>) -> Self {
        self.config_problem = problem;
        self
    }

    /// The scopes this trigger runs for: the server, or each tenant of
    /// `tenants:` (an update of tenant `t` fires for `t` only).
    async fn scopes(&self, state: &ServerState) -> Result<Vec<Option<String>>, PollError> {
        enqueue::fire_targets(state, &self.compiled)
            .await
            .map_err(|e| PollError::from(format!("resolving the tenants: {e}")))
    }

    /// The events a scope's runs recorded.
    fn event_scope(scope: &Option<String>) -> EventScope {
        match scope {
            None => EventScope {
                server: true,
                tenants: Vec::new(),
            },
            Some(t) => EventScope {
                server: false,
                tenants: vec![t.clone()],
            },
        }
    }

    /// Every scope's events together, for a question about the trigger as a
    /// whole.
    fn all_scopes(scopes: &[Option<String>]) -> EventScope {
        EventScope {
            server: scopes.iter().any(Option::is_none),
            tenants: scopes.iter().flatten().cloned().collect(),
        }
    }

    /// The scopes to evaluate this poll: all of them until one complete pass
    /// has run; then the ones something is waiting in, plus (when events
    /// arrived) the ones with new events. A server-only trigger has one scope
    /// and is evaluated whenever events arrived; a tenant trigger asks one
    /// question across its tenants rather than reading every tenant's state.
    async fn select_scopes(
        &self,
        history: &dyn RunHistory,
        scopes: &[Option<String>],
        newest_seq: i64,
    ) -> Result<Vec<Option<String>>, PollError> {
        let changed = newest_seq != self.last_seq;
        if !self.swept {
            return Ok(scopes.to_vec());
        }
        if !changed {
            return Ok(scopes
                .iter()
                .filter(|s| self.busy.contains(*s))
                .cloned()
                .collect());
        }
        if scopes.len() <= 1 {
            return Ok(scopes.to_vec());
        }
        let fresh = history
            .dataset_events_after(
                &self.params.datasets,
                &Self::all_scopes(scopes),
                self.last_seq,
                EVENT_PAGE,
            )
            .await
            .map_err(|e| format!("reading dataset events: {e}"))?;
        if fresh.len() >= EVENT_PAGE {
            return Ok(scopes.to_vec());
        }
        let with_events: BTreeSet<Option<String>> = fresh.into_iter().map(|e| e.tenant).collect();
        Ok(scopes
            .iter()
            .filter(|s| with_events.contains(*s) || self.busy.contains(*s))
            .cloned()
            .collect())
    }

    /// Read a scope's stored state, creating it (or resetting it when the
    /// trigger's spec changed and no live server owns the other definition).
    async fn load(
        &mut self,
        state: &ServerState,
        history: &dyn RunHistory,
        key: &str,
        scope: &Option<String>,
    ) -> Result<Loaded, PollError> {
        let stored = history
            .meta_get(key)
            .await
            .map_err(|e| format!("reading the trigger state: {e}"))?;
        let fingerprint = self.params.fingerprint();
        if let Some(text) = &stored {
            match serde_json::from_str::<State>(text) {
                Ok(s) if s.spec == fingerprint => {
                    self.held.remove(scope);
                    return Ok(Loaded::State(s, text.clone()));
                }
                Ok(other) => {
                    // A live server that made the state under another
                    // definition keeps it: resetting it back and forth on
                    // every poll re-fires (`start_at: beginning`) or loses
                    // updates (#1190, DSTRIG-L10).
                    if self.held_by_live_peer(state, history, &other).await {
                        if self.held.insert(scope.clone()) {
                            tracing::warn!(
                                trigger = %self.name,
                                "another server runs a different definition of this trigger; \
                                 this server skips it until that server is gone or restarted"
                            );
                        }
                        return Ok(Loaded::Held);
                    }
                    tracing::info!(
                        trigger = %self.name,
                        "the trigger's datasets or filters changed; its dataset state starts over"
                    );
                }
                Err(e) => tracing::warn!(
                    trigger = %self.name,
                    error = %e,
                    "the stored dataset state is unreadable; it starts over"
                ),
            }
        }
        self.held.remove(scope);
        // A state made after a complete poll starts where that poll left off:
        // an update recorded since by a tenant that only now appeared is new.
        // Before the first complete poll it starts at the fence, one per
        // poll, which waits for terminal writes that already took their seq.
        let (seed_seq, created_at) = match (self.swept, self.last_sweep_at) {
            (true, Some(at)) => (self.last_seq, at),
            _ => match self.fence {
                Some(f) => f,
                None => {
                    let f = history
                        .dataset_events_fence()
                        .await
                        .map_err(|e| format!("reading dataset events: {e}"))?;
                    self.fence = Some(f);
                    f
                }
            },
        };
        let fresh = State::fresh(
            &self.params,
            uuid::Uuid::new_v4().to_string(),
            seed_seq,
            created_at,
        );
        let (won, text) = self.cas(history, key, stored.as_deref(), &fresh).await?;
        Ok(if won {
            Loaded::State(fresh, text)
        } else {
            Loaded::Lost
        })
    }

    /// Whether `other`'s writer is another server that is a live cluster
    /// member and keeps this state format.
    async fn held_by_live_peer(
        &self,
        state: &ServerState,
        history: &dyn RunHistory,
        other: &State,
    ) -> bool {
        let Some(writer) = other.writer.as_deref() else {
            return false;
        };
        let cluster = state.cluster();
        if writer.is_empty() || writer == self.writer || !cluster.enabled() {
            return false;
        }
        let keeps = |m: &crate::serve::history::InstanceRecord| {
            m.instance_id == writer && m.has(CAP_TRIGGER_STATE_V2)
        };
        if cluster.live_members().iter().any(keeps) {
            return true;
        }
        match history.live_instances(cluster.member_ttl()).await {
            Ok(members) => members.iter().any(keeps),
            Err(_) => false,
        }
    }

    /// Move the state from `expected` to `next`, stamped with this instance.
    /// Returns whether this call moved it, and the text written.
    async fn cas(
        &self,
        history: &dyn RunHistory,
        key: &str,
        expected: Option<&str>,
        next: &State,
    ) -> Result<(bool, String), PollError> {
        let mut stamped = next.clone();
        if !self.writer.is_empty() {
            stamped.writer = Some(self.writer.clone());
        }
        let text = serde_json::to_string(&stamped)
            .map_err(|e| PollError::from(format!("encoding the trigger state: {e}")))?;
        let won = history
            .meta_compare_and_set(key, expected, &text)
            .await
            .map_err(|e| format!("updating the trigger state: {e}"))?;
        Ok((won, text))
    }

    /// The newest qualifying update of each watched dataset past its `used`
    /// seq, with when its oldest unused qualifying update was recorded, and
    /// how many wait. The history applies the qualifying filters in the
    /// query, so the oldest is the oldest that qualifies.
    async fn candidates(
        &self,
        history: &dyn RunHistory,
        st: &State,
        scope: &EventScope,
        now: DateTime<Utc>,
    ) -> Result<(Vec<Candidate>, u64), PollError> {
        let unused = history
            .dataset_events_unused(&NewestEvents {
                datasets: self
                    .params
                    .datasets
                    .iter()
                    .map(|d| (d.clone(), st.used_of(d)))
                    .collect(),
                scope: scope.clone(),
                min_records: self.params.min_records,
                max_quarantined: self.params.max_quarantined,
                completed_only: self.params.require_completed_run,
                not_before: st.not_before(&self.params),
                // An `all` join counts its wait from its oldest update inside
                // the window, never from an older leftover (#1190, DSTRIG-L8).
                oldest_floor: if self.params.wait_for == WaitFor::All {
                    i64::try_from(self.params.within_secs)
                        .ok()
                        .and_then(chrono::Duration::try_seconds)
                        .and_then(|d| now.checked_sub_signed(d))
                } else {
                    None
                },
            })
            .await
            .map_err(|e| format!("reading dataset events: {e}"))?;
        let backlog = unused.iter().map(|u| u.waiting).sum();
        let out = unused
            .into_iter()
            .map(|u| Candidate {
                newest: u.newest,
                oldest_at: u.oldest_at,
            })
            .collect();
        Ok((out, backlog))
    }

    /// One scope's poll: evaluate it, and after each fire that settles
    /// evaluate it again, up to [`MAX_FIRES_PER_POLL`]. `Ok(true)` = a run was
    /// started.
    async fn poll_scope(
        &mut self,
        state: &ServerState,
        history: &dyn RunHistory,
        scope: &Option<String>,
        newest_seq: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, PollError> {
        let mut fired = false;
        for pass in 0..MAX_FIRES_PER_POLL {
            if !self
                .poll_scope_once(state, history, scope, newest_seq, now)
                .await?
            {
                return Ok(fired);
            }
            fired = true;
            if pass + 1 == MAX_FIRES_PER_POLL {
                self.busy.insert(scope.clone());
            }
        }
        Ok(fired)
    }

    /// One evaluation of a scope. `Ok(true)` = a run was started (or an
    /// earlier fire of the same key had started it).
    async fn poll_scope_once(
        &mut self,
        state: &ServerState,
        history: &dyn RunHistory,
        scope: &Option<String>,
        newest_seq: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, PollError> {
        let key = ds::state_key(&self.name, scope.as_deref());
        let events = Self::event_scope(scope);
        let (mut st, mut raw) = match self.load(state, history, &key, scope).await? {
            Loaded::State(st, raw) => (st, raw),
            Loaded::Lost | Loaded::Held => {
                self.busy.insert(scope.clone());
                return Ok(false);
            }
        };
        self.cursors.insert(scope.clone(), st.cursor);

        if st.pending.is_none() {
            let (cands, backlog) = self.candidates(history, &st, &events, now).await?;
            self.backlogs.insert(scope.clone(), backlog);
            match ds::decide(&self.params, &cands, now) {
                Decision::Idle => {
                    self.busy.remove(scope);
                    return Ok(false);
                }
                Decision::Wait => {
                    self.busy.insert(scope.clone());
                    return Ok(false);
                }
                Decision::Fire(consumed) => {
                    let depth = ds::fire_depth(&consumed);
                    if depth > self.params.max_chain_depth {
                        return self
                            .refuse_depth(history, &key, &raw, &st, &consumed, depth, newest_seq)
                            .await;
                    }
                    let pending = Pending {
                        key: st.next_key(&self.name),
                        events: consumed,
                        depth,
                        attempts: 0,
                        last_attempt_at: None,
                        kept: false,
                    };
                    let next = st.with_pending(pending);
                    let (won, text) = self.cas(history, &key, Some(&raw), &next).await?;
                    if !won {
                        // Another replica recorded it; it is found next poll.
                        self.busy.insert(scope.clone());
                        return Ok(false);
                    }
                    st = next;
                    raw = text;
                }
            }
        }
        self.finish_pending(
            state, history, scope, &events, &key, st, raw, newest_seq, now,
        )
        .await
    }

    /// A fire past `max_chain_depth` is dropped: its updates are used so the
    /// chain is not re-evaluated forever, and the drop is loud.
    #[allow(clippy::too_many_arguments)]
    async fn refuse_depth(
        &mut self,
        history: &dyn RunHistory,
        key: &str,
        raw: &str,
        st: &State,
        consumed: &[ds::PendingEvent],
        depth: u32,
        newest_seq: i64,
    ) -> Result<bool, PollError> {
        let pending = Pending {
            key: st.next_key(&self.name),
            events: consumed.to_vec(),
            depth,
            attempts: 0,
            last_attempt_at: None,
            kept: false,
        };
        let next = st.skipped(&pending.consumed(), newest_seq);
        let (won, _) = self.cas(history, key, Some(raw), &next).await?;
        if !won {
            // Another replica settled it and reports it.
            return Ok(false);
        }
        metrics::dropped(&self.name, "chain_depth");
        tracing::error!(
            trigger = %self.name,
            depth,
            max_chain_depth = self.params.max_chain_depth,
            datasets = %pending.dataset_ids().join(","),
            upstream_runs = %pending.upstream_runs().join(","),
            "dataset_updated chain is past max_chain_depth; the fire is dropped (a loop between \
             dataset_updated triggers?)"
        );
        Ok(false)
    }

    /// Submit the pending fire and settle the state by the outcome.
    #[allow(clippy::too_many_arguments)]
    async fn finish_pending(
        &mut self,
        state: &ServerState,
        history: &dyn RunHistory,
        scope: &Option<String>,
        events: &EventScope,
        key: &str,
        st: State,
        raw: String,
        newest_seq: i64,
        now: DateTime<Utc>,
    ) -> Result<bool, PollError> {
        let Some(pending) = st.pending.clone() else {
            return Ok(false);
        };
        // An upstream rolled back after it was recorded must not start a run.
        if self.any_rolled_back(history, events, &pending).await? {
            let (won, _) = self
                .cas(history, key, Some(&raw), &st.settled(newest_seq))
                .await?;
            if won {
                metrics::dropped(&self.name, "rolled_back");
                tracing::warn!(
                    trigger = %self.name,
                    upstream_runs = %pending.upstream_runs().join(","),
                    "an upstream run was rolled back before the trigger fired; the fire is dropped"
                );
            }
            self.busy.remove(scope);
            return Ok(false);
        }
        // A trigger that fires faster than the guard allows (a loop between
        // triggers) waits: the pending fire stays and is submitted at a
        // later poll, at most MAX_FIRES_PER_MINUTE a minute.
        if let Err(first) = self.fire_rate.take(
            scope,
            Instant::now(),
            MAX_FIRES_PER_MINUTE,
            Duration::from_secs(60),
        ) {
            // The fire is kept, so it is not a drop: one count and one WARN
            // per throttled episode, not one per poll.
            if first {
                metrics::rate_limited(&self.name);
                tracing::warn!(
                    trigger = %self.name,
                    tenant = scope.as_deref().unwrap_or("-"),
                    limit = MAX_FIRES_PER_MINUTE,
                    "this dataset_updated trigger is firing more than {MAX_FIRES_PER_MINUTE} times \
                     a minute (a loop between triggers?); the fire waits"
                );
            }
            self.busy.insert(scope.clone());
            return Ok(false);
        }
        let event = TriggerEvent::DatasetUpdated {
            key: pending.key.clone(),
            upstream_runs: pending.upstream_runs(),
            dataset_ids: pending.dataset_ids(),
            dataset_uri: pending.single_uri(),
            records: pending.records(),
            depth: pending.depth,
        };
        let fired_at = now.to_rfc3339();
        let outcome =
            enqueue::fire_scoped(state, &self.compiled, &event, &fired_at, scope.as_deref()).await;
        // Every count, ERROR log and tenant notification comes from the
        // replica whose state write settled the outcome: replicas submitting
        // the same pending key each get an answer, but only one decides it.
        // Errors count once per poll interval cluster-wide when every member
        // keeps the timestamp; otherwise (a mixed cluster) per replica poll,
        // as before (#1190, DSTRIG-M2).
        let gap = chrono::Duration::from_std(self.poll).unwrap_or(chrono::Duration::MAX);
        let counts = !self.state_v2 || st.attempt_due(now, gap);
        match ds::settle_counting(&pending, &outcome, counts) {
            Settle::Done => {
                let (won, _) = self
                    .cas(history, key, Some(&raw), &st.settled(newest_seq))
                    .await?;
                self.last_failure = None;
                self.busy.remove(scope);
                if !won {
                    return Ok(false);
                }
                enqueue::note_outcome(state, &self.compiled, &outcome);
                if matches!(outcome, FireOutcome::Enqueued(_))
                    && let Some(at) = pending.newest_at()
                {
                    metrics::upstream_lag(&self.name, (now - at).num_milliseconds() as f64 / 1e3);
                }
                Ok(true)
            }
            Settle::Failed(message) => {
                let (won, _) = self
                    .cas(history, key, Some(&raw), &st.settled(newest_seq))
                    .await?;
                self.last_failure = Some(message.clone());
                self.busy.remove(scope);
                if won {
                    enqueue::note_outcome(state, &self.compiled, &outcome);
                    metrics::dropped(&self.name, "failed");
                    tracing::warn!(
                        trigger = %self.name,
                        error = %message,
                        "a dataset_updated fire was refused for good; the trigger moves past it"
                    );
                    if let Some(t) = scope {
                        enqueue::notify_refused(state, &self.name, t, &message).await;
                    }
                }
                Ok(false)
            }
            Settle::Keep => {
                // Counted once per pending fire, not on every poll of a
                // queue that stays full (#1190, DSTRIG-L13): cluster-wide
                // through the stored mark when every member keeps it, else
                // once per replica.
                if self.state_v2 {
                    if !pending.kept {
                        let (won, _) = self.cas(history, key, Some(&raw), &st.kept()).await?;
                        if won {
                            self.note_kept(&outcome);
                        }
                    }
                } else if self.kept_noted.get(scope) != Some(&pending.key) {
                    self.kept_noted.insert(scope.clone(), pending.key.clone());
                    self.note_kept(&outcome);
                }
                self.busy.insert(scope.clone());
                Ok(false)
            }
            Settle::Error {
                message,
                drop: true,
            } => {
                let (won, _) = self
                    .cas(history, key, Some(&raw), &st.settled(newest_seq))
                    .await?;
                self.busy.remove(scope);
                if won {
                    enqueue::note_outcome(state, &self.compiled, &outcome);
                    metrics::dropped(&self.name, "error");
                    tracing::error!(
                        trigger = %self.name,
                        error = %message,
                        attempts = ds::MAX_ATTEMPTS,
                        "a dataset_updated fire failed {} times; it is dropped",
                        ds::MAX_ATTEMPTS
                    );
                    if let Some(t) = scope {
                        enqueue::notify_refused(state, &self.name, t, &message).await;
                    }
                }
                Err(PollError::fired(message))
            }
            Settle::Error {
                message,
                drop: false,
            } => {
                if counts {
                    let next = if self.state_v2 {
                        st.attempted_at(now)
                    } else {
                        st.attempted()
                    };
                    let (won, _) = self.cas(history, key, Some(&raw), &next).await?;
                    if won {
                        enqueue::note_outcome(state, &self.compiled, &outcome);
                    }
                }
                self.busy.insert(scope.clone());
                Err(PollError::fired(message))
            }
        }
    }

    /// Whether any update the pending fire consumes was rolled back since it
    /// was recorded.
    async fn any_rolled_back(
        &self,
        history: &dyn RunHistory,
        scope: &EventScope,
        pending: &Pending,
    ) -> Result<bool, PollError> {
        // One read for the datasets and the seq range of the pending events,
        // not one per event; an event the page does not show (a full page)
        // falls back to its own lookup (#1190, DSTRIG-L21).
        let Some(min_seq) = pending.events.iter().map(|e| e.seq).min() else {
            return Ok(false);
        };
        let mut datasets: Vec<String> = pending
            .events
            .iter()
            .map(|e| e.dataset_id.clone())
            .collect();
        datasets.sort();
        datasets.dedup();
        let page = history
            .dataset_events_after(&datasets, scope, min_seq - 1, EVENT_PAGE)
            .await
            .map_err(|err| format!("reading dataset events: {err}"))?;
        let on_page: std::collections::HashMap<i64, bool> =
            page.iter().map(|f| (f.seq, f.rolled_back)).collect();
        for e in &pending.events {
            let rolled = match on_page.get(&e.seq) {
                Some(&r) => r,
                None => history
                    .dataset_events_after(std::slice::from_ref(&e.dataset_id), scope, e.seq - 1, 1)
                    .await
                    .map_err(|err| format!("reading dataset events: {err}"))?
                    .first()
                    .is_some_and(|f| f.seq == e.seq && f.rolled_back),
            };
            if rolled {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// References no event and (with the `catalog` feature) no catalog
    /// dataset has ever named: a typo shows instead of silence.
    async fn check_never_seen(
        &mut self,
        history: &dyn RunHistory,
        scopes: &[Option<String>],
    ) -> Result<(), PollError> {
        // Only the references nothing has named yet are looked for, on every
        // poll (one indexed query each); one that was seen stays seen, so a
        // trigger created before its dataset reads healthy on the poll after
        // the first event, not ten minutes later (#1190, DSTRIG-L14 / L15).
        if scopes.is_empty() {
            self.never_seen.clear();
            return Ok(());
        }
        let all = Self::all_scopes(scopes);
        let mut missing = Vec::new();
        for (i, id) in self.params.datasets.iter().enumerate() {
            if self.seen_refs.contains(id) {
                continue;
            }
            let seen_event = !history
                .dataset_events_after(std::slice::from_ref(id), &all, 0, 1)
                .await
                .map_err(|e| format!("reading dataset events: {e}"))?
                .is_empty();
            #[cfg(feature = "catalog")]
            let seen_catalog = history
                .catalog_get_dataset(id)
                .await
                .map_err(|e| format!("reading the catalog: {e}"))?
                .is_some();
            #[cfg(not(feature = "catalog"))]
            let seen_catalog = false;
            if seen_event || seen_catalog {
                self.seen_refs.insert(id.clone());
            } else {
                missing.push(self.params.references[i].clone());
            }
        }
        self.never_seen = missing;
        Ok(())
    }

    fn publish_status(&self, state: &ServerState, held: bool, mixed_cluster: bool) {
        let backlog: u64 = self.backlogs.values().sum();
        metrics::event_backlog(&self.name, backlog);
        metrics::definition_mismatch(&self.name, !self.held.is_empty());
        state.triggers().set_dataset_status(
            &self.name,
            DatasetTriggerStatus {
                cursor: self.cursors.values().copied().max().unwrap_or(0),
                backlog,
                held,
                mixed_cluster,
                never_seen: self.never_seen.clone(),
            },
        );
    }
}

#[async_trait]
impl Watcher for DatasetUpdatedWatcher {
    fn name(&self) -> &str {
        &self.name
    }

    fn kind(&self) -> &'static str {
        "dataset_updated"
    }

    fn poll_interval(&self) -> Duration {
        self.poll
    }

    fn poll_timeout(&self) -> Option<Duration> {
        Some(
            self.poll_timeout
                .unwrap_or_else(|| super::watcher::default_poll_timeout(self.poll)),
        )
    }

    fn standing_problem(&self) -> Option<String> {
        if !self.held.is_empty() {
            return Some(
                "another server runs a different definition of this trigger; this server \
                 skips it until that server is gone or restarted"
                    .into(),
            );
        }
        if let Some(e) = &self.last_failure {
            return Some(format!("the last fire was refused: {e}"));
        }
        if let Some(p) = &self.config_problem {
            return Some(p.clone());
        }
        if !self.never_seen.is_empty() {
            return Some(format!(
                "dataset never seen: {}",
                self.never_seen.join(", ")
            ));
        }
        None
    }

    async fn poll(&mut self, state: &ServerState) -> Result<bool, PollError> {
        let history = state.history();
        self.writer = state.instance_id().to_string();
        self.fence = None;
        let mixed = !crate::runtime::server::members_have(state, CAP_DATASET_EVENTS)
            .await
            .unwrap_or(true);
        // Counting once per interval (and a drop once per cluster) matters
        // only with several replicas polling one state; a single server has
        // one poller, so a poll is an interval. A member that cannot be read
        // is treated as not having the capability: the per-poll counting is
        // the safe side.
        self.state_v2 = state.cluster().enabled()
            && crate::runtime::server::members_have(state, CAP_TRIGGER_STATE_V2)
                .await
                .unwrap_or(false);
        if history.degraded() {
            // Nothing is read or fired while the history is out; the trigger
            // resumes from its stored state when it is back. Not an error.
            metrics::held(&self.name);
            self.publish_status(state, true, mixed);
            return Ok(false);
        }
        let now = history
            .db_now()
            .await
            .map_err(|e| format!("reading the database clock: {e}"))?;
        let scopes = self.scopes(state).await?;
        let newest_seq = history
            .dataset_events_newest_seq()
            .await
            .map_err(|e| format!("reading dataset events: {e}"))?;
        // A tenant that left the scope list leaves the per-scope tables too
        // (#1190, DSTRIG-L12).
        self.backlogs.retain(|s, _| scopes.contains(s));
        self.cursors.retain(|s, _| scopes.contains(s));
        self.busy.retain(|s| scopes.contains(s));
        self.kept_noted.retain(|s, _| scopes.contains(s));
        let to_run = self.select_scopes(&*history, &scopes, newest_seq).await?;
        let mut fired = false;
        let mut failure: Option<PollError> = None;
        for scope in &to_run {
            match self
                .poll_scope(state, &*history, scope, newest_seq, now)
                .await
            {
                Ok(f) => fired |= f,
                Err(e) => {
                    // Evaluated again next poll.
                    self.busy.insert(scope.clone());
                    failure.get_or_insert(e);
                }
            }
        }
        if failure.is_none() {
            self.last_seq = newest_seq;
            self.last_sweep_at = Some(now);
            self.swept = true;
        }
        // A reference check that cannot read is retried next poll; it never
        // hides a fire.
        if let Err(e) = self.check_never_seen(&*history, &scopes).await {
            tracing::warn!(trigger = %self.name, error = %e, "checking the watched references failed");
        }
        self.publish_status(state, false, mixed);
        match failure {
            Some(e) => Err(e),
            None => Ok(fired),
        }
    }
}

#[cfg(test)]
mod rate_tests {
    use super::*;

    /// PR #1194 review (A-6, DSTRIG-M1): the window is per tenant scope, an
    /// episode is reported once, a slot freed by time ends the episode.
    #[test]
    fn the_fire_rate_window_is_per_scope_and_reports_an_episode_once() {
        let mut rate = FireRate::default();
        let (a, b): (Option<String>, Option<String>) = (Some("acme".into()), Some("beta".into()));
        let t0 = Instant::now();
        let window = Duration::from_secs(60);
        assert_eq!(rate.take(&a, t0, 2, window), Ok(()));
        assert_eq!(rate.take(&a, t0, 2, window), Ok(()));
        // A third fire of acme waits; beta is unaffected by acme's fires.
        assert_eq!(rate.take(&a, t0, 2, window), Err(true), "first refusal");
        assert_eq!(rate.take(&a, t0, 2, window), Err(false), "same episode");
        assert_eq!(rate.take(&b, t0, 2, window), Ok(()));
        assert_eq!(rate.take(&None, t0, 2, window), Ok(()));
        // After the window the slots are free again and the episode ends.
        let later = t0 + window;
        assert_eq!(rate.take(&a, later, 2, window), Ok(()));
        assert_eq!(rate.take(&a, later, 2, window), Ok(()));
        assert_eq!(
            rate.take(&a, later, 2, window),
            Err(true),
            "a new episode is reported again"
        );
    }
}
