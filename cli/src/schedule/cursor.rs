//! The standalone scheduler's durable cursor, for `schedule.catch_up`
//! (#1168 R345).
//!
//! One JSON document per pipeline, under `{name}::__schedule__`, in the
//! pipeline's own `state:` store. Every change goes through one
//! compare-and-put helper, so two `faucet schedule` processes on one config can
//! never move `last_tick` backwards and one of them wins each tick:
//!
//! * a tick is *claimed* by a compare-and-put that sets `last_tick` to the
//!   tick (and records the claimant) iff the stored `last_tick` is older; the
//!   loser sees a newer `last_tick` and skips the tick. Claiming and advancing
//!   are the same write, so there is no window between them. A crash after the
//!   claim and before the run loses that tick (at most once), and a tick is
//!   never run twice for want of a claim;
//! * at start, [`settle`] counts the ticks that fell due since `last_tick` and
//!   asks for the latest one to run once, recording the range as missed;
//! * the cursor carries a hash of the cron and time zone, so an edited
//!   schedule starts afresh instead of replaying the old cadence.
//!
//! The decision logic is pure ([`settle`]); only the `*_store` functions touch
//! the store.

use crate::error::{CliError, CliResult};
use crate::schedule::compiled::{CompiledSchedule, NextTickError};
use chrono::{DateTime, Utc};
use faucet_core::{FaucetError, StateStore, Value};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Duration;

/// The version this release writes. A newer one is refused, never rewritten.
pub const CURSOR_VERSION: u32 = 1;
/// Ticks counted at most when settling: past it the count is "at least".
pub const MAX_SCAN: u64 = 1000;
/// Missed ranges kept in the cursor, oldest dropped first.
pub const MAX_MISSED: usize = 50;
/// Read-modify-write attempts before a per-tick write gives up.
const UPDATE_ATTEMPTS: u32 = 5;
/// The bound on one store call.
const STORE_CALL: Duration = Duration::from_secs(15);

/// The state key of a pipeline's scheduler cursor.
pub fn cursor_key(pipeline: &str) -> String {
    faucet_core::StateKey::pipeline(pipeline)
        .with_suffix(faucet_core::KeySuffix::Schedule)
        .render()
}

/// A range of ticks that fell due while no scheduler was running.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissedRange {
    /// The first missed tick.
    pub from: DateTime<Utc>,
    /// The last missed tick (the one the catch-up run took, when it ran).
    pub to: DateTime<Utc>,
    /// How many ticks fell in the range.
    pub count: u64,
    /// The count stopped at the scan cap: the real number is at least this.
    #[serde(default)]
    pub at_least: bool,
    /// The latest of them was run once at start.
    #[serde(default)]
    pub caught_up: bool,
}

/// The process that claimed the latest tick.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TickClaim {
    pub tick: DateTime<Utc>,
    pub owner: String,
    pub at: DateTime<Utc>,
}

/// The cursor document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduleCursor {
    pub version: u32,
    /// The latest scheduled tick dispatched or deliberately skipped. Only ever
    /// increases.
    pub last_tick: DateTime<Utc>,
    /// Successful runs, across restarts (`max_runs`).
    #[serde(default)]
    pub successful_runs: u64,
    /// Hash of the cron expression and time zone this cursor belongs to.
    pub cron_hash: String,
    pub timezone: String,
    #[serde(default)]
    pub missed: Vec<MissedRange>,
    /// Who claimed `last_tick`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<TickClaim>,
}

/// Hash of the cron and the time zone: equal for the same schedule.
pub fn schedule_hash(compiled: &CompiledSchedule) -> String {
    let (cron, tz) = compiled.schedule_identity();
    let mut h = Sha256::new();
    h.update(cron.split_whitespace().collect::<Vec<_>>().join(" "));
    h.update([0]);
    h.update(tz);
    h.finalize()[..8]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

impl ScheduleCursor {
    /// A cursor for a schedule that starts counting at `now`.
    pub fn fresh(compiled: &CompiledSchedule, now: DateTime<Utc>) -> Self {
        Self {
            version: CURSOR_VERSION,
            last_tick: now,
            successful_runs: 0,
            cron_hash: schedule_hash(compiled),
            timezone: compiled.schedule_identity().1.to_string(),
            missed: Vec::new(),
            claim: None,
        }
    }

    /// The cursor of a schedule that has no stored one (a first start, or a
    /// reset by a changed cron or time zone). With `start_immediately` it is
    /// seeded one nanosecond below the latest occurrence at or before `now`,
    /// so claiming that occurrence (the immediate run) can win; otherwise it
    /// starts counting at `now` and nothing is missed.
    pub fn for_start(
        compiled: &CompiledSchedule,
        now: DateTime<Utc>,
    ) -> Result<Self, NextTickError> {
        let mut cursor = Self::fresh(compiled, now);
        if compiled.start_immediately
            && let Some(latest) = compiled.latest_tick_at_or_before(now)?
        {
            cursor.last_tick = latest - chrono::Duration::nanoseconds(1);
        }
        Ok(cursor)
    }

    /// Decode a stored value. A cursor written by a newer release, or one that
    /// does not parse, is an error: it is never guessed at.
    pub fn from_value(v: &Value) -> CliResult<Self> {
        let c: Self = serde_json::from_value(v.clone()).map_err(|e| {
            CliError::Config(format!(
                "the schedule cursor in the state store is unreadable ({e}); remove the \
                 `__schedule__` key to start it afresh"
            ))
        })?;
        if c.version > CURSOR_VERSION {
            return Err(CliError::Config(format!(
                "the schedule cursor was written by a newer faucet (version {}, this one reads \
                 {CURSOR_VERSION})",
                c.version
            )));
        }
        Ok(c)
    }

    fn to_value(&self) -> Value {
        serde_json::to_value(self).unwrap_or(Value::Null)
    }

    fn push_missed(&mut self, range: MissedRange) {
        self.missed.push(range);
        let over = self.missed.len().saturating_sub(MAX_MISSED);
        self.missed.drain(..over);
    }
}

/// Why a stored cursor was dropped for a fresh one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResetReason {
    /// The cron or time zone changed since the cursor was written.
    ScheduleChanged,
}

/// What start-up decided from the stored cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settled {
    /// The cursor to hold from here on (equal to the stored one when nothing
    /// changed).
    pub cursor: ScheduleCursor,
    /// The tick to run once now (`${now.*}` = this tick), when any fell due.
    pub dispatch: Option<DateTime<Utc>>,
    /// The range just recorded as missed.
    pub missed: Option<MissedRange>,
    /// The stored cursor belonged to another schedule and was reset.
    pub reset: Option<ResetReason>,
    /// The stored `last_tick` is in the future (the clock moved back): no
    /// catch-up, the cursor is kept.
    pub clock_back: bool,
    /// The latest tick could not be found within the look-back: no catch-up,
    /// the cursor moved to `now`.
    pub lookback_failed: bool,
    /// Another process claimed the catch-up tick between this one's reads.
    pub peer: bool,
}

/// Decide, from the stored cursor and the clock, what start-up does. Pure.
///
/// * no cursor: the schedule has not run here before; nothing is "missed";
/// * a different cron or time zone: the stored position belongs to another
///   cadence, so start afresh without catching up;
/// * `last_tick` after `now`: the clock moved back; keep the cursor;
/// * otherwise the ticks in `(last_tick, now]` are counted (capped); if there
///   are any the *latest* is the one to run, and the range is recorded.
pub fn settle(
    stored: Option<&ScheduleCursor>,
    compiled: &CompiledSchedule,
    now: DateTime<Utc>,
    owner: &str,
) -> Result<Settled, NextTickError> {
    let none = |cursor: ScheduleCursor| Settled {
        cursor,
        dispatch: None,
        missed: None,
        reset: None,
        clock_back: false,
        lookback_failed: false,
        peer: false,
    };
    let Some(stored) = stored else {
        return Ok(none(ScheduleCursor::for_start(compiled, now)?));
    };
    let fresh = ScheduleCursor::fresh(compiled, now);
    if stored.cron_hash != fresh.cron_hash || stored.timezone != fresh.timezone {
        return Ok(Settled {
            reset: Some(ResetReason::ScheduleChanged),
            ..none(ScheduleCursor::for_start(compiled, now)?)
        });
    }
    if stored.last_tick > now {
        return Ok(Settled {
            clock_back: true,
            ..none(stored.clone())
        });
    }
    let (count, capped) = compiled.count_ticks(stored.last_tick, now, MAX_SCAN)?;
    if count == 0 {
        return Ok(none(stored.clone()));
    }
    let latest = compiled.latest_tick_at_or_before(now)?;
    let first = compiled.try_next_after(stored.last_tick)?;
    let (Some(latest), Some(first)) = (latest, first) else {
        let mut cursor = stored.clone();
        cursor.last_tick = now;
        return Ok(Settled {
            lookback_failed: true,
            ..none(cursor)
        });
    };
    if latest <= stored.last_tick {
        return Ok(none(stored.clone()));
    }
    let range = MissedRange {
        from: first,
        to: latest,
        count,
        at_least: capped,
        caught_up: true,
    };
    let mut cursor = stored.clone();
    cursor.last_tick = latest;
    cursor.claim = Some(TickClaim {
        tick: latest,
        owner: owner.to_string(),
        at: now,
    });
    cursor.push_missed(range.clone());
    Ok(Settled {
        cursor,
        dispatch: Some(latest),
        missed: Some(range),
        reset: None,
        clock_back: false,
        lookback_failed: false,
        peer: false,
    })
}

/// The result of claiming one tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claim {
    /// This process owns the tick.
    Won,
    /// Another process has it (the stored `last_tick` is at or past it).
    Peer,
}

fn store_error(what: &str, e: FaucetError) -> CliError {
    CliError::Internal(format!("schedule cursor: {what}: {e}"))
}

async fn timed<T>(
    what: &str,
    f: impl std::future::Future<Output = Result<T, FaucetError>>,
) -> CliResult<T> {
    match tokio::time::timeout(STORE_CALL, f).await {
        Ok(r) => r.map_err(|e| store_error(what, e)),
        Err(_) => Err(CliError::Internal(format!(
            "schedule cursor: {what}: the state store did not answer within {}s",
            STORE_CALL.as_secs()
        ))),
    }
}

/// Read the stored cursor: the raw value (the compare-and-put token) and its
/// decoded form.
async fn read(store: &dyn StateStore, key: &str) -> CliResult<Option<(Value, ScheduleCursor)>> {
    match timed("read", store.get(key)).await? {
        None => Ok(None),
        Some(raw) => {
            let c = ScheduleCursor::from_value(&raw)?;
            Ok(Some((raw, c)))
        }
    }
}

/// One read-modify-write of the cursor: `f` maps the stored cursor (or `None`)
/// to the one to store (`None` = leave it); a lost compare-and-put re-reads
/// and calls `f` again, up to [`UPDATE_ATTEMPTS`] times. Returns the cursor
/// `f` last saw and whether `f` wrote one.
pub async fn update<F>(
    store: &dyn StateStore,
    key: &str,
    mut f: F,
) -> CliResult<(Option<ScheduleCursor>, bool)>
where
    F: FnMut(Option<&ScheduleCursor>) -> Option<ScheduleCursor>,
{
    for _ in 0..UPDATE_ATTEMPTS {
        let stored = read(store, key).await?;
        let seen = stored.as_ref().map(|(_, c)| c.clone());
        let Some(next) = f(seen.as_ref()) else {
            return Ok((seen, false));
        };
        let expected = stored.as_ref().map(|(raw, _)| raw);
        let wrote = timed(
            "compare-and-put",
            store.compare_and_put(key, expected, &next.to_value()),
        )
        .await?;
        if wrote {
            return Ok((Some(next), true));
        }
    }
    Err(CliError::Internal(format!(
        "schedule cursor: {UPDATE_ATTEMPTS} writes lost to another process in a row"
    )))
}

/// Start-up: read the cursor, [`settle`] it, and store the result, retrying
/// from a fresh read when another process wrote first (it then claimed the
/// catch-up tick, so this one finds nothing missed). A store that never
/// answers, or one without atomic compare-and-put, is an error: the caller
/// fails closed rather than start without knowing what was missed.
pub async fn settle_store(
    store: &dyn StateStore,
    key: &str,
    compiled: &CompiledSchedule,
    now: DateTime<Utc>,
    owner: &str,
) -> CliResult<Settled> {
    if !store.supports_compare_and_put() {
        return Err(CliError::Config(
            "schedule.catch_up needs a state store with atomic compare-and-put (file, redis or \
             postgres); this one has none"
                .into(),
        ));
    }
    let mut outcome: Option<Result<Settled, NextTickError>> = None;
    let mut dispatched_once = false;
    update(store, key, |stored| {
        let settled = settle(stored, compiled, now, owner);
        let mut next = None;
        if let Ok(s) = &settled {
            dispatched_once |= s.dispatch.is_some();
            if stored != Some(&s.cursor) {
                next = Some(s.cursor.clone());
            }
        }
        outcome = Some(settled);
        next
    })
    .await?;
    let mut settled = outcome
        .expect("update calls the closure at least once")
        .map_err(|e| CliError::Internal(format!("schedule: cannot settle missed ticks: {e}")))?;
    // This process computed a catch-up tick, lost the write, and found the
    // tick claimed when it read again.
    settled.peer = dispatched_once && settled.dispatch.is_none();
    Ok(settled)
}

/// Claim `tick`: set `last_tick` to it iff the stored one is older.
/// `Claim::Peer` when another process already holds it. A cursor that vanished
/// (the key was deleted) is recreated at this tick.
pub async fn claim_tick(
    store: &dyn StateStore,
    key: &str,
    compiled: &CompiledSchedule,
    tick: DateTime<Utc>,
    owner: &str,
    now: DateTime<Utc>,
) -> CliResult<Claim> {
    let (_, wrote) = update(store, key, |stored| {
        let mut next = match stored {
            Some(c) if c.last_tick >= tick => return None,
            Some(c) => c.clone(),
            None => ScheduleCursor::fresh(compiled, tick),
        };
        next.last_tick = tick;
        next.claim = Some(TickClaim {
            tick,
            owner: owner.to_string(),
            at: now,
        });
        Some(next)
    })
    .await?;
    Ok(if wrote { Claim::Won } else { Claim::Peer })
}

/// Count one successful run in the cursor, re-reading so it never clobbers a
/// newer `last_tick`. Returns the new total.
pub async fn record_success(
    store: &dyn StateStore,
    key: &str,
    compiled: &CompiledSchedule,
    now: DateTime<Utc>,
) -> CliResult<u64> {
    let (c, _) = update(store, key, |stored| {
        let mut next = stored
            .cloned()
            .unwrap_or_else(|| ScheduleCursor::fresh(compiled, now));
        next.successful_runs += 1;
        Some(next)
    })
    .await?;
    Ok(c.map_or(0, |c| c.successful_runs))
}

/// After a reload: when the cron or time zone changed, replace the cursor with
/// a fresh one (no catch-up). Returns whether it was reset.
pub async fn reset_if_changed(
    store: &dyn StateStore,
    key: &str,
    compiled: &CompiledSchedule,
    now: DateTime<Utc>,
) -> CliResult<bool> {
    let hash = schedule_hash(compiled);
    let tz = compiled.schedule_identity().1.to_string();
    let (_, wrote) = update(store, key, |stored| match stored {
        Some(c) if c.cron_hash != hash || c.timezone != tz => {
            Some(ScheduleCursor::fresh(compiled, now))
        }
        _ => None,
    })
    .await?;
    Ok(wrote)
}

/// The successful runs recorded in the stored cursor (0 when none).
pub async fn stored_successes(store: &dyn StateStore, key: &str) -> CliResult<u64> {
    Ok(read(store, key)
        .await?
        .map_or(0, |(_, c)| c.successful_runs))
}

/// Retry `f` with backoff until it succeeds or `total` has passed: 1 s first,
/// doubling to `cap`. Absorbs a rolling restart of the state store; one that
/// stays down longer fails the caller.
pub async fn retry_window<T, Fut>(
    total: Duration,
    first: Duration,
    cap: Duration,
    mut f: impl FnMut() -> Fut,
) -> CliResult<T>
where
    Fut: std::future::Future<Output = CliResult<T>>,
{
    let started = tokio::time::Instant::now();
    let mut delay = first;
    loop {
        match f().await {
            Ok(v) => return Ok(v),
            // A config problem will not pass on its own.
            Err(e @ CliError::Config(_)) => return Err(e),
            Err(e) if started.elapsed() + delay > total => return Err(e),
            Err(e) => {
                tracing::warn!(error = %e, retry_in_secs = delay.as_secs_f64(), "schedule cursor: state store unavailable; retrying");
                // The start-up wait for a state store that is down, before the
                // scheduler (and any CallContext) exists.
                #[allow(clippy::disallowed_methods)]
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(cap);
            }
        }
    }
}

/// The state store kinds whose `compare_and_put` is atomic.
const CAS_STORE_KINDS: [&str; 3] = ["file", "redis", "postgres"];

/// `schedule.catch_up` needs a durable store, the same one for every row, and
/// is refused otherwise (#1168 R345): started without one it could not know
/// what was missed.
pub fn check_catch_up(cfg: &crate::config::PipelineConfig) -> CliResult<()> {
    let Some(spec) = &cfg.schedule else {
        return Ok(());
    };
    if !spec.catch_up {
        return Ok(());
    }
    let Some(state) = &cfg.pipeline.state else {
        return Err(CliError::Config(
            "schedule.catch_up needs a durable `state:` block (a file, redis or postgres store): \
             the cursor of missed ticks lives there"
                .into(),
        ));
    };
    if state.kind == "memory" {
        return Err(CliError::Config(
            "schedule.catch_up needs a durable `state:` block; `memory` is lost at every \
             restart, which is exactly when ticks are missed (use file, redis or postgres)"
                .into(),
        ));
    }
    // Refused here, at load and in `faucet validate`, not only when the store
    // is first used: the built-in stores with an atomic compare-and-put.
    if !CAS_STORE_KINDS.contains(&state.kind.as_str()) {
        return Err(CliError::Config(format!(
            "schedule.catch_up needs a state store with atomic compare-and-put ({}); `{}` has none",
            CAS_STORE_KINDS.join(", "),
            state.kind
        )));
    }
    let same = |a: &crate::config::StateStoreSpec, b: &crate::config::StateStoreSpec| {
        a.kind == b.kind && a.config == b.config
    };
    for row in &cfg.matrix {
        if let Some(rs) = &row.state
            && !same(rs, state)
        {
            return Err(CliError::Config(format!(
                "schedule.catch_up keeps one cursor in `pipeline.state`, but matrix row '{}' \
                 overrides `state:` with a different store; give every row the same store",
                row.id.as_deref().unwrap_or("?")
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
