//! Interrupted rollbacks, as the server remembers them (#1168 O3).
//!
//! A rollback undoes the destination and then rewinds the bookmark; the
//! durable fact that one is in flight is the marker in the pipeline's state
//! store, and that marker is what fences the scope and what completes the
//! rollback. These records are only a *discovery aid* for the server: one
//! `rollback_intent:<run id>` setting per rollback it started, and the list of
//! open ids under `rollback_intents`, kept in the run history. At start and on
//! every lease tick a clustered server finishes the open ones whose run's
//! config it stored; a single server stores no config body (it would put
//! possibly literal credentials in the history for the life of the intent), so
//! it only reports them (`/readyz` `rollbacks_pending`, the gauge) and they are
//! finished through `POST /v1/runs/{id}/rollback` with `resume: true` and the
//! config, or `faucet rollback --resume`.
//!
//! An older replica neither writes nor reads these keys; the marker still
//! fences the scope there, so they are only an index, never the safety.

use crate::serve::error::ServeError;
use crate::serve::state::ServerState;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Open intents the server keeps. A rollback past it is refused, never evicting
/// one that may be the only record of an interrupted undo.
pub const MAX_OPEN_INTENTS: usize = 1000;
/// An intent younger than this is never reaped as stale: its rollback may not
/// have written its marker yet.
pub const STALE_GRACE: chrono::TimeDelta = chrono::TimeDelta::minutes(2);

const INDEX_KEY: &str = "rollback_intents";

/// One rollback the server started.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollbackIntent {
    /// The serve run whose invocation is being undone.
    pub run_id: String,
    /// The invocation's own run id (what the marker is keyed by).
    pub invocation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<String>,
    pub requested_by: String,
    pub requested_at: DateTime<Utc>,
    #[serde(default)]
    pub force: bool,
}

/// An intent's identity: the serve run and the invocation being undone, so
/// two invocations of one multi-row run never share (or hide) one.
fn intent_id(run_id: &str, invocation_id: &str) -> String {
    format!("{run_id}:{invocation_id}")
}

fn intent_key(id: &str) -> String {
    format!("rollback_intent:{id}")
}

fn unavailable(e: impl std::fmt::Display) -> ServeError {
    ServeError::Unavailable(format!("rollback intents: {e}"))
}

/// The ids of the open intents; a read or parse error is an error, never an
/// empty list, so an outage cannot look like "nothing is open" (#1190,
/// SERVE-CORE-L23).
pub async fn read_ids(state: &ServerState) -> Result<Vec<String>, ServeError> {
    match state.history().meta_get(INDEX_KEY).await {
        Ok(Some(text)) => serde_json::from_str(&text)
            .map_err(|e| unavailable(format!("the index is unreadable: {e}"))),
        Ok(None) => Ok(Vec::new()),
        Err(e) => Err(unavailable(e)),
    }
}

/// The ids of the open intents (empty when the history keeps no settings, or
/// cannot be read: use [`read_ids`] to tell the two apart).
pub async fn open_ids(state: &ServerState) -> Vec<String> {
    read_ids(state).await.unwrap_or_default()
}

/// The open intents, oldest first.
pub async fn open(state: &ServerState) -> Vec<RollbackIntent> {
    let mut out = Vec::new();
    for id in open_ids(state).await {
        if let Ok(Some(text)) = state.history().meta_get(&intent_key(&id)).await
            && let Ok(intent) = serde_json::from_str::<RollbackIntent>(&text)
        {
            out.push(intent);
        }
    }
    out.sort_by_key(|i| i.requested_at);
    out
}

/// Change the index with a compare-and-set, retrying a lost race.
async fn update_index(
    state: &ServerState,
    f: impl Fn(&mut Vec<String>) -> Result<bool, ServeError>,
) -> Result<(), ServeError> {
    for _ in 0..5 {
        let raw = state
            .history()
            .meta_get(INDEX_KEY)
            .await
            .map_err(unavailable)?;
        let mut ids: Vec<String> = raw
            .as_deref()
            .and_then(|t| serde_json::from_str(t).ok())
            .unwrap_or_default();
        if !f(&mut ids)? {
            return Ok(());
        }
        let next = serde_json::to_string(&ids).map_err(|e| ServeError::Internal(e.to_string()))?;
        if state
            .history()
            .meta_compare_and_set(INDEX_KEY, raw.as_deref(), &next)
            .await
            .map_err(unavailable)?
        {
            gauge(ids.len());
            return Ok(());
        }
    }
    Err(unavailable("the index kept changing; retry"))
}

/// The open count as this process last saw it (set with the gauge): what
/// `/readyz` shows, so a probe costs no history read (#1190, SERVE-CORE-L3).
static OPEN_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn gauge(open: usize) {
    OPEN_COUNT.store(open, std::sync::atomic::Ordering::Relaxed);
    metrics::gauge!("faucet_serve_rollbacks_pending").set(open as f64);
}

/// The open count of the last read (no history read): at most one lease tick
/// old.
pub fn cached_count() -> usize {
    OPEN_COUNT.load(std::sync::atomic::Ordering::Relaxed)
}

/// Intents a server judged not finishable (their run stored no config, or
/// they are past the automatic limit): not re-read every tick. Keyed by the
/// history they belong to, so several servers in one process stay apart.
fn settled() -> &'static std::sync::Mutex<std::collections::HashSet<(usize, String)>> {
    static SETTLED: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashSet<(usize, String)>>,
    > = std::sync::OnceLock::new();
    SETTLED.get_or_init(Default::default)
}

fn history_key(state: &ServerState) -> usize {
    std::sync::Arc::as_ptr(&state.history()) as *const () as usize
}

/// When each orphaned id (in the index, no record) was first seen missing.
fn orphans()
-> &'static std::sync::Mutex<std::collections::HashMap<(usize, String), std::time::Instant>> {
    static ORPHANS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<(usize, String), std::time::Instant>>,
    > = std::sync::OnceLock::new();
    ORPHANS.get_or_init(Default::default)
}

/// Whether a single server's orphan scan is due (every ten minutes).
fn single_scan_due() -> bool {
    static LAST: std::sync::Mutex<Option<std::time::Instant>> = std::sync::Mutex::new(None);
    let Ok(mut last) = LAST.lock() else {
        return false;
    };
    let due = last.is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(600));
    if due {
        *last = Some(std::time::Instant::now());
    }
    due
}

/// Whether `id` has now been missing its record for [`STALE_GRACE`]; the
/// first sighting starts the clock.
fn orphan_expired(me: usize, id: &str) -> bool {
    let grace = STALE_GRACE.to_std().unwrap_or_default();
    let Ok(mut seen) = orphans().lock() else {
        return false;
    };
    let first = *seen
        .entry((me, id.to_string()))
        .or_insert_with(std::time::Instant::now);
    if first.elapsed() >= grace {
        seen.remove(&(me, id.to_string()));
        true
    } else {
        false
    }
}

/// Remember `intent` before its rollback runs. Refused (503) at
/// [`MAX_OPEN_INTENTS`] when it would be a new one.
pub async fn record(state: &ServerState, intent: &RollbackIntent) -> Result<(), ServeError> {
    let text = serde_json::to_string(intent).map_err(|e| ServeError::Internal(e.to_string()))?;
    state
        .history()
        .meta_put(
            &intent_key(&intent_id(&intent.run_id, &intent.invocation_id)),
            &text,
        )
        .await
        .map_err(unavailable)?;
    let id = intent_id(&intent.run_id, &intent.invocation_id);
    let result = update_index(state, |ids| {
        if ids.contains(&id) {
            return Ok(false);
        }
        if ids.len() >= MAX_OPEN_INTENTS {
            return Err(ServeError::Unavailable(format!(
                "rollback_intents_full: {} interrupted rollbacks are open; finish them with \
                 `faucet rollback --resume` (or POST /v1/runs/{{id}}/rollback with `resume`) \
                 before starting another",
                ids.len()
            )));
        }
        ids.push(id.clone());
        Ok(true)
    })
    .await;
    if let Err(e) = &result {
        // The record goes only when it is certain that the index does not name
        // it: a definite refusal (the list is full), or a re-read that finds
        // the id absent. After an ambiguous error the compare-and-set may
        // have landed, and an index id must always have its record.
        let refused =
            matches!(e, ServeError::Unavailable(m) if m.starts_with("rollback_intents_full"));
        let absent = match read_ids(state).await {
            Ok(ids) => !ids.contains(&id),
            Err(_) => false,
        };
        if refused || absent {
            let _ = state.history().meta_delete(&intent_key(&id)).await;
        }
    }
    result
}

/// Forget the intent of one invocation of `run_id` (its rollback finished, was
/// blocked, failed without leaving a partly applied undo, or its marker is
/// gone). Best effort: a failure leaves it for the next reap.
pub async fn clear(state: &ServerState, run_id: &str, invocation_id: &str) {
    let id = intent_id(run_id, invocation_id);
    let _ = update_index(state, |ids| {
        let before = ids.len();
        ids.retain(|i| *i != id);
        Ok(ids.len() != before)
    })
    .await;
    let _ = state.history().meta_delete(&intent_key(&id)).await;
}

/// Publish the open count (the gauge, and the figure `/readyz` shows).
pub async fn report(state: &ServerState) -> usize {
    match read_ids(state).await {
        Ok(ids) => {
            gauge(ids.len());
            ids.len()
        }
        Err(e) => {
            // An outage keeps the last figure instead of reporting zero.
            metrics::counter!("faucet_serve_rollback_intents_unreadable_total").increment(1);
            tracing::warn!(error = %e, "rollback intents: the index could not be read; keeping the last count");
            cached_count()
        }
    }
}

/// A single server's orphan scan: one read per open intent; an index entry
/// whose record stayed missing for the grace is dropped.
async fn reap_single(state: &ServerState, me: usize, ids: &[String]) {
    for id in ids {
        if let Ok(None) = state.history().meta_get(&intent_key(id)).await
            && orphan_expired(me, id)
        {
            tracing::warn!(id, "reaping a rollback intent whose record is gone");
            let id = id.clone();
            let _ = update_index(state, |ids| {
                let before = ids.len();
                ids.retain(|i| *i != id);
                Ok(ids.len() != before)
            })
            .await;
        }
    }
}

/// Finish the open intents a clustered server can finish (#1168 O3): each one
/// whose run stored its config is completed through the runtime's rollback
/// with `resume` (which itself clears an intent whose failure left no partly
/// applied undo), as the system, under the run's tenant. A completion that
/// fails stays open and is tried again at the next tick; one whose marker is
/// gone (a person finished it) is reaped once it is older than
/// [`STALE_GRACE`]. A single server only reports.
pub async fn resume_open(state: &ServerState) {
    // One read of the index sets the gauge; a single server reads nothing
    // more (it only reports), and a cluster member loads an intent's record
    // only while it might still be finished here (#1190, SERVE-CORE-L12).
    let ids = match read_ids(state).await {
        Ok(ids) => ids,
        Err(e) => {
            metrics::counter!("faucet_serve_rollback_intents_unreadable_total").increment(1);
            tracing::warn!(error = %e, "rollback intents: the index could not be read; keeping the last count");
            return;
        }
    };
    gauge(ids.len());
    let me = history_key(state);
    if let Ok(mut judged) = settled().lock() {
        judged.retain(|(h, id)| *h != me || ids.contains(id));
    }
    if ids.is_empty() {
        return;
    }
    if !state.cluster().enabled() {
        // A single server only reports, and looks for orphans rarely: one
        // read per open intent, off the per-tick path.
        if single_scan_due() {
            reap_single(state, me, &ids).await;
        }
        return;
    }
    let mut open = Vec::new();
    for id in &ids {
        if settled()
            .lock()
            .is_ok_and(|judged| judged.contains(&(me, id.clone())))
        {
            continue;
        }
        match state.history().meta_get(&intent_key(id)).await {
            Ok(Some(text)) => match serde_json::from_str::<RollbackIntent>(&text) {
                Ok(intent) => open.push(intent),
                Err(e) => {
                    // Possibly a newer release's record: never reaped.
                    metrics::counter!("faucet_serve_rollback_intents_unparseable_total")
                        .increment(1);
                    tracing::warn!(id, error = %e, "an open rollback intent is unreadable; leaving it");
                }
            },
            // A record is always written before its index entry, so a missing
            // one is never transient: reaped once it stayed missing for a
            // grace (the index could be the younger half of a racing write).
            Ok(None) => {
                if orphan_expired(me, id) {
                    tracing::warn!(id, "reaping a rollback intent whose record is gone");
                    let id = id.clone();
                    let _ = update_index(state, |ids| {
                        let before = ids.len();
                        ids.retain(|i| *i != id);
                        Ok(ids.len() != before)
                    })
                    .await;
                }
            }
            Err(_) => {}
        }
    }
    open.sort_by_key(|i| i.requested_at);
    let judge = |intent: &RollbackIntent| {
        if let Ok(mut judged) = settled().lock() {
            judged.insert((me, intent_id(&intent.run_id, &intent.invocation_id)));
        }
    };
    for intent in open {
        let rec = match state.history().get(&intent.run_id).await {
            Ok(Some(rec)) => rec,
            Ok(None) => {
                clear(state, &intent.run_id, &intent.invocation_id).await;
                continue;
            }
            Err(_) => continue,
        };
        if rec.config_body.is_none() {
            tracing::warn!(run_id = %intent.run_id, "an interrupted rollback cannot be finished by the server: the run's config is not stored; use `faucet rollback --resume`");
            judge(&intent);
            continue;
        }
        // The same rule as at run start: an undo requested long ago is not
        // finished automatically; a person checks it and resumes it.
        if Utc::now() - intent.requested_at > crate::rollback::MAX_AUTO_AGE {
            tracing::warn!(run_id = %intent.run_id, requested_at = %intent.requested_at, "an interrupted rollback is older than the automatic-completion limit; finish it with `faucet rollback --resume`");
            judge(&intent);
            continue;
        }
        let principal = crate::runtime::Principal::new(
            crate::serve::rbac::AuthContext::system("rollback-resume"),
            crate::runtime::Origin::Trusted,
        );
        let req = crate::serve::handlers::runs::RollbackRequest {
            invocation_id: Some(intent.invocation_id.clone()),
            row: intent.row.clone(),
            resume: true,
            force: intent.force,
            ..Default::default()
        };
        let outcome = match crate::runtime::server::rollback(state, &principal, &intent.run_id, req)
            .await
        {
            Ok(report) if report.outcome.applied || report.blocked() => "done",
            Ok(_) => "stale",
            Err(e) => {
                tracing::error!(run_id = %intent.run_id, error = %e, "completing an interrupted rollback failed; will retry");
                "error"
            }
        };
        metrics::counter!("faucet_serve_rollback_resumes_total", "outcome" => outcome).increment(1);
        // `rollback` clears the intent itself once it finishes or is blocked;
        // a "not applied" answer for an intent past its grace means no marker
        // is left to complete.
        if outcome == "stale" && Utc::now() - intent.requested_at > STALE_GRACE {
            clear(state, &intent.run_id, &intent.invocation_id).await;
        }
    }
}

#[cfg(test)]
mod tests;
