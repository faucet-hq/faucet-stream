//! In-flight run registry. Tracks per-run cancellation tokens and the queue /
//! in-flight counters that drive backpressure (429), the `faucet_serve_runs_*`
//! gauges, `/readyz`, and the shutdown drain. A "queued" run is one that has been
//! spawned but has not yet acquired an execution permit.

use crate::serve::history::{ClaimToken, LeaseKey};
use dashmap::DashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// The unique registry key for a shard's cancel token. Keeping it distinct from
/// the parent run's key (which is the bare run id) lets `cancel_run_shards` fire
/// all of a run's shard tokens via a `{run_id}::` prefix scan without colliding
/// with the run's own token.
pub(crate) fn shard_key(run_id: &str, shard_id: &str) -> String {
    format!("{run_id}::{shard_id}")
}

/// One local execution registered under a key: the claim it runs under
/// (`None`: a single-server run, whose row is never claimed) and its token.
struct Entry {
    claim: Option<ClaimToken>,
    token: CancellationToken,
}

pub struct Registry {
    /// Every live execution by key. A key holds several entries only while a
    /// superseded attempt of a re-claimed row is still winding down (#1168,
    /// R25): the scans below still see it, so the lease fence, the lease-lost
    /// poll and the output GC keep accounting for what is still writing.
    tokens: DashMap<String, Vec<Entry>>,
    /// The tenant of each registered run, so a cancel can check who may see
    /// it without the run history (#1050).
    tenants: DashMap<String, Option<String>>,
    /// Claims taken with [`Registry::try_register`], by id.
    claims: DashMap<String, u64>,
    next_claim: AtomicU64,
    queued: AtomicUsize,
    in_flight: AtomicUsize,
    max_queued: usize,
    drained: Arc<Notify>,
    /// Operations running inline in a request (rollback, verify repair, DLQ
    /// replay) that the shutdown drain must also wait for (#1168, R407).
    inline: Arc<AtomicUsize>,
}

/// A running inline operation (rollback, verify repair, DLQ replay). While it
/// is alive [`Registry::wait_drained`] does not resolve. Created in the request
/// frame and moved into the detached task, so a client that disconnects
/// cannot remove it.
pub struct InlineGuard {
    count: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl Drop for InlineGuard {
    fn drop(&mut self) {
        let _ = self
            .count
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                Some(n.saturating_sub(1))
            });
        self.drained.notify_waiters();
    }
}

impl Registry {
    pub fn new(max_queued: usize) -> Self {
        Self {
            tokens: DashMap::new(),
            tenants: DashMap::new(),
            claims: DashMap::new(),
            next_claim: AtomicU64::new(1),
            queued: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            max_queued: max_queued.max(1),
            drained: Arc::new(Notify::new()),
            inline: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Reserve a queue slot. Returns `true` if a slot was reserved, or `false`
    /// if the queue is full. Atomic against concurrent submits: one
    /// `AtomicUsize::try_update` compare-and-swap loop.
    pub fn try_reserve(&self) -> bool {
        self.queued
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                (cur < self.max_queued).then_some(cur + 1)
            })
            .is_ok()
    }

    /// Release a slot reserved by `try_reserve` that will not be spawned
    /// (idempotency replay/conflict).
    pub fn release_reservation(&self) {
        self.dec_queued();
    }

    pub fn register(&self, run_id: String, token: CancellationToken) {
        self.tokens
            .insert(run_id, vec![Entry { claim: None, token }]);
    }

    /// Register `token` for `claim` under `key`. An execution of the same key
    /// under another claim is a stale attempt of a re-claimed row: it is
    /// cancelled now and kept until its own guard drops it.
    fn supersede(&self, key: String, claim: Option<&ClaimToken>, token: CancellationToken) {
        let mut entries = self.tokens.entry(key).or_default();
        for old in entries.iter() {
            if old.claim.as_ref() != claim {
                old.token.cancel();
                crate::serve::metrics::record_stale_attempt("superseded");
            }
        }
        entries.retain(|e| e.claim.as_ref() != claim);
        entries.push(Entry {
            claim: claim.cloned(),
            token,
        });
    }

    /// Drop the entry of `claim` under `key`; the key goes with its last entry.
    fn remove_entry(&self, key: &str, claim: Option<&ClaimToken>) -> bool {
        let Some(mut entries) = self.tokens.get_mut(key) else {
            return false;
        };
        entries.retain(|e| e.claim.as_ref() != claim);
        let empty = entries.is_empty();
        drop(entries);
        if empty {
            self.tokens.remove_if(key, |_, v| v.is_empty());
        }
        empty
    }

    /// [`register`](Self::register) a run with the tenant it belongs to.
    pub fn register_run(&self, run_id: String, token: CancellationToken, tenant: Option<String>) {
        self.tenants.insert(run_id.clone(), tenant);
        self.register(run_id, token);
    }

    /// [`register_run`](Self::register_run) for a run claimed under `claim`
    /// (the cluster claim path): registered synchronously by the claim loop
    /// (#1168, R24/R25).
    pub fn register_run_claimed(
        &self,
        run_id: String,
        token: CancellationToken,
        tenant: Option<String>,
        claim: &ClaimToken,
    ) {
        self.tenants.insert(run_id.clone(), tenant);
        self.supersede(run_id, Some(claim), token);
    }

    /// The tenant of a run this instance runs: `None` when it is not here.
    pub fn tenant_of(&self, run_id: &str) -> Option<Option<String>> {
        self.tenants.get(run_id).map(|t| t.clone())
    }

    /// Queued → running: the run acquired its execution permit.
    pub fn mark_running(&self) {
        // Increment first: a drain check between the two steps must see the run
        // as queued or in flight, never neither (#1168, R408).
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        self.dec_queued();
    }

    /// Count one inline operation until the returned guard drops (#1168, R407).
    pub fn begin_inline(&self) -> InlineGuard {
        self.inline.fetch_add(1, Ordering::SeqCst);
        InlineGuard {
            count: Arc::clone(&self.inline),
            drained: Arc::clone(&self.drained),
        }
    }

    /// Inline operations still running.
    pub fn inline_ops(&self) -> usize {
        self.inline.load(Ordering::SeqCst)
    }

    /// Running transition for a run that never occupied a local queue slot (the
    /// cluster claim path: `submit` writes Pending + releases its reservation, so
    /// no queued slot exists to consume). Only bumps `in_flight`.
    pub fn mark_running_unqueued(&self) {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
    }

    /// Running → terminal: drop the token and wake any shutdown drain waiter.
    pub fn mark_finished(&self, run_id: &str) {
        self.mark_finished_claimed(run_id, None);
    }

    /// [`mark_finished`](Self::mark_finished) for the attempt that ran under
    /// `claim`: only its own entry goes, so a stale attempt's cleanup cannot
    /// drop the live attempt's token (#1168, R25).
    pub fn mark_finished_claimed(&self, run_id: &str, claim: Option<&ClaimToken>) {
        self.dec_in_flight();
        if self.remove_entry(run_id, claim) {
            self.tenants.remove(run_id);
        }
        self.drained.notify_waiters();
    }

    /// Queued → terminal: a run was cancelled (or the server shut down) while
    /// still waiting for an execution permit, so it never became in-flight.
    /// Release its **queue** slot (not `in_flight`), drop the token, and wake any
    /// drain waiter. Distinct from [`Self::mark_finished`], which decrements
    /// `in_flight` (#146 R: a cancel on a queued run now takes effect at once).
    pub fn mark_queued_cancelled(&self, run_id: &str) {
        self.dec_queued();
        self.tokens.remove(run_id);
        self.tenants.remove(run_id);
        self.drained.notify_waiters();
    }

    /// Saturating decrement of `queued` (never wraps below 0 — a wrap to
    /// usize::MAX would permanently fail `try_reserve` and wedge the server).
    fn dec_queued(&self) {
        let _ = self
            .queued
            .try_update(Ordering::AcqRel, Ordering::Acquire, |q| {
                Some(q.saturating_sub(1))
            });
    }

    /// Saturating decrement of `in_flight`.
    fn dec_in_flight(&self) {
        let _ = self
            .in_flight
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                Some(n.saturating_sub(1))
            });
    }

    /// Whether a token is registered under `id`.
    pub fn is_registered(&self, id: &str) -> bool {
        self.tokens.contains_key(id)
    }

    /// Register `token` under `id` only when nothing is registered there,
    /// atomically: two requests racing for one id cannot both get it. The
    /// returned claim releases exactly this registration
    /// ([`release_claim`](Self::release_claim)); `None` when `id` is taken.
    pub fn try_register(&self, id: String, token: CancellationToken) -> Option<u64> {
        match self.tokens.entry(id.clone()) {
            dashmap::mapref::entry::Entry::Occupied(_) => None,
            dashmap::mapref::entry::Entry::Vacant(slot) => {
                let claim = self.next_claim.fetch_add(1, Ordering::Relaxed);
                self.claims.insert(id, claim);
                slot.insert(vec![Entry { claim: None, token }]);
                Some(claim)
            }
        }
    }

    /// Drop the registration [`try_register`](Self::try_register) returned
    /// `claim` for — and nothing registered under `id` since.
    pub fn release_claim(&self, id: &str, claim: u64) {
        if self.claims.remove_if(id, |_, c| *c == claim).is_some() {
            self.tokens.remove(id);
        }
    }

    /// Drop the token registered under `id` without touching the queue /
    /// in-flight counters — for inline work (a DLQ replay, #871) that never
    /// took a queue slot.
    pub fn deregister(&self, id: &str) {
        self.tokens.remove(id);
    }

    /// Cancel a live run. Returns `true` if a live token existed.
    pub fn cancel(&self, run_id: &str) -> bool {
        if let Some(entries) = self.tokens.get(run_id) {
            entries.iter().for_each(|e| e.token.cancel());
            !entries.is_empty()
        } else {
            false
        }
    }

    /// Cancel only the execution of `key` that runs under `claim` (the lease
    /// fence found it lost): another claim of the same row is untouched.
    pub fn cancel_claim(&self, key: &str, claim: Option<&ClaimToken>) -> bool {
        let mut fired = false;
        if let Some(entries) = self.tokens.get(key) {
            for e in entries.iter().filter(|e| e.claim.as_ref() == claim) {
                e.token.cancel();
                fired = true;
            }
        }
        fired
    }

    /// Register a shard's cancel token under a per-shard key (`{run_id}::{shard_id}`).
    /// Separate from a run's token so a sharded run's shards each get their own
    /// cooperative-cancel signal (Mode B, #230 / F10).
    pub fn register_shard(&self, run_id: &str, shard_id: &str, token: CancellationToken) {
        self.tokens.insert(
            shard_key(run_id, shard_id),
            vec![Entry { claim: None, token }],
        );
    }

    /// [`register_shard`](Self::register_shard) for a shard claimed under
    /// `claim`, as [`register_run_claimed`](Self::register_run_claimed).
    pub fn register_shard_claimed(
        &self,
        run_id: &str,
        shard_id: &str,
        token: CancellationToken,
        claim: &ClaimToken,
    ) {
        self.supersede(shard_key(run_id, shard_id), Some(claim), token);
    }

    /// Drop a token by key without touching the queue/in-flight counters. Used to
    /// remove a finished shard's token (shard accounting is separate from the
    /// parent run's `in_flight`, so [`Self::mark_finished`] is not appropriate).
    pub fn deregister_shard(&self, run_id: &str, shard_id: &str) {
        self.remove_entry(&shard_key(run_id, shard_id), None);
    }

    /// A claimed shard began executing: bump `in_flight` so the shutdown drain
    /// (`wait_drained` + `shutdown.cancel()`) accounts for it. Without this,
    /// running Mode-B shards are invisible to `wait_drained`, so SIGTERM sees
    /// `in_flight == 0`, `shutdown.cancel()` never fires, and the detached shard
    /// tasks are hard-dropped mid-write with no cooperative flush (audit #321
    /// H5). Pairs with [`Self::mark_shard_finished`].
    pub fn mark_shard_running(&self) {
        self.in_flight.fetch_add(1, Ordering::AcqRel);
    }

    /// A shard reached a terminal state: decrement `in_flight`, drop its token,
    /// and wake any drain waiter. The shard-specific analogue of
    /// [`Self::mark_finished`].
    pub fn mark_shard_finished(&self, run_id: &str, shard_id: &str) {
        self.mark_shard_finished_claimed(run_id, shard_id, None);
    }

    /// [`mark_shard_finished`](Self::mark_shard_finished) for the attempt that
    /// ran under `claim`.
    pub fn mark_shard_finished_claimed(
        &self,
        run_id: &str,
        shard_id: &str,
        claim: Option<&ClaimToken>,
    ) {
        self.dec_in_flight();
        self.remove_entry(&shard_key(run_id, shard_id), claim);
        self.drained.notify_waiters();
    }

    /// Fire every registered shard token whose key belongs to `run_id` (key
    /// prefix `{run_id}::`). Returns how many tokens were fired. Drives a
    /// cross-instance cancel of a sharded run: the claim loop calls this for each
    /// run id returned by `pending_shard_cancellations` (F10).
    pub fn cancel_run_shards(&self, run_id: &str) -> usize {
        let prefix = format!("{run_id}::");
        let mut fired = 0usize;
        for entry in self.tokens.iter() {
            if entry.key().starts_with(&prefix) {
                entry.value().iter().for_each(|e| e.token.cancel());
                fired += entry.value().len();
            }
        }
        fired
    }

    /// Whether any shard of `run_id` is still registered on this instance.
    pub fn has_run_shards(&self, run_id: &str) -> bool {
        let prefix = format!("{run_id}::");
        self.tokens.iter().any(|e| e.key().starts_with(&prefix))
    }

    /// Fire every live run and shard token. Returns how many were fired.
    pub fn cancel_all(&self) -> usize {
        let mut fired = 0usize;
        for entry in self.tokens.iter() {
            entry.value().iter().for_each(|e| e.token.cancel());
            fired += entry.value().len();
        }
        fired
    }

    /// Every live execution: its key (a run id, or `{run_id}::{shard_id}`
    /// for a shard) and the claim it runs under. A superseded attempt that is
    /// still winding down is included.
    pub fn live_claims(&self) -> Vec<LeaseKey> {
        self.tokens
            .iter()
            .flat_map(|e| {
                let key = e.key().clone();
                e.value()
                    .iter()
                    .map(|entry| LeaseKey {
                        key: key.clone(),
                        claim: entry.claim.clone(),
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Run ids with a live cancellation token — i.e. runs this instance has
    /// registered and not yet finished.
    ///
    /// Used by the local-output GC (#587) to skip files a run is still writing:
    /// deleting an output mid-write would corrupt it. Shard entries are keyed
    /// `{run_id}::{shard_id}`, so the prefix before `::` is taken — a shard being
    /// live makes its parent run live for this purpose, which is what the
    /// sweeper needs.
    pub fn live_run_ids(&self) -> std::collections::BTreeSet<String> {
        self.tokens
            .iter()
            .map(|e| {
                let key = e.key();
                match key.split_once("::") {
                    Some((run_id, _shard)) => run_id.to_string(),
                    None => key.clone(),
                }
            })
            .collect()
    }

    pub fn queued(&self) -> usize {
        self.queued.load(Ordering::Acquire)
    }

    pub fn in_flight(&self) -> usize {
        self.in_flight.load(Ordering::Acquire)
    }

    pub fn is_full(&self) -> bool {
        self.queued() >= self.max_queued
    }

    /// Resolve once no run is queued or in flight. Arms the notification *before*
    /// re-checking so a transition can't be missed.
    pub async fn wait_drained(&self) {
        loop {
            if self.is_idle() {
                return;
            }
            let notified = self.drained.notified();
            if self.is_idle() {
                return;
            }
            notified.await;
        }
    }

    /// Resolve once no inline operation is running.
    pub async fn wait_inline_drained(&self) {
        loop {
            if self.inline_ops() == 0 {
                return;
            }
            let notified = self.drained.notified();
            if self.inline_ops() == 0 {
                return;
            }
            notified.await;
        }
    }

    fn is_idle(&self) -> bool {
        self.queued() == 0 && self.in_flight() == 0 && self.inline_ops() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::history::ClaimToken;

    #[test]
    fn a_claim_is_exclusive_and_releases_only_itself() {
        let r = Registry::new(4);
        let first = r
            .try_register("x".into(), CancellationToken::new())
            .unwrap();
        assert!(
            r.try_register("x".into(), CancellationToken::new())
                .is_none()
        );
        r.release_claim("x", first + 1);
        assert!(r.is_registered("x"));
        r.release_claim("x", first);
        assert!(!r.is_registered("x"));
        let second = r
            .try_register("x".into(), CancellationToken::new())
            .unwrap();
        r.release_claim("x", first);
        assert!(
            r.is_registered("x"),
            "a stale claim must not drop a newer one"
        );
        r.release_claim("x", second);
        assert!(!r.is_registered("x"));

        let r = std::sync::Arc::new(Registry::new(4));
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(16));
        let won: usize = (0..16)
            .map(|_| {
                let (r, b) = (r.clone(), barrier.clone());
                std::thread::spawn(move || {
                    b.wait();
                    r.try_register("race".into(), CancellationToken::new())
                        .is_some()
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| usize::from(h.join().unwrap()))
            .sum();
        assert_eq!(won, 1, "exactly one concurrent claim wins");
    }

    #[test]
    fn has_run_shards_tracks_the_runs_registered_shards() {
        let r = Registry::new(4);
        assert!(!r.has_run_shards("run"));
        r.register_shard("run", "0", CancellationToken::new());
        assert!(r.has_run_shards("run"));
        assert!(!r.has_run_shards("ru"));
        r.deregister_shard("run", "0");
        assert!(!r.has_run_shards("run"));
    }

    #[test]
    fn cancel_all_fires_every_run_and_shard_token() {
        let r = Registry::new(4);
        let run = CancellationToken::new();
        let shard = CancellationToken::new();
        r.register("a".into(), run.clone());
        r.register_shard("b", "0", shard.clone());
        assert_eq!(r.cancel_all(), 2);
        assert!(run.is_cancelled() && shard.is_cancelled());
    }

    #[test]
    fn reserve_respects_capacity() {
        let r = Registry::new(2);
        assert!(r.try_reserve());
        assert!(r.try_reserve());
        assert!(!r.try_reserve());
        assert!(r.is_full());
        r.release_reservation();
        assert!(r.try_reserve());
    }

    #[test]
    fn running_transition_moves_counters() {
        let r = Registry::new(4);
        r.try_reserve();
        assert_eq!(r.queued(), 1);
        r.mark_running();
        assert_eq!(r.queued(), 0);
        assert_eq!(r.in_flight(), 1);
        r.mark_finished("x");
        assert_eq!(r.in_flight(), 0);
    }

    #[test]
    fn mark_running_unqueued_only_bumps_in_flight() {
        let r = Registry::new(4);
        // No reservation taken (cluster claim path).
        r.mark_running_unqueued();
        assert_eq!(
            r.queued(),
            0,
            "queued must NOT be decremented (no slot was held)"
        );
        assert_eq!(r.in_flight(), 1);
        r.mark_finished("x");
        assert_eq!(r.in_flight(), 0);
        assert_eq!(r.queued(), 0);
    }

    #[test]
    fn queued_decrement_saturates_at_zero() {
        let r = Registry::new(4);
        // A spurious decrement at 0 must NOT wrap to usize::MAX (that would
        // permanently fail try_reserve and wedge backpressure — #228).
        r.mark_running(); // dec_queued() at 0 + in_flight++
        assert_eq!(r.queued(), 0, "saturating: stays 0, never usize::MAX");
        assert!(
            r.try_reserve(),
            "try_reserve still works (queued not wrapped)"
        );
    }

    #[test]
    fn cancel_reports_presence() {
        let r = Registry::new(4);
        let token = CancellationToken::new();
        r.register("run1".into(), token.clone());
        assert!(r.cancel("run1"));
        assert!(token.is_cancelled());
        assert!(!r.cancel("missing"));
    }

    #[test]
    fn cancel_run_shards_fires_only_matching_run_tokens() {
        let r = Registry::new(8);
        // Two shards of run "A", one shard of run "B", plus a whole-run token for
        // "A" (registered under the bare run id — must NOT be fired by the shard
        // sweep, which keys on the "A::" prefix).
        let a0 = CancellationToken::new();
        let a1 = CancellationToken::new();
        let b0 = CancellationToken::new();
        let a_run = CancellationToken::new();
        r.register_shard("A", "0", a0.clone());
        r.register_shard("A", "1", a1.clone());
        r.register_shard("B", "0", b0.clone());
        r.register("A".into(), a_run.clone());

        let fired = r.cancel_run_shards("A");
        assert_eq!(fired, 2, "both A shards fired");
        assert!(a0.is_cancelled());
        assert!(a1.is_cancelled());
        assert!(!b0.is_cancelled(), "B's shard untouched");
        assert!(
            !a_run.is_cancelled(),
            "A's whole-run token (bare id, no '::') untouched"
        );

        // No shards for a run → fires nothing.
        assert_eq!(r.cancel_run_shards("C"), 0);
    }

    #[test]
    fn shard_running_counts_toward_in_flight_and_drain() {
        // #321 H5: a running shard must be visible to the shutdown drain so
        // `wait_drained` blocks on it and `shutdown.cancel()` gets a chance to
        // fire the cooperative flush.
        let r = Registry::new(4);
        r.register_shard("A", "0", CancellationToken::new());
        r.mark_shard_running();
        assert_eq!(r.in_flight(), 1, "a running shard bumps in_flight");
        // Finishing drops the token, decrements in_flight, and wakes the drain.
        r.mark_shard_finished("A", "0");
        assert_eq!(r.in_flight(), 0);
        assert_eq!(
            r.cancel_run_shards("A"),
            0,
            "the shard token was removed on finish"
        );
    }

    #[test]
    fn deregister_shard_removes_the_token() {
        let r = Registry::new(4);
        r.register_shard("A", "0", CancellationToken::new());
        r.register_shard("A", "1", CancellationToken::new());
        r.deregister_shard("A", "0");
        // Only "A::1" remains → exactly one token fired.
        assert_eq!(r.cancel_run_shards("A"), 1, "deregistered token not fired");
        r.deregister_shard("A", "1");
        assert_eq!(r.cancel_run_shards("A"), 0, "all shard tokens removed");
    }

    #[test]
    fn is_not_idle_while_queued() {
        let r = Registry::new(4);
        r.try_reserve();
        // queued=1, in_flight=0 — must NOT be considered drained.
        assert_eq!(r.queued(), 1);
        assert_eq!(r.in_flight(), 0);
    }

    /// R25: registering a later claim of a run cancels the earlier attempt but
    /// keeps it visible until its own guard drops it; its cleanup cannot drop
    /// the live attempt's token, and the drain counts both.
    #[tokio::test]
    async fn a_later_claim_supersedes_the_earlier_attempt_without_hiding_it() {
        let r = Registry::new(4);
        let (c1, c2) = (ClaimToken::mint(), ClaimToken::mint());
        let (t1, t2) = (CancellationToken::new(), CancellationToken::new());
        r.mark_running_unqueued();
        r.register_run_claimed("run".into(), t1.clone(), None, &c1);
        r.mark_running_unqueued();
        r.register_run_claimed("run".into(), t2.clone(), None, &c2);
        assert!(
            t1.is_cancelled(),
            "the stale attempt is cancelled at supersede"
        );
        assert!(!t2.is_cancelled());
        let live = r.live_claims();
        assert_eq!(
            live.len(),
            2,
            "the stale attempt stays visible while it winds down"
        );
        assert!(r.live_run_ids().contains("run"));
        // The drain still waits for both attempts.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(30), r.wait_drained())
                .await
                .is_err()
        );
        r.mark_finished_claimed("run", Some(&c1));
        assert!(r.is_registered("run"), "A1's cleanup leaves A2's token");
        assert!(!r.cancel_claim("run", Some(&c1)));
        assert!(r.cancel_claim("run", Some(&c2)) && t2.is_cancelled());
        r.mark_finished_claimed("run", Some(&c2));
        assert!(!r.is_registered("run"));
        r.wait_drained().await;
    }

    #[tokio::test]
    async fn wait_drained_returns_when_idle() {
        let r = Registry::new(4);
        // No in-flight work → resolves immediately.
        r.wait_drained().await;
    }

    #[tokio::test]
    async fn an_inline_operation_keeps_the_drain_pending() {
        let r = Registry::new(4);
        let guard = r.begin_inline();
        assert_eq!(r.inline_ops(), 1);
        let waited =
            tokio::time::timeout(std::time::Duration::from_millis(30), r.wait_drained()).await;
        assert!(waited.is_err(), "an inline operation must hold the drain");
        drop(guard);
        assert_eq!(r.inline_ops(), 0);
        r.wait_drained().await;
        r.wait_inline_drained().await;
    }

    #[test]
    fn mark_running_raises_in_flight_before_queued_falls() {
        let r = Registry::new(8);
        assert!(r.try_reserve());
        r.mark_running();
        assert_eq!((r.queued(), r.in_flight()), (0, 1));
        // The gap the order closes: after the in-flight increment and before
        // the queued decrement, both are non-zero, never both zero.
        assert!(r.try_reserve());
        r.in_flight.fetch_add(1, Ordering::SeqCst);
        assert!(r.queued() + r.in_flight() >= 1);
        r.dec_queued();
        assert_eq!((r.queued(), r.in_flight()), (0, 2));
    }

    #[tokio::test]
    async fn drain_waiters_wake_when_the_inline_operation_ends() {
        let r = std::sync::Arc::new(Registry::new(4));
        let guard = r.begin_inline();
        let waiting = r.clone();
        let inline = tokio::spawn(async move { waiting.wait_inline_drained().await });
        let waiting = r.clone();
        let all = tokio::spawn(async move { waiting.wait_drained().await });
        // Give the waiters a moment to park before checking they are still waiting.
        #[allow(clippy::disallowed_methods)] // test-only pause, no backend call
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        assert!(!inline.is_finished());
        assert!(!all.is_finished());
        drop(guard);
        tokio::time::timeout(std::time::Duration::from_secs(5), inline)
            .await
            .unwrap()
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), all)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn cancel_claim_fires_only_the_matching_claim() {
        let r = Registry::new(4);
        let claim = ClaimToken::mint();
        let token = CancellationToken::new();
        r.register_run_claimed("run".into(), token.clone(), None, &claim);
        assert!(!r.cancel_claim("run", Some(&ClaimToken::mint())));
        assert!(!token.is_cancelled());
        assert!(!r.cancel_claim("other", Some(&claim)));
        assert!(r.cancel_claim("run", Some(&claim)));
        assert!(token.is_cancelled());
    }
}
