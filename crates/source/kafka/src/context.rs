//! Custom rdkafka `ConsumerContext` that seeks to bookmarked offsets during
//! partition assignment — before any message is polled — so a restart with
//! a bookmark applied produces no duplicate records.
//!
//! The poll-then-seek path (the old `maybe_apply_seek`) emits one duplicate
//! per assigned partition because partition assignment is not final until
//! the first message arrives. By overriding `rebalance` and modifying the
//! `TopicPartitionList` offsets before calling `rd_kafka_assign`, the
//! bookmarked starting positions are applied atomically with the partition
//! assignment — no messages from before the bookmark are ever fetched.

use crate::state::{Bookmark, PartitionOffset};
use faucet_core::FaucetError;
use rdkafka::Offset;
use rdkafka::TopicPartitionList;
use rdkafka::client::ClientContext;
use rdkafka::consumer::base_consumer::BaseConsumer;
use rdkafka::consumer::{Consumer, ConsumerContext, Rebalance, RebalanceProtocol};
use rdkafka::error::KafkaError;
use rdkafka::types::RDKafkaRespErr;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Broker-round-trip budget for the committed-offsets lookup performed inside
/// the rebalance callback in group-member mode. Matches the watermark-lookup
/// budget used elsewhere in this crate.
const COMMITTED_LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

thread_local! {
    static KEY_SCRATCH: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}

/// `map.insert((topic.to_string(), partition), value)` without allocating the
/// topic when the partition is already present.
pub(crate) fn set_partition_value<V>(
    map: &mut HashMap<(String, i32), V>,
    topic: &str,
    partition: i32,
    value: V,
) {
    KEY_SCRATCH.with_borrow_mut(|scratch| {
        let mut key = (std::mem::take(scratch), partition);
        key.0.clear();
        key.0.push_str(topic);
        match map.get_mut(&key) {
            Some(slot) => {
                *slot = value;
                *scratch = key.0;
            }
            None => {
                map.insert(key, value);
            }
        }
    });
}

/// Shared state between [`KafkaSource`](crate::stream::KafkaSource) and the
/// rdkafka consumer background thread. Cloning a `BookmarkContext` clones the
/// inner `Arc`s, not the underlying data — both clones see the same bookmark
/// and the same error slot.
#[derive(Clone, Default)]
pub(crate) struct BookmarkContext {
    /// Bookmark to apply on the first `Rebalance::Assign`. Taken (not peeked)
    /// when the assign fires; later assigns use [`Self::delivered`].
    pub(crate) pending_bookmark: Arc<Mutex<Option<Bookmark>>>,
    /// A retained copy of the start bookmark (never taken). Read at
    /// bookmark-build time so previously-known partitions that are assigned
    /// yet produce no message this run carry their offset forward instead of
    /// being dropped (part of the H9 fix). Distinct from `pending_bookmark`,
    /// which is consumed by the rebalance callback.
    pub(crate) start_offsets: Arc<Mutex<Option<Bookmark>>>,
    /// First error raised inside the rebalance callback (assign failures).
    /// The poll loop drains this between iterations and surfaces it to the
    /// caller.
    pub(crate) callback_error: Arc<Mutex<Option<FaucetError>>>,
    /// Group-member (Mode B, #261) mode: this consumer is one of N cooperating
    /// members of the group, so bookmark seeks must defer to the group's
    /// committed offsets whenever those are ahead (another member may have
    /// durably advanced a partition past our bookmark). Set by
    /// [`KafkaSource::apply_shard`](crate::stream::KafkaSource).
    pub(crate) member_mode: Arc<AtomicBool>,
    /// The next offset after every message delivered this run, by partition.
    /// Outside member mode nothing is committed to the group, so a later
    /// Assign (a rebalance after the first) re-seeks from the start bookmark
    /// plus these, instead of falling back to `auto.offset.reset`.
    pub(crate) delivered: Arc<Mutex<HashMap<(String, i32), i64>>>,
    /// Whether `auto.offset.reset` is `earliest` — where a member-mode
    /// partition the group has no offset for starts, so that position can be
    /// seeded into the group before anything is consumed (#789 MSG-72).
    pub(crate) earliest: Arc<AtomicBool>,
    /// Event clock for [`Self::stale_since_revoke`]: when each partition last
    /// delivered a message and when it was last revoked.
    pub(crate) events: Arc<Mutex<PartitionEvents>>,
    /// Where each assigned partition starts fetching, resolved inside the
    /// rebalance callback — the bookmark floor of a partition that delivers
    /// nothing. Looking the position up later (at bookmark-build time) would
    /// read a newer high watermark under `latest` and skip the records
    /// produced in between.
    pub(crate) assign_floors: Arc<Mutex<HashMap<(String, i32), i64>>>,
    /// Where each partition first started in the current cycle, kept across
    /// a revoke so a partition that is revoked and re-assigned before it
    /// delivered anything resumes where it began, never at the then-current
    /// log tip (R393). Filled with `entry().or_insert` at every assign;
    /// cleared by [`Self::start_cycle`] (a new durable position) and
    /// [`Self::end_cycle`] (a stream that ended normally), never by a revoke
    /// or by the re-subscribe of a reused source (R394).
    pub(crate) first_floors: Arc<Mutex<HashMap<(String, i32), i64>>>,
    /// How long the start-offset lookups of one assignment may retry
    /// (`start_offset_lookup_secs`); `None` = [`DEFAULT_START_LOOKUP`].
    start_lookup: Option<Duration>,
}

/// The default `start_offset_lookup_secs`.
pub(crate) const DEFAULT_START_LOOKUP: Duration = Duration::from_secs(15);

/// Per-partition delivery / revocation order (#789 MSG-95).
#[derive(Default)]
pub(crate) struct PartitionEvents {
    clock: u64,
    delivered: HashMap<(String, i32), u64>,
    revoked: HashMap<(String, i32), u64>,
}

impl PartitionEvents {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    #[cfg(test)]
    pub(crate) fn note_delivered(&mut self, tp: (String, i32)) {
        let t = self.tick();
        self.delivered.insert(tp, t);
    }

    fn note_delivered_from(&mut self, topic: &str, partition: i32) {
        let t = self.tick();
        set_partition_value(&mut self.delivered, topic, partition, t);
    }

    pub(crate) fn note_revoked(&mut self, tp: (String, i32)) {
        let t = self.tick();
        self.revoked.insert(tp, t);
    }

    /// Whether `tp` was revoked after this member last delivered from it: its
    /// pending offset predates the revoke, and another member may have moved
    /// the group past it since, so committing it would regress the group.
    pub(crate) fn stale_since_revoke(&self, tp: &(String, i32)) -> bool {
        match (self.revoked.get(tp), self.delivered.get(tp)) {
            (Some(r), Some(d)) => r > d,
            (Some(_), None) => true,
            _ => false,
        }
    }
}

/// Where a bookmarked partition actually resumes: never below the log start.
/// Returns the offset and how many bookmarked records retention already
/// deleted. librdkafka resets an out-of-range offset to `auto.offset.reset`
/// (default `latest`), which would skip the still-retained backlog (#789
/// MSG-24); starting at the low watermark keeps it.
pub(crate) fn clamp_to_log_start(bookmark: i64, low: Option<i64>) -> (i64, u64) {
    match low {
        Some(low) if bookmark < low => (low, (low - bookmark) as u64),
        _ => (bookmark, 0),
    }
}

/// The group offsets a member-mode consumer seeds for partitions the group has
/// never committed: the bookmarked position when there is one, else where
/// `auto.offset.reset` starts it. Without the seed, a partition that migrates
/// to another member before the first durable commit falls back to that
/// member's `auto.offset.reset` and skips what this member had started
/// reading from (#789 MSG-72).
pub(crate) fn member_seeds(
    assigned: &[(String, i32)],
    committed: &HashMap<(String, i32), Option<i64>>,
    seeks: &HashMap<(String, i32), i64>,
    watermarks: &HashMap<(String, i32), (i64, i64)>,
    earliest: bool,
) -> Vec<(String, i32, i64)> {
    let mut out = Vec::new();
    for tp in assigned {
        if committed.get(tp).copied().flatten().is_some() {
            continue;
        }
        let offset = match seeks.get(tp) {
            Some(o) => Some(*o),
            None => watermarks
                .get(tp)
                .map(|(low, high)| if earliest { *low } else { *high }),
        };
        if let Some(o) = offset {
            out.push((tp.0.clone(), tp.1, o));
        }
    }
    out.sort();
    out
}

/// Member mode: partitions whose committed group offset fell below the log
/// start, as `(topic, partition, low watermark, records lost)`. Only partitions
/// without a bookmark seek are checked (a seek is clamped on its own); without
/// this, librdkafka resets such a partition to `auto.offset.reset` and skips
/// the still-retained backlog.
/// `(topic, partition, low watermark, records lost)`.
pub(crate) type Clamp = (String, i32, i64, u64);

/// The group's committed offset of each partition (`None` = none committed).
pub(crate) type Committed = HashMap<(String, i32), Option<i64>>;

pub(crate) fn committed_clamps(
    assigned: &[(String, i32)],
    committed: &HashMap<(String, i32), Option<i64>>,
    seeks: &HashMap<(String, i32), i64>,
    lows: &HashMap<(String, i32), i64>,
) -> Vec<Clamp> {
    let mut out = Vec::new();
    for tp in assigned {
        if seeks.contains_key(tp) {
            continue;
        }
        let Some(c) = committed.get(tp).copied().flatten() else {
            continue;
        };
        let (start, lost) = clamp_to_log_start(c, lows.get(tp).copied());
        if lost > 0 {
            out.push((tp.0.clone(), tp.1, start, lost));
        }
    }
    out.sort();
    out
}

/// Outside member mode, where each partition the bookmark does not name
/// starts: the group's committed offset when it has one (never below the log
/// start), else where `auto.offset.reset` starts it. Also returns the
/// committed offsets that fell below the log start.
pub(crate) fn plain_pins(
    unseeked: &[(String, i32)],
    committed: &Committed,
    watermarks: &HashMap<(String, i32), (i64, i64)>,
    earliest: bool,
) -> (Vec<(String, i32, i64)>, Vec<Clamp>) {
    let lows: HashMap<(String, i32), i64> = watermarks
        .iter()
        .map(|(tp, (low, _))| (tp.clone(), *low))
        .collect();
    let none = HashMap::new();
    let clamps = committed_clamps(unseeked, committed, &none, &lows);
    let mut pins = member_seeds(unseeked, committed, &none, watermarks, earliest);
    for tp in unseeked {
        if let Some(c) = committed.get(tp).copied().flatten() {
            let (start, _) = clamp_to_log_start(c, lows.get(tp).copied());
            pins.push((tp.0.clone(), tp.1, start));
        }
    }
    pins.sort();
    (pins, clamps)
}

/// How long to wait before attempt number `attempt + 1` of a start-offset
/// lookup, after `attempt` (1-based) attempts have failed `elapsed` into a
/// `budget`. `None` ends the retries: the budget is spent, or would be by the
/// wait. A budget of zero never retries, so it makes exactly one attempt.
pub(crate) fn next_retry(elapsed: Duration, budget: Duration, attempt: u32) -> Option<Duration> {
    let wait = Duration::from_millis(250)
        .saturating_mul(1u32 << attempt.saturating_sub(1).min(3))
        .min(Duration::from_secs(2));
    (elapsed.saturating_add(wait) < budget).then_some(wait)
}

/// Wait between lookup attempts. The lookups run inside the librdkafka
/// rebalance callback, a blocking thread that cannot reach the run's call
/// context; their total is bounded by `start_offset_lookup_secs`.
#[allow(clippy::disallowed_methods)] // blocking callback thread, bounded retry budget
fn pause(wait: Duration) {
    std::thread::sleep(wait);
}

/// Run `attempt` until it succeeds, retrying within `budget` (the first
/// attempt is always made). The wait blocks: the lookups run inside the group
/// rebalance callback, which already blocks on broker round trips.
fn retry_within<T, E>(budget: Duration, mut attempt: impl FnMut() -> Result<T, E>) -> Result<T, E> {
    let started = std::time::Instant::now();
    let mut n = 0u32;
    loop {
        n += 1;
        match attempt() {
            Ok(v) => return Ok(v),
            Err(e) => match next_retry(started.elapsed(), budget, n) {
                Some(wait) => pause(wait),
                None => return Err(e),
            },
        }
    }
}

/// The group's committed offsets of `tps`, retried within `budget`. An empty
/// `tps` needs no lookup. A lookup that keeps failing is an error: starting
/// partitions without knowing the group's position would put them at the live
/// log tip under `latest`, skipping what was committed.
fn group_committed(
    consumer: &BaseConsumer<BookmarkContext>,
    tps: &[(String, i32)],
    budget: Duration,
) -> Result<Committed, KafkaError> {
    if tps.is_empty() {
        return Ok(HashMap::new());
    }
    retry_within(budget, || {
        let mut query = TopicPartitionList::with_capacity(tps.len());
        for (t, p) in tps {
            query.add_partition(t, *p);
        }
        consumer
            .committed_offsets(query, COMMITTED_LOOKUP_TIMEOUT)
            .map(|c| committed_map(&c))
    })
}

/// Partitions of `wanted` that neither the group nor a watermark pair knows.
pub(crate) fn unresolved_starts(
    wanted: &[(String, i32)],
    committed: &Committed,
    watermarks: &HashMap<(String, i32), (i64, i64)>,
) -> Vec<(String, i32)> {
    wanted
        .iter()
        .filter(|tp| {
            committed.get(*tp).copied().flatten().is_none() && !watermarks.contains_key(*tp)
        })
        .cloned()
        .collect()
}

/// Retry the watermark lookup of the partitions in `wanted` that `watermarks`
/// is still missing, within `budget` (the first lookup was already made).
fn fill_watermarks(
    consumer: &BaseConsumer<BookmarkContext>,
    watermarks: &mut HashMap<(String, i32), (i64, i64)>,
    committed: &Committed,
    wanted: &[(String, i32)],
    budget: Duration,
) {
    let started = std::time::Instant::now();
    let retry_budget = LookupBudget::new(budget);
    let mut attempt = 1u32;
    loop {
        let missing = unresolved_starts(wanted, committed, watermarks);
        if missing.is_empty() {
            return;
        }
        let Some(wait) = next_retry(started.elapsed(), budget, attempt) else {
            return;
        };
        pause(wait);
        attempt += 1;
        watermarks.extend(batch_watermarks(consumer, &missing, &retry_budget));
    }
}

/// Where a re-assigned partition resumes outside member mode (R393): what this
/// run delivered, else the start bookmark, else the position the partition
/// first started at this cycle (`first_floors`, the lowest precedence). `None`
/// when none of them knows any partition.
pub(crate) fn resume_bookmark_with_floors(
    start: Option<&Bookmark>,
    first_floors: &HashMap<(String, i32), i64>,
    delivered: &HashMap<(String, i32), i64>,
) -> Option<Bookmark> {
    let floors: Vec<PartitionOffset> = first_floors
        .iter()
        .map(|((topic, partition), offset)| PartitionOffset {
            topic: topic.clone(),
            partition: *partition,
            offset: *offset,
        })
        .collect();
    let merged = Bookmark::merged_with_floors(start, &floors, &[], delivered);
    (!merged.partition_offsets.is_empty()).then_some(merged)
}

/// Where a re-assigned partition resumes outside member mode: the start
/// bookmark, advanced by what this run already delivered. `None` when neither
/// knows any partition.
#[cfg(test)]
pub(crate) fn resume_bookmark(
    start: Option<&Bookmark>,
    delivered: &HashMap<(String, i32), i64>,
) -> Option<Bookmark> {
    let merged = Bookmark::merged(start, &[], delivered);
    (!merged.partition_offsets.is_empty()).then_some(merged)
}

impl BookmarkContext {
    /// Record the next offset after a delivered message.
    pub(crate) fn note_delivered(&self, topic: &str, partition: i32, next_offset: i64) {
        if let Ok(mut map) = self.delivered.lock() {
            set_partition_value(&mut map, topic, partition, next_offset);
        }
        if let Ok(mut ev) = self.events.lock() {
            ev.note_delivered_from(topic, partition);
        }
    }

    fn reassign_bookmark(&self) -> Option<Bookmark> {
        let start = self.start_offsets.lock().ok().and_then(|g| g.clone());
        if self.member_mode.load(Ordering::Acquire) {
            // Only durable positions apply in member mode: the start bookmark,
            // filtered against the group's committed offsets at assign time.
            return start.filter(|b| !b.partition_offsets.is_empty());
        }
        let delivered = self.delivered.lock().ok()?.clone();
        let first = self
            .first_floors
            .lock()
            .map(|f| f.clone())
            .unwrap_or_default();
        resume_bookmark_with_floors(start.as_ref(), &first, &delivered)
    }

    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Bound the start-offset lookup retries of every assignment.
    pub(crate) fn with_start_lookup(mut self, budget: Duration) -> Self {
        self.start_lookup = Some(budget);
        self
    }

    fn start_lookup(&self) -> Duration {
        self.start_lookup.unwrap_or(DEFAULT_START_LOOKUP)
    }

    /// A new cycle with a new durable position begins: the previous cycle's
    /// first floors no longer describe where this one starts.
    pub(crate) fn start_cycle(&self) {
        if let Ok(mut f) = self.first_floors.lock() {
            f.clear();
        }
    }

    /// The stream ended normally: its first floors are spent.
    pub(crate) fn end_cycle(&self) {
        self.start_cycle();
    }

    /// Record the first error from a callback. Subsequent errors are
    /// dropped so the original cause survives, matching the pattern used
    /// elsewhere in faucet-stream for background-thread error capture.
    fn record_error(&self, err: FaucetError) {
        let Ok(mut guard) = self.callback_error.lock() else {
            // Mutex poisoned and we are already in an error path — nothing
            // useful to do but swallow.
            return;
        };
        if guard.is_none() {
            *guard = Some(err);
        }
    }
}

impl ClientContext for BookmarkContext {}

impl ConsumerContext for BookmarkContext {
    /// Override `rebalance` to inject bookmark offsets into the
    /// `TopicPartitionList` *before* `rd_kafka_assign` is called.
    ///
    /// The default `ConsumerContext::rebalance` fires `pre_rebalance`, then
    /// calls `rd_kafka_assign`, then fires `post_rebalance`. Offsets set on
    /// the TPL before `rd_kafka_assign` become the initial fetch positions for
    /// those partitions — no seek call is needed and there is no race with
    /// the fetch state machine.
    fn rebalance(
        &self,
        base_consumer: &BaseConsumer<Self>,
        err: RDKafkaRespErr,
        tpl: &mut TopicPartitionList,
    ) {
        off_runtime_worker(|| self.rebalance_now(base_consumer, err, tpl));
    }
}

/// Run `f`, which makes blocking broker round trips, without stalling the
/// tokio worker that polls the consumer: on a multi-thread runtime the
/// worker's other tasks move elsewhere while it blocks.
fn off_runtime_worker<R>(f: impl FnOnce() -> R) -> R {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(f)
        }
        _ => f(),
    }
}

impl BookmarkContext {
    fn rebalance_now(
        &self,
        base_consumer: &BaseConsumer<Self>,
        err: RDKafkaRespErr,
        tpl: &mut TopicPartitionList,
    ) {
        match err {
            RDKafkaRespErr::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS => {
                let rebalance = Rebalance::Assign(tpl);
                self.pre_rebalance(base_consumer, &rebalance);
                drop(rebalance);

                // The first Assign takes the start bookmark. A later one
                // (outside member mode, where nothing is committed to the
                // group) resumes from the start bookmark advanced by what this
                // run delivered — otherwise a re-assigned partition restarts
                // at `auto.offset.reset` and skips the gap.
                let bookmark = match self.pending_bookmark.lock() {
                    Ok(mut guard) => guard.take(),
                    Err(poisoned) => {
                        self.record_error(FaucetError::State(format!(
                            "kafka pending_bookmark mutex poisoned: {poisoned}"
                        )));
                        None
                    }
                }
                .or_else(|| self.reassign_bookmark());

                let mut applied: Vec<(String, i32, i64)> = Vec::new();
                let lookups = LookupBudget::new(WATERMARK_LOOKUP_BUDGET);
                if let Some(bookmark) = bookmark {
                    let lookup: HashMap<(&str, i32), i64> = bookmark
                        .partition_offsets
                        .iter()
                        .map(|p| ((p.topic.as_str(), p.partition), p.offset))
                        .collect();

                    // Collect (topic, partition, offset) triples first to avoid
                    // holding an immutable borrow on `tpl` while mutating it.
                    let mut seeks: Vec<(String, i32, i64)> = tpl
                        .elements()
                        .into_iter()
                        .filter_map(|elem| {
                            let topic = elem.topic().to_owned();
                            let partition = elem.partition();
                            lookup
                                .get(&(topic.as_str(), partition))
                                .copied()
                                .map(|offset| (topic, partition, offset))
                        })
                        .collect();

                    // Group-member mode (#261): the group's committed offsets
                    // are the shared source of truth across members — another
                    // member may have durably advanced a partition past this
                    // member's bookmark, so an unconditional bookmark seek
                    // would re-read its work. Keep a seek only when the
                    // bookmark is AHEAD of the committed offset (the durable
                    // write → commit crash window, where skipping the seek
                    // under `auto.offset.reset: latest` would silently lose
                    // records). The lookup is a bounded broker round-trip,
                    // paid only at assign time; on failure fall back to
                    // seeking every bookmarked partition — that can duplicate
                    // (at-least-once) but never lose.
                    if self.member_mode.load(Ordering::Acquire) && !seeks.is_empty() {
                        seeks = filter_seeks_by_committed(base_consumer, seeks);
                    }

                    for (topic, partition, offset) in &mut seeks {
                        let low = lookups
                            .remaining()
                            .and_then(|t| base_consumer.fetch_watermarks(topic, *partition, t).ok())
                            .map(|(low, _)| low);
                        let (clamped, lost) = clamp_to_log_start(*offset, low);
                        if lost > 0 {
                            tracing::warn!(
                                topic = %topic,
                                partition = *partition,
                                bookmark = *offset,
                                log_start = clamped,
                                lost,
                                "kafka source: the bookmark fell out of topic retention; \
                                 resuming at the log start (the deleted records are gone)"
                            );
                            *offset = clamped;
                        }
                    }

                    // Partitions absent from the bookmark are left at their
                    // default offset (earliest/latest per `auto.offset.reset`).
                    // With the assigned-set bookmark seeding in
                    // `Bookmark::merged`, an absent partition here is one that
                    // was never assigned in any prior run (e.g. a partition
                    // added to the topic since the last run) — honouring
                    // `auto.offset.reset` for a genuinely-new partition is
                    // correct. Partitions that were assigned but empty in a
                    // prior run are recorded via their position and so DO
                    // appear in the bookmark and get seeked here.
                    for (topic, partition, offset) in &seeks {
                        if let Err(e) =
                            tpl.set_partition_offset(topic, *partition, Offset::Offset(*offset))
                        {
                            self.record_error(FaucetError::State(format!(
                                "kafka set_partition_offset topic={topic} \
                                 partition={partition} offset={offset}: {e}"
                            )));
                        }
                    }
                    applied = seeks;
                }

                let member = self.member_mode.load(Ordering::Acquire);
                let (mut seeds, clamps, committed) = if member {
                    self.member_seed_offsets(base_consumer, tpl, &applied, &lookups)
                } else {
                    (Vec::new(), Vec::new(), HashMap::new())
                };
                // Outside member mode, pin every partition the bookmark does
                // not name to the group's committed offset when it has one
                // (clamped to the log start), else to where
                // `auto.offset.reset` would start it, so the start is known
                // exactly (see `assign_floors`).
                let pins = if member {
                    Vec::new()
                } else {
                    let seeked: std::collections::HashSet<(String, i32)> =
                        applied.iter().map(|(t, p, _)| (t.clone(), *p)).collect();
                    let unseeked: Vec<(String, i32)> = tpl
                        .elements()
                        .into_iter()
                        .map(|e| (e.topic().to_string(), e.partition()))
                        .filter(|tp| !seeked.contains(tp))
                        .collect();
                    let budget = self.start_lookup();
                    let group = match group_committed(base_consumer, &unseeked, budget) {
                        Ok(group) => Some(group),
                        Err(e) => {
                            // Starting these partitions without the group's
                            // position would put them at the live log tip
                            // under `latest`; fail the run instead (R33).
                            self.record_error(FaucetError::Source(format!(
                                "kafka source: could not read the group's committed offsets \
                                 within start_offset_lookup_secs ({}s): {e}; failing rather than \
                                 starting the partitions at the live log tip",
                                budget.as_secs()
                            )));
                            None
                        }
                    };
                    let (pins, clamps) = match group {
                        Some(group) => {
                            let mut watermarks =
                                batch_watermarks(base_consumer, &unseeked, &lookups);
                            fill_watermarks(
                                base_consumer,
                                &mut watermarks,
                                &group,
                                &unseeked,
                                budget,
                            );
                            plain_pins(
                                &unseeked,
                                &group,
                                &watermarks,
                                self.earliest.load(Ordering::Acquire),
                            )
                        }
                        None => (Vec::new(), Vec::new()),
                    };
                    for (topic, partition, start, lost) in clamps {
                        tracing::warn!(
                            topic = %topic,
                            partition,
                            log_start = start,
                            lost,
                            "kafka source: the group's committed offset fell out of topic \
                             retention; resuming at the log start (the deleted records are gone)"
                        );
                    }
                    pins
                };
                for (topic, partition, offset) in &pins {
                    if let Err(e) =
                        tpl.set_partition_offset(topic, *partition, Offset::Offset(*offset))
                    {
                        self.record_error(FaucetError::State(format!(
                            "kafka set_partition_offset topic={topic} partition={partition} \
                             offset={offset}: {e}"
                        )));
                    }
                }
                for (topic, partition, start, lost) in clamps {
                    tracing::warn!(
                        topic = %topic,
                        partition,
                        log_start = start,
                        lost,
                        "kafka source: the group's committed offset fell out of topic \
                         retention; resuming at the log start (the deleted records are gone)"
                    );
                    seeds.push((topic, partition, start));
                }
                seeds.retain(|(topic, partition, offset)| {
                    match tpl.set_partition_offset(topic, *partition, Offset::Offset(*offset)) {
                        Ok(()) => true,
                        Err(e) => {
                            self.record_error(FaucetError::State(format!(
                                "kafka set_partition_offset topic={topic} partition={partition} \
                                 offset={offset}: {e}"
                            )));
                            false
                        }
                    }
                });

                match base_consumer.rebalance_protocol() {
                    RebalanceProtocol::Cooperative => {
                        if let Err(e) = base_consumer.incremental_assign(tpl) {
                            self.record_error(FaucetError::State(format!(
                                "kafka incremental_assign failed: {e}"
                            )));
                        }
                    }
                    _ => {
                        if let Err(e) = base_consumer.assign(tpl) {
                            self.record_error(FaucetError::State(format!(
                                "kafka assign failed: {e}"
                            )));
                        }
                    }
                }

                if !seeds.is_empty() {
                    commit_seeds(base_consumer, &seeds);
                }
                let started = start_floors(tpl, &committed);
                if let Ok(mut first) = self.first_floors.lock() {
                    for (tp, offset) in &started {
                        first.entry(tp.clone()).or_insert(*offset);
                    }
                }
                if let Ok(mut floors) = self.assign_floors.lock() {
                    floors.extend(started);
                }

                let rebalance = Rebalance::Assign(tpl);
                self.post_rebalance(base_consumer, &rebalance);
            }

            RDKafkaRespErr::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => {
                if let Ok(mut ev) = self.events.lock() {
                    for e in tpl.elements() {
                        ev.note_revoked((e.topic().to_string(), e.partition()));
                    }
                }
                if let Ok(mut floors) = self.assign_floors.lock() {
                    for e in tpl.elements() {
                        floors.remove(&(e.topic().to_string(), e.partition()));
                    }
                }
                let rebalance = Rebalance::Revoke(tpl);
                self.pre_rebalance(base_consumer, &rebalance);
                drop(rebalance);

                match base_consumer.rebalance_protocol() {
                    RebalanceProtocol::Cooperative => {
                        if let Err(e) = base_consumer.incremental_unassign(tpl) {
                            self.record_error(FaucetError::State(format!(
                                "kafka incremental_unassign failed: {e}"
                            )));
                        }
                    }
                    _ => {
                        if let Err(e) = base_consumer.unassign() {
                            self.record_error(FaucetError::State(format!(
                                "kafka unassign failed: {e}"
                            )));
                        }
                    }
                }

                let rebalance = Rebalance::Revoke(tpl);
                self.post_rebalance(base_consumer, &rebalance);
            }

            _ => {
                let error_code = rdkafka::error::RDKafkaErrorCode::from(err);
                let rebalance = Rebalance::Error(KafkaError::Rebalance(error_code));
                self.pre_rebalance(base_consumer, &rebalance);
                self.post_rebalance(base_consumer, &rebalance);
            }
        }
    }
}

impl BookmarkContext {
    /// Member mode: the starting offset of every assigned partition the group
    /// has no committed offset for (see [`member_seeds`]), and the partitions
    /// whose committed offset fell below the log start (see
    /// [`committed_clamps`]). A lookup failure seeds nothing, which leaves
    /// today's `auto.offset.reset` behaviour.
    fn member_seed_offsets(
        &self,
        consumer: &BaseConsumer<BookmarkContext>,
        tpl: &TopicPartitionList,
        applied: &[(String, i32, i64)],
        lookups: &LookupBudget,
    ) -> (Vec<(String, i32, i64)>, Vec<Clamp>, Committed) {
        let assigned: Vec<(String, i32)> = tpl
            .elements()
            .into_iter()
            .map(|e| (e.topic().to_string(), e.partition()))
            .collect();
        let committed = match group_committed(consumer, &assigned, self.start_lookup()) {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(error = %e, "kafka member mode: committed-offsets lookup failed; not seeding");
                return (Vec::new(), Vec::new(), HashMap::new());
            }
        };
        let seeks: HashMap<(String, i32), i64> = applied
            .iter()
            .map(|(t, p, o)| ((t.clone(), *p), *o))
            .collect();
        let unseeked: Vec<(String, i32)> = assigned
            .iter()
            .filter(|tp| !seeks.contains_key(*tp))
            .cloned()
            .collect();
        let mut watermarks = batch_watermarks(consumer, &unseeked, lookups);
        fill_watermarks(
            consumer,
            &mut watermarks,
            &committed,
            &unseeked,
            self.start_lookup(),
        );
        let lows: HashMap<(String, i32), i64> = watermarks
            .iter()
            .map(|(tp, (low, _))| (tp.clone(), *low))
            .collect();
        let seeds = member_seeds(
            &assigned,
            &committed,
            &seeks,
            &watermarks,
            self.earliest.load(Ordering::Acquire),
        );
        let clamps = committed_clamps(&assigned, &committed, &seeks, &lows);
        (seeds, clamps, committed)
    }
}

/// Where each partition of an about-to-be-assigned `tpl` starts: its concrete
/// offset (a bookmark seek, a pin or a member seed), else the group's
/// committed offset (member mode). A partition with neither is left out.
pub(crate) fn start_floors(
    tpl: &TopicPartitionList,
    committed: &HashMap<(String, i32), Option<i64>>,
) -> HashMap<(String, i32), i64> {
    tpl.elements()
        .into_iter()
        .filter_map(|e| {
            let tp = (e.topic().to_string(), e.partition());
            let start = match e.offset() {
                Offset::Offset(n) => Some(n),
                _ => committed.get(&tp).copied().flatten(),
            };
            start.map(|n| (tp, n))
        })
        .collect()
}

/// The `(low, high)` watermarks of `tps` in two batched list-offsets requests
/// (log start, then end), so a rebalance callback over many partitions does
/// not wait out one blocking round trip per partition. A partition whose
/// offsets are not returned, or that the lookup budget no longer covers, is
/// left out.
fn batch_watermarks(
    consumer: &BaseConsumer<BookmarkContext>,
    tps: &[(String, i32)],
    lookups: &LookupBudget,
) -> HashMap<(String, i32), (i64, i64)> {
    if tps.is_empty() {
        return HashMap::new();
    }
    let query = |at: Offset| {
        let Some(timeout) = lookups.remaining() else {
            return HashMap::new();
        };
        let mut tpl = TopicPartitionList::with_capacity(tps.len());
        for (t, p) in tps {
            let _ = tpl.add_partition_offset(t, *p, at);
        }
        match consumer.offsets_for_times(tpl, timeout) {
            Ok(found) => offsets_map(&found),
            Err(e) => {
                tracing::warn!(error = %e, "kafka source: watermark lookup failed");
                HashMap::new()
            }
        }
    };
    let lows = query(Offset::Beginning);
    let highs = query(Offset::End);
    pair_watermarks(&lows, &highs)
}

/// The concrete offset of every partition of `tpl` that carries one.
fn offsets_map(tpl: &TopicPartitionList) -> HashMap<(String, i32), i64> {
    tpl.elements()
        .into_iter()
        .filter(|e| e.error().is_ok())
        .filter_map(|e| match e.offset() {
            Offset::Offset(n) => Some(((e.topic().to_string(), e.partition()), n)),
            _ => None,
        })
        .collect()
}

fn pair_watermarks(
    lows: &HashMap<(String, i32), i64>,
    highs: &HashMap<(String, i32), i64>,
) -> HashMap<(String, i32), (i64, i64)> {
    lows.iter()
        .filter_map(|(tp, low)| highs.get(tp).map(|high| (tp.clone(), (*low, *high))))
        .collect()
}

/// Total time the watermark lookups of one assignment may take: they run in
/// the rebalance callback, one broker round trip per partition, so a large
/// assignment on a slow broker must not stall the poll thread for minutes.
/// (Bookmark seeks still look up one partition at a time; member-mode seeding
/// batches its lookups, see [`batch_watermarks`].)
/// A partition looked up after it runs out keeps the default start (no
/// retention clamp, no seed) — `auto.offset.reset` decides.
const WATERMARK_LOOKUP_BUDGET: std::time::Duration = std::time::Duration::from_secs(15);

struct LookupBudget {
    deadline: std::time::Instant,
}

impl LookupBudget {
    fn new(budget: std::time::Duration) -> Self {
        Self {
            deadline: std::time::Instant::now() + budget,
        }
    }

    /// The timeout for the next lookup, or `None` once the budget is spent.
    fn remaining(&self) -> Option<std::time::Duration> {
        let left = self
            .deadline
            .checked_duration_since(std::time::Instant::now())?;
        (!left.is_zero()).then(|| left.min(COMMITTED_LOOKUP_TIMEOUT))
    }
}

fn committed_map(tpl: &TopicPartitionList) -> HashMap<(String, i32), Option<i64>> {
    tpl.elements()
        .into_iter()
        .map(|e| {
            let offset = match e.offset() {
                Offset::Offset(n) => Some(n),
                _ => None,
            };
            ((e.topic().to_string(), e.partition()), offset)
        })
        .collect()
}

/// Commit the seeded starting offsets to the group (synchronously, so a member
/// that takes a partition over right after this rebalance finds them).
fn commit_seeds(consumer: &BaseConsumer<BookmarkContext>, seeds: &[(String, i32, i64)]) {
    let mut tpl = TopicPartitionList::with_capacity(seeds.len());
    for (t, p, o) in seeds {
        let _ = tpl.add_partition_offset(t, *p, Offset::Offset(*o));
    }
    if let Err(e) = consumer.commit(&tpl, rdkafka::consumer::CommitMode::Sync) {
        tracing::warn!(error = %e, "kafka member mode: seeding group offsets failed");
    }
}

/// Drop bookmark seeks that the group's committed offsets already cover
/// (member mode only). Queries the committed offset for each seek candidate in
/// one bounded broker round-trip; a lookup failure conservatively keeps every
/// seek (duplicates are possible, loss is not). The per-partition decision is
/// the pure [`member_seek_offset`](crate::shard::member_seek_offset).
fn filter_seeks_by_committed(
    consumer: &BaseConsumer<BookmarkContext>,
    seeks: Vec<(String, i32, i64)>,
) -> Vec<(String, i32, i64)> {
    let mut query = TopicPartitionList::with_capacity(seeks.len());
    for (topic, partition, _) in &seeks {
        query.add_partition(topic, *partition);
    }
    let committed: HashMap<(String, i32), Option<i64>> =
        match consumer.committed_offsets(query, COMMITTED_LOOKUP_TIMEOUT) {
            Ok(tpl) => committed_map(&tpl),
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "kafka member mode: committed-offsets lookup failed; \
                     seeking every bookmarked partition (may re-read, never loses)"
                );
                return seeks;
            }
        };
    seeks
        .into_iter()
        .filter(|(topic, partition, bookmark)| {
            let c = committed
                .get(&(topic.clone(), *partition))
                .copied()
                .flatten();
            crate::shard::member_seek_offset(*bookmark, c).is_some()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_partition_value_matches_insert() {
        let ops: Vec<(&str, i32, i64)> = vec![
            ("orders", 0, 1),
            ("orders", 1, 5),
            ("orders", 0, 2),
            ("payments", 0, 9),
            ("orders", 1, 6),
            ("", 3, 4),
            ("payments", 0, 10),
            ("ordérs", 0, 11),
            ("", 3, 12),
        ];
        let mut expected: HashMap<(String, i32), i64> = HashMap::new();
        let mut actual: HashMap<(String, i32), i64> = HashMap::new();
        for (topic, partition, value) in ops {
            expected.insert((topic.to_string(), partition), value);
            set_partition_value(&mut actual, topic, partition, value);
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn events_note_delivered_from_matches_note_delivered() {
        let mut by_tuple = PartitionEvents::default();
        let mut by_str = PartitionEvents::default();
        for (topic, partition) in [("t", 0), ("t", 1), ("t", 0), ("u", 0)] {
            by_tuple.note_delivered((topic.to_string(), partition));
            by_str.note_delivered_from(topic, partition);
        }
        by_tuple.note_revoked(("t".into(), 1));
        by_str.note_revoked(("t".into(), 1));
        for tp in [
            ("t".to_string(), 0),
            ("t".to_string(), 1),
            ("u".to_string(), 0),
        ] {
            assert_eq!(
                by_tuple.stale_since_revoke(&tp),
                by_str.stale_since_revoke(&tp)
            );
        }
        assert_eq!(by_tuple.delivered, by_str.delivered);
        assert_eq!(by_tuple.clock, by_str.clock);
    }

    #[test]
    fn blocking_rebalance_work_runs_on_every_runtime_flavor() {
        assert_eq!(off_runtime_worker(|| 1), 1);
        let current = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        assert_eq!(current.block_on(async { off_runtime_worker(|| 2) }), 2);
        let multi = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .build()
            .unwrap();
        assert_eq!(multi.block_on(async { off_runtime_worker(|| 3) }), 3);
    }

    #[test]
    fn start_floors_are_the_assigned_start_offsets() {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("t", 0, Offset::Offset(7)).unwrap();
        tpl.add_partition("t", 1);
        tpl.add_partition("t", 2);
        let committed = HashMap::from([
            (("t".to_string(), 1), Some(3)),
            (("t".to_string(), 2), None),
        ]);
        let floors = start_floors(&tpl, &committed);
        assert_eq!(
            floors,
            HashMap::from([(("t".to_string(), 0), 7), (("t".to_string(), 1), 3)])
        );
        // An unseeked partition outside member mode is pinned to the
        // watermark `auto.offset.reset` names, read at assignment.
        let unseeked = vec![("t".to_string(), 5)];
        let wm = HashMap::from([(("t".to_string(), 5), (2, 40))]);
        let none = HashMap::new();
        assert_eq!(
            member_seeds(&unseeked, &HashMap::new(), &none, &wm, false),
            vec![("t".to_string(), 5, 40)]
        );
        assert_eq!(
            member_seeds(&unseeked, &HashMap::new(), &none, &wm, true),
            vec![("t".to_string(), 5, 2)]
        );
    }

    #[test]
    fn the_lookup_budget_caps_each_lookup_and_runs_out() {
        let fresh = LookupBudget::new(std::time::Duration::from_secs(60));
        assert_eq!(fresh.remaining(), Some(COMMITTED_LOOKUP_TIMEOUT));
        let short = LookupBudget::new(std::time::Duration::from_millis(50));
        assert!(short.remaining().unwrap() <= std::time::Duration::from_millis(50));
        assert_eq!(
            LookupBudget::new(std::time::Duration::ZERO).remaining(),
            None
        );
    }
    use crate::state::{Bookmark, PartitionOffset};

    #[test]
    fn shared_state_round_trips_through_clone() {
        let ctx = BookmarkContext::new();
        let clone = ctx.clone();
        let bookmark = Bookmark {
            partition_offsets: vec![PartitionOffset {
                topic: "t".into(),
                partition: 0,
                offset: 42,
            }],
        };
        *clone.pending_bookmark.lock().unwrap() = Some(bookmark.clone());
        let read_back = ctx.pending_bookmark.lock().unwrap().clone();
        assert_eq!(
            read_back.unwrap().partition_offsets,
            bookmark.partition_offsets
        );
    }

    #[test]
    fn record_error_keeps_first_only() {
        let ctx = BookmarkContext::new();
        ctx.record_error(FaucetError::State("first".into()));
        ctx.record_error(FaucetError::State("second".into()));
        let captured = ctx.callback_error.lock().unwrap().take().unwrap();
        match captured {
            FaucetError::State(msg) => assert_eq!(msg, "first"),
            other => panic!("expected State, got {other:?}"),
        }
    }

    #[test]
    fn a_later_assign_resumes_from_the_start_bookmark_advanced_by_deliveries() {
        let ctx = BookmarkContext::new();
        assert!(ctx.reassign_bookmark().is_none(), "nothing known yet");
        *ctx.start_offsets.lock().unwrap() = Some(Bookmark {
            partition_offsets: vec![
                PartitionOffset {
                    topic: "t".into(),
                    partition: 0,
                    offset: 10,
                },
                PartitionOffset {
                    topic: "t".into(),
                    partition: 1,
                    offset: 20,
                },
            ],
        });
        ctx.note_delivered("t", 1, 27);
        ctx.note_delivered("t", 2, 3);
        let b = ctx.reassign_bookmark().unwrap();
        let got: Vec<(&str, i32, i64)> = b
            .partition_offsets
            .iter()
            .map(|p| (p.topic.as_str(), p.partition, p.offset))
            .collect();
        assert_eq!(got, vec![("t", 0, 10), ("t", 1, 27), ("t", 2, 3)]);

        ctx.member_mode.store(true, Ordering::Release);
        let b = ctx.reassign_bookmark().unwrap();
        assert_eq!(
            b.partition_offsets.len(),
            2,
            "member mode re-applies only the durable start bookmark, never this run's deliveries"
        );
        *ctx.start_offsets.lock().unwrap() = None;
        assert!(ctx.reassign_bookmark().is_none());
    }

    #[test]
    fn a_revoke_after_the_last_delivery_makes_an_offset_stale() {
        let tp = ("t".to_string(), 0);
        let mut ev = PartitionEvents::default();
        assert!(!ev.stale_since_revoke(&tp));
        ev.note_delivered(tp.clone());
        assert!(!ev.stale_since_revoke(&tp));
        ev.note_revoked(tp.clone());
        assert!(ev.stale_since_revoke(&tp), "revoked after the delivery");
        ev.note_delivered(tp.clone());
        assert!(
            !ev.stale_since_revoke(&tp),
            "delivered again after re-assignment"
        );
        let other = ("t".to_string(), 1);
        ev.note_revoked(other.clone());
        assert!(ev.stale_since_revoke(&other));
    }

    #[test]
    fn a_bookmark_below_the_log_start_resumes_at_the_log_start() {
        assert_eq!(clamp_to_log_start(5, Some(20)), (20, 15));
        assert_eq!(clamp_to_log_start(25, Some(20)), (25, 0));
        assert_eq!(clamp_to_log_start(20, Some(20)), (20, 0));
        assert_eq!(clamp_to_log_start(5, None), (5, 0));
    }

    #[test]
    fn committed_offsets_below_the_log_start_are_clamped() {
        let tp = |p: i32| ("t".to_string(), p);
        let assigned = vec![tp(0), tp(1), tp(2), tp(3), tp(4)];
        let committed: HashMap<_, _> = [
            (tp(0), Some(5)),
            (tp(1), Some(50)),
            (tp(2), Some(5)),
            (tp(3), None),
        ]
        .into();
        let seeks: HashMap<_, _> = [(tp(2), 5)].into();
        let lows: HashMap<_, _> = [(tp(0), 20), (tp(1), 20), (tp(2), 20), (tp(3), 20)].into();
        assert_eq!(
            committed_clamps(&assigned, &committed, &seeks, &lows),
            vec![("t".to_string(), 0, 20, 15)]
        );
    }

    #[test]
    fn plain_pins_start_at_the_group_committed_offset_when_there_is_one() {
        let tp = |p: i32| ("t".to_string(), p);
        let unseeked = vec![tp(0), tp(1), tp(2)];
        let committed: HashMap<_, _> = [(tp(0), Some(7)), (tp(1), Some(1)), (tp(2), None)].into();
        let marks: HashMap<_, _> = [(tp(0), (0, 50)), (tp(1), (4, 50)), (tp(2), (2, 50))].into();
        let (pins, clamps) = plain_pins(&unseeked, &committed, &marks, false);
        assert_eq!(
            pins,
            vec![("t".into(), 0, 7), ("t".into(), 1, 4), ("t".into(), 2, 50)],
            "committed 0 resumes there, 1 is clamped to the log start, 2 follows latest"
        );
        assert_eq!(clamps, vec![("t".to_string(), 1, 4, 3)]);
        let (pins, _) = plain_pins(&unseeked, &HashMap::new(), &marks, true);
        assert_eq!(
            pins,
            vec![("t".into(), 0, 0), ("t".into(), 1, 4), ("t".into(), 2, 2)]
        );
    }

    #[test]
    fn member_seeds_cover_only_partitions_the_group_never_committed() {
        let tp = |p: i32| ("t".to_string(), p);
        let assigned = vec![tp(0), tp(1), tp(2), tp(3)];
        let committed: HashMap<_, _> = [
            (tp(0), Some(7)),
            (tp(1), None),
            (tp(2), None),
            (tp(3), None),
        ]
        .into();
        let seeks: HashMap<_, _> = [(tp(1), 40)].into();
        let marks: HashMap<_, _> = [(tp(2), (3, 9))].into();
        assert_eq!(
            member_seeds(&assigned, &committed, &seeks, &marks, false),
            vec![("t".into(), 1, 40), ("t".into(), 2, 9)],
            "committed partition 0 is left alone, 3 has no known position"
        );
        assert_eq!(
            member_seeds(&assigned, &committed, &seeks, &marks, true),
            vec![("t".into(), 1, 40), ("t".into(), 2, 3)]
        );
    }

    #[test]
    fn watermarks_pair_only_partitions_with_both_ends() {
        let tp = |p: i32| ("t".to_string(), p);
        let lows: HashMap<_, _> = [(tp(0), 3), (tp(1), 0)].into();
        let highs: HashMap<_, _> = [(tp(0), 9), (tp(2), 5)].into();
        assert_eq!(pair_watermarks(&lows, &highs), [(tp(0), (3, 9))].into());
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset("t", 0, Offset::Offset(4)).unwrap();
        tpl.add_partition_offset("t", 1, Offset::End).unwrap();
        assert_eq!(offsets_map(&tpl), [(tp(0), 4)].into());
    }

    #[test]
    fn resume_bookmark_is_none_when_nothing_is_known() {
        assert!(resume_bookmark(None, &HashMap::new()).is_none());
    }

    fn offsets_of(b: &Bookmark) -> HashMap<(String, i32), i64> {
        b.partition_offsets
            .iter()
            .map(|p| ((p.topic.clone(), p.partition), p.offset))
            .collect()
    }

    #[test]
    fn a_retry_is_offered_only_inside_the_budget_and_never_at_zero() {
        let budget = Duration::from_secs(15);
        // Backoff doubles from 250 ms and is capped at 2 s.
        assert_eq!(
            next_retry(Duration::ZERO, budget, 1),
            Some(Duration::from_millis(250))
        );
        assert_eq!(
            next_retry(Duration::from_secs(1), budget, 2),
            Some(Duration::from_millis(500))
        );
        assert_eq!(
            next_retry(Duration::from_secs(1), budget, 9),
            Some(Duration::from_secs(2))
        );
        // The wait that would overrun the budget ends the retries.
        assert_eq!(next_retry(Duration::from_secs(14), budget, 9), None);
        // A zero budget makes exactly one attempt.
        assert_eq!(next_retry(Duration::ZERO, Duration::ZERO, 1), None);
    }

    #[test]
    fn retry_within_makes_one_attempt_at_zero_and_stops_at_success() {
        let mut calls = 0;
        let out: Result<(), &str> = retry_within(Duration::ZERO, || {
            calls += 1;
            Err("down")
        });
        assert_eq!((out, calls), (Err("down"), 1));
        let mut calls = 0;
        let out: Result<i32, &str> = retry_within(Duration::from_secs(5), || {
            calls += 1;
            if calls < 3 { Err("flap") } else { Ok(7) }
        });
        assert_eq!((out, calls), (Ok(7), 3));
    }

    #[test]
    fn unresolved_starts_need_neither_a_commit_nor_a_watermark() {
        let tp = |p: i32| ("t".to_string(), p);
        let committed: Committed = [(tp(0), Some(5)), (tp(1), None)].into();
        let marks: HashMap<_, _> = [(tp(2), (0, 9))].into();
        assert_eq!(
            unresolved_starts(&[tp(0), tp(1), tp(2), tp(3)], &committed, &marks),
            vec![tp(1), tp(3)]
        );
    }

    #[test]
    fn a_first_floor_resumes_a_partition_that_delivered_nothing() {
        let tp = |p: i32| ("t".to_string(), p);
        let first: HashMap<_, _> = [(tp(0), 40), (tp(1), 7)].into();
        // Floor only.
        let b = resume_bookmark_with_floors(None, &first, &HashMap::new()).unwrap();
        assert_eq!(offsets_of(&b), first);
        // Delivered beats the floor.
        let delivered: HashMap<_, _> = [(tp(0), 55)].into();
        let b = resume_bookmark_with_floors(None, &first, &delivered).unwrap();
        assert_eq!(offsets_of(&b), [(tp(0), 55), (tp(1), 7)].into());
        // The start bookmark beats the floor.
        let start = Bookmark {
            partition_offsets: vec![PartitionOffset {
                topic: "t".into(),
                partition: 1,
                offset: 3,
            }],
        };
        let b = resume_bookmark_with_floors(Some(&start), &first, &HashMap::new()).unwrap();
        assert_eq!(offsets_of(&b), [(tp(0), 40), (tp(1), 3)].into());
        assert!(resume_bookmark_with_floors(None, &HashMap::new(), &HashMap::new()).is_none());
    }

    #[test]
    fn first_floors_survive_a_revoke_and_clear_with_the_cycle() {
        let ctx = BookmarkContext::new();
        let tp = ("t".to_string(), 0);
        ctx.first_floors.lock().unwrap().insert(tp.clone(), 9);
        // A revoke touches assign_floors, never the cycle's first floors.
        ctx.assign_floors.lock().unwrap().insert(tp.clone(), 9);
        ctx.assign_floors.lock().unwrap().remove(&tp);
        assert_eq!(
            ctx.reassign_bookmark().map(|b| offsets_of(&b)),
            Some([(tp.clone(), 9)].into())
        );
        // A new durable position (apply_start_bookmark) starts a new cycle.
        ctx.start_cycle();
        assert!(ctx.reassign_bookmark().is_none());
        ctx.first_floors.lock().unwrap().insert(tp, 4);
        ctx.end_cycle();
        assert!(ctx.first_floors.lock().unwrap().is_empty());
    }

    #[test]
    fn the_start_lookup_defaults_and_can_be_set() {
        assert_eq!(BookmarkContext::new().start_lookup(), DEFAULT_START_LOOKUP);
        assert_eq!(
            BookmarkContext::new()
                .with_start_lookup(Duration::ZERO)
                .start_lookup(),
            Duration::ZERO
        );
    }
}
