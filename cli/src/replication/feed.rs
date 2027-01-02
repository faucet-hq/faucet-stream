//! One change stream, many tables (#731). The demultiplexer reads the shared
//! CDC source once and hands each table's records — with the stream's own
//! bookmarks — to that table's pipeline through a [`ChannelSource`]. Every
//! table pipeline is an ordinary executor run with its own sink, governance,
//! delivery mode and state key, so a table commits its position only after its
//! own sink has flushed; the stream resumes from the earliest table and each
//! table skips what it has already applied.

use crate::replication::tables::{Route, Router};
use chrono::{DateTime, Utc};
use faucet_core::{FaucetError, Source, StreamPage};
use futures::StreamExt;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// Pages buffered per table before the stream waits on that table's sink.
const CHANNEL_CAPACITY: usize = 4;

/// How often an idle table is sent a bookmark-only page, so its committed
/// position (and the stream's resume point) keeps up with the stream.
pub const IDLE_FLUSH: Duration = Duration::from_secs(5);

/// How often a send that found the table's queue full re-checks whether the
/// table is still making progress.
const STALL_CHECK: Duration = Duration::from_secs(1);

/// How long a table may block the shared stream before it is warned about.
const BLOCKED_WARN_AFTER: Duration = Duration::from_secs(10);

/// When a table's pipeline last made progress: it opened, or it took the next
/// page after finishing the previous one. The demux reads it to tell a slow
/// table from a stuck one.
#[derive(Clone)]
struct Progress(Arc<Mutex<Instant>>);

impl Progress {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }

    fn touch(&self) {
        if let Ok(mut at) = self.0.lock() {
            *at = Instant::now();
        }
    }

    fn since(&self) -> Duration {
        self.0.lock().map_or(Duration::ZERO, |at| at.elapsed())
    }
}

/// The demux side of one table's feed.
pub struct TableFeed {
    pub table: String,
    tx: mpsc::Sender<StreamPage>,
    ready: oneshot::Receiver<Option<Value>>,
    progress: Progress,
}

/// A [`Source`] fed by the demultiplexer. It reports the underlying CDC
/// source's identity (connector name, state schema, replay guarantee) so the
/// table's state and exactly-once watermark are those of the real stream.
pub struct ChannelSource {
    inner: Arc<dyn Source>,
    table: String,
    live: LiveStats,
    progress: Progress,
    start: Mutex<Option<Value>>,
    ready: Mutex<Option<oneshot::Sender<Option<Value>>>>,
    rx: tokio::sync::Mutex<Option<mpsc::Receiver<StreamPage>>>,
}

/// A connected feed pair for `table`. `live` is where the table's confirmed
/// pages are recorded: [`ChannelSource`] marks a page applied only when its
/// pipeline asks for the next one.
pub fn channel(table: &str, inner: Arc<dyn Source>, live: LiveStats) -> (TableFeed, ChannelSource) {
    let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
    let (ready_tx, ready_rx) = oneshot::channel();
    let progress = Progress::new();
    (
        TableFeed {
            table: table.to_string(),
            tx,
            ready: ready_rx,
            progress: progress.clone(),
        },
        ChannelSource {
            inner,
            table: table.to_string(),
            live,
            progress,
            start: Mutex::new(None),
            ready: Mutex::new(Some(ready_tx)),
            rx: tokio::sync::Mutex::new(Some(rx)),
        },
    )
}

#[async_trait::async_trait]
impl Source for ChannelSource {
    // Only the stream's identity reaches the shared CDC source: the records come
    // from the demux channel, and reads, probes, cancellation and run hooks on the
    // real stream belong to the demux, not to one table's pipeline.
    faucet_core::forward_source!(inner; except
        fetch_with_context, stream_pages, apply_start_bookmark, state_key, fetch_all,
        fetch_with_context_incremental, fetch_all_incremental, supports_columnar, stream_batches,
        native_output_formats, stream_native, capture_resume_position, lag, is_shardable,
        enumerate_shards, apply_shard, range_digest, supports_discover, discover,
        set_roundtrip_recorder, set_run_clock, set_cancel, check);

    async fn fetch_with_context(
        &self,
        ctx: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let mut out = Vec::new();
        let mut pages = self.stream_pages(ctx, faucet_core::DEFAULT_BATCH_SIZE);
        while let Some(page) = pages.next().await {
            out.extend(page?.records);
        }
        Ok(out)
    }

    fn stream_pages<'a>(
        &'a self,
        _ctx: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn futures::Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        Box::pin(faucet_core::async_stream::try_stream! {
            let start = self.start.lock().map(|g| g.clone()).unwrap_or(None);
            let ready = self.ready.lock().ok().and_then(|mut g| g.take());
            if let Some(tx) = ready {
                let _ = tx.send(start);
            }
            let rx = self.rx.lock().await.take();
            self.progress.touch();
            if let Some(mut rx) = rx {
                while let Some(page) = rx.recv().await {
                    let bookmarked = page.bookmark.is_some();
                    yield page;
                    // Resumed: the pipeline asks for the next page only after
                    // it finished the previous one — for a bookmark-carrying
                    // page, after its sink flush and state write. That is the
                    // moment the table has applied the position, never when
                    // the page was merely queued (R176).
                    self.progress.touch();
                    if bookmarked {
                        confirm_applied(&self.live, &self.table);
                    }
                }
            }
        })
    }

    async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
        if let Ok(mut g) = self.start.lock() {
            *g = Some(bookmark);
        }
        Ok(())
    }

    fn state_key(&self) -> Option<String> {
        Some(
            self.inner
                .state_key()
                .unwrap_or_else(|| "mirror".to_string()),
        )
    }
}

/// A source with nothing to read and no identity of its own — backs the empty
/// feed of an atomic destination truncate.
pub struct EmptySource;

#[async_trait::async_trait]
impl Source for EmptySource {
    async fn fetch_with_context(
        &self,
        _ctx: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Ok(Vec::new())
    }

    fn connector_name(&self) -> &'static str {
        "mirror"
    }
}

/// Live per-table counters the orchestrator folds into the marker.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TableLive {
    /// Change records routed since the marker last took them.
    pub changes: u64,
    /// Last time the table's pipeline confirmed a bookmark-carrying page.
    pub last_applied_at: Option<DateTime<Utc>>,
    /// Last time the stream handed the table a bookmark-carrying page. Held in
    /// memory only: lag is judged against it.
    pub last_offered_at: Option<DateTime<Utc>>,
    /// When the table's feed first opened in this process.
    pub started_at: Option<DateTime<Utc>>,
}

/// Shared live counters, keyed by table.
pub type LiveStats = Arc<Mutex<BTreeMap<String, TableLive>>>;

fn confirm_applied(live: &LiveStats, table: &str) {
    if let Ok(mut g) = live.lock() {
        g.entry(table.to_string()).or_default().last_applied_at = Some(Utc::now());
    }
}

/// What a demux cycle needs besides its feeds.
#[derive(Debug, Clone)]
pub struct DemuxOptions {
    /// The no-progress window after which a table whose queue is full is
    /// dropped from the cycle (`mirror.tables.stalled_send_secs`).
    pub stalled_send: Duration,
    /// The mirror's name, for the blocked-time gauge and stall counter.
    pub pipeline: String,
}

impl Default for DemuxOptions {
    fn default() -> Self {
        Self {
            stalled_send: Duration::from_secs(30),
            pipeline: String::new(),
        }
    }
}

/// Register the HELP text of the mirror feed's metrics.
pub fn describe() {
    metrics::describe_gauge!(
        "faucet_mirror_table_blocked_seconds",
        "Seconds the shared stream has waited for this table's pipeline to take a page (0 when not blocked)."
    );
    metrics::describe_counter!(
        "faucet_mirror_table_stalls_total",
        "Times a table was dropped from a stream cycle for making no progress."
    );
}

/// How one stream cycle ended.
#[derive(Debug, Default)]
pub struct DemuxOutcome {
    /// Matching tables seen on the stream that the mirror does not know.
    pub new_tables: BTreeSet<String>,
    /// Tables whose pipeline went away before or during the cycle.
    pub dead: BTreeSet<String>,
    /// Tables that opened without a committed position and whose last known
    /// position (the snapshot join point) is older than where the stream
    /// starts for the others, with the reason: they are not streamed and must
    /// be snapshotted again (rewinding the shared stream for them would replay
    /// every table and may start before what the server still retains).
    pub resnapshot: BTreeMap<String, String>,
    /// The stream position the cycle started from.
    pub started_at: Option<Value>,
    /// Tables dropped from the cycle because their pipeline made no progress
    /// for `stalled_send` while their queue was full, with the reason. Each
    /// resumes from its own committed position in a later cycle.
    pub stalled: BTreeMap<String, String>,
    /// Tables that were offered the stream's final position this cycle: when
    /// their pipelines then finish cleanly they have applied it.
    pub reached_final: BTreeSet<String>,
}

struct FeedState {
    table: String,
    tx: Option<mpsc::Sender<StreamPage>>,
    position: Option<Value>,
    last_sent: Option<Value>,
    last_sent_at: Instant,
    /// The bookmark of the last page fully offered to this table (sent, or
    /// skipped because it carried nothing for it or was already applied).
    offered: Option<Value>,
    progress: Progress,
}

/// Give every opened feed without a position its `committed` position when
/// that is not older than where the stream starts for the others (it rewinds
/// nothing); drop the rest from the cycle and list them for a new snapshot.
fn settle_missing_positions(
    source: &dyn Source,
    states: Vec<FeedState>,
    floors: &[Value],
    committed: &BTreeMap<String, Value>,
    outcome: &mut DemuxOutcome,
) -> Vec<FeedState> {
    let others: Vec<Value> = states
        .iter()
        .filter_map(|s| s.position.clone())
        .chain(floors.iter().cloned())
        .collect();
    let start = if others.is_empty() {
        None
    } else {
        source.position_min(&others)
    };
    let mut kept = Vec::with_capacity(states.len());
    for mut st in states {
        if st.position.is_some() {
            kept.push(st);
            continue;
        }
        let join = committed.get(&st.table);
        let usable = join.filter(|join| {
            others.is_empty()
                || start
                    .as_ref()
                    .is_some_and(|s| source.position_le(s, join) == Some(true))
        });
        match usable {
            Some(join) => {
                tracing::warn!(
                    table = %st.table,
                    "mirror: table '{}' has no committed position in its state key; resuming it \
                     from its last known position (its snapshot join point) — changes since then \
                     are applied again",
                    st.table
                );
                st.position = Some(join.clone());
                kept.push(st);
            }
            None => {
                let reason = if join.is_some() {
                    "the table's state key holds no position and its last known position is \
                     older than the stream's other tables; the table must be snapshotted again"
                } else {
                    "no committed position; the table must be snapshotted again"
                };
                tracing::warn!(table = %st.table, "mirror: {reason}");
                outcome.dead.insert(st.table.clone());
                outcome
                    .resnapshot
                    .insert(st.table.clone(), reason.to_string());
            }
        }
    }
    kept
}

/// Run one cycle of the shared stream: wait for every table pipeline to open
/// (reporting its committed position), resume the source from the earliest
/// one — never past a `floor` (the join position of a table still
/// snapshotting, or the committed position of a table that failed to open,
/// which the stream must keep for it) — route each record to its table, and
/// close every feed when the source ends, `cancel` fires, or a new matching
/// table appears. `committed` holds each table's last committed position: a
/// feed whose pipeline never opens holds the stream at it, because the
/// source may confirm the start position to its server (postgres-cdc lets
/// the server recycle WAL before it) and the table resumes from there later.
/// A feed that opens without a position (its state key is gone) resumes from
/// its `committed` position when that is not older than the other start
/// positions; otherwise it is not streamed and is listed in
/// [`DemuxOutcome::resnapshot`].
#[allow(clippy::too_many_arguments)] // one cycle's inputs, each of a different kind
pub async fn run_demux(
    source: Arc<dyn Source>,
    feeds: Vec<TableFeed>,
    router: Router,
    mut floors: Vec<Value>,
    committed: BTreeMap<String, Value>,
    cancel: CancellationToken,
    live: LiveStats,
    options: &DemuxOptions,
) -> Result<DemuxOutcome, FaucetError> {
    let mut outcome = DemuxOutcome::default();
    let mut states: Vec<FeedState> = Vec::with_capacity(feeds.len());
    for feed in feeds {
        let opened = tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            r = feed.ready => r.ok(),
        };
        match opened {
            Some(position) => {
                if let Ok(mut g) = live.lock() {
                    g.entry(feed.table.clone())
                        .or_default()
                        .started_at
                        .get_or_insert_with(Utc::now);
                }
                states.push(FeedState {
                    table: feed.table,
                    tx: Some(feed.tx),
                    position,
                    last_sent: None,
                    last_sent_at: Instant::now(),
                    offered: None,
                    progress: feed.progress,
                });
            }
            None => {
                if let Some(position) = committed.get(&feed.table) {
                    floors.push(position.clone());
                }
                outcome.dead.insert(feed.table);
            }
        }
    }
    // A table whose pipeline never opened ends the cycle before it streams:
    // its failure is recorded now and the others reconnect from their
    // committed positions, instead of the stream running on with the table
    // disconnected until the cycle ends on its own (R173).
    if states.is_empty() || cancel.is_cancelled() || !outcome.dead.is_empty() {
        return Ok(outcome);
    }
    let mut states =
        settle_missing_positions(source.as_ref(), states, &floors, &committed, &mut outcome);
    if states.is_empty() {
        return Ok(outcome);
    }

    // Tables already sent back to snapshot do not end the cycle: only a table
    // that goes away while the stream runs does.
    let dead_at_start = outcome.dead.len();
    let positions: Vec<Value> = states
        .iter()
        .filter_map(|s| s.position.clone())
        .chain(floors)
        .collect();
    if !positions.is_empty() {
        let start = source.position_min(&positions).ok_or_else(|| {
            FaucetError::Config(format!(
                "mirror: '{}' cannot order the tables' stream positions, so the shared \
                 stream has no safe resume point",
                source.connector_name()
            ))
        })?;
        source.apply_start_bookmark(start.clone()).await?;
        outcome.started_at = Some(start);
    }

    let ctx = HashMap::new();
    let mut pages = source.stream_pages(&ctx, faucet_core::DEFAULT_BATCH_SIZE);
    let mut last_bookmark: Option<Value> = None;
    let mut uncovered_warned = false;
    let mut result: Result<(), FaucetError> = Ok(());
    loop {
        let next = tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            p = pages.next() => p,
        };
        let page = match next {
            None => break,
            Some(Err(e)) => {
                result = Err(e);
                break;
            }
            Some(Ok(page)) => page,
        };
        let mut buckets: BTreeMap<String, Vec<Value>> = BTreeMap::new();
        for record in page.records {
            let Some(name) = source.record_table(&record) else {
                continue;
            };
            match router.route(&name) {
                Route::Active(t) => buckets.entry(t).or_default().push(record),
                Route::New(t) => {
                    outcome.new_tables.insert(t);
                }
                Route::Held | Route::Ignored => {}
            }
        }
        if page.bookmark.is_some() {
            last_bookmark = page.bookmark.clone();
        }
        // Offer the page to EVERY live table before deciding anything about
        // the cycle: a table that stopped must not make the rest miss records
        // of this page, and no table is told it reached a position whose page
        // it did not get.
        for st in states.iter_mut() {
            let mut records = buckets.remove(&st.table).unwrap_or_default();
            let covered = match (&page.bookmark, &st.position) {
                (Some(b), Some(p)) => source.position_le(b, p) == Some(true),
                _ => false,
            };
            if covered {
                if st.tx.is_some() {
                    note_offered(&mut st.offered, page.bookmark.as_ref());
                }
                continue;
            }
            if let Some(p) = &st.position {
                records.retain(|r| match source.record_covered(r, p) {
                    Some(covered) => !covered,
                    None => {
                        if !uncovered_warned {
                            uncovered_warned = true;
                            tracing::warn!(
                                table = %st.table,
                                "the CDC source cannot tell whether a replayed change was already \
                                 applied (`record_covered` is not implemented); a page that \
                                 straddles this table's committed position is delivered again — \
                                 duplicates on an append destination"
                            );
                        }
                        true
                    }
                });
            }
            let due = page.bookmark.is_some() && st.last_sent_at.elapsed() >= IDLE_FLUSH;
            if records.is_empty() && !due {
                if st.tx.is_some() {
                    note_offered(&mut st.offered, page.bookmark.as_ref());
                }
                continue;
            }
            let n = records.len() as u64;
            send(
                st,
                StreamPage {
                    records,
                    bookmark: page.bookmark.clone(),
                },
                &live,
                n,
                &mut outcome,
                options,
            )
            .await;
        }
        // A table that went away or stalled ends the cycle once the page is
        // distributed: the driver records its failure now and every table
        // reconnects from its committed position (R173).
        if !outcome.new_tables.is_empty()
            || outcome.dead.len() > dead_at_start
            || !outcome.stalled.is_empty()
        {
            break;
        }
    }
    drop(pages);

    if let Some(last) = last_bookmark {
        for st in states.iter_mut() {
            let covered = st
                .position
                .as_ref()
                .is_some_and(|p| source.position_le(&last, p) == Some(true));
            // Only a table that was offered every page up to `last` is told it
            // reached it: one that did not get a page's records must never be
            // sent that page's bookmark.
            if st.offered.as_ref() == Some(&last)
                && st.last_sent.as_ref() != Some(&last)
                && !covered
            {
                send(
                    st,
                    StreamPage {
                        records: Vec::new(),
                        bookmark: Some(last.clone()),
                    },
                    &live,
                    0,
                    &mut outcome,
                    options,
                )
                .await;
            }
            if st.offered.as_ref() == Some(&last) && st.tx.is_some() {
                outcome.reached_final.insert(st.table.clone());
            }
        }
    }
    for st in &states {
        set_blocked_gauge(&options.pipeline, &st.table, 0.0);
    }
    drop(states);
    result.map(|()| outcome)
}

fn set_blocked_gauge(pipeline: &str, table: &str, secs: f64) {
    metrics::gauge!(
        "faucet_mirror_table_blocked_seconds",
        "pipeline" => pipeline.to_string(),
        "table" => table.to_string()
    )
    .set(secs);
}

/// Why a page could not be handed to a table.
#[derive(Debug, PartialEq, Eq)]
enum Refused {
    /// The table's pipeline is gone.
    Closed,
    /// The table made no progress for the stall window with its queue full.
    Stalled,
}

/// Hand `page` to the table. A full queue is waited on while the table keeps
/// making progress (a slow destination is not a stuck one); once its pipeline
/// has confirmed no page for `stalled_send` the table is dropped from the
/// cycle, so a hung sink never holds the shared stream (R173, R3-4).
async fn send(
    st: &mut FeedState,
    page: StreamPage,
    live: &LiveStats,
    records: u64,
    outcome: &mut DemuxOutcome,
    options: &DemuxOptions,
) {
    let Some(tx) = st.tx.clone() else {
        return;
    };
    let bookmark = page.bookmark.clone();
    match offer(&tx, &st.progress, &st.table, options).await {
        Ok(permit) => permit.send(page),
        Err(Refused::Closed) => {
            st.tx = None;
            outcome.dead.insert(st.table.clone());
            return;
        }
        Err(Refused::Stalled) => {
            st.tx = None;
            let message = format!(
                "its pipeline did not accept a page within {}s (no progress with a full queue); \
                 it is retried from its own committed position after a backoff",
                options.stalled_send.as_secs()
            );
            tracing::warn!(table = %st.table, "mirror: table stalled: {message}");
            metrics::counter!(
                "faucet_mirror_table_stalls_total",
                "pipeline" => options.pipeline.clone(),
                "table" => st.table.clone()
            )
            .increment(1);
            set_blocked_gauge(&options.pipeline, &st.table, 0.0);
            outcome.stalled.insert(st.table.clone(), message);
            return;
        }
    }
    if bookmark.is_some() {
        st.last_sent = bookmark.clone();
        st.last_sent_at = Instant::now();
    }
    note_offered(&mut st.offered, bookmark.as_ref());
    if let Ok(mut g) = live.lock() {
        let entry = g.entry(st.table.clone()).or_default();
        entry.changes += records;
        if bookmark.is_some() {
            entry.last_offered_at = Some(Utc::now());
        }
    }
}

/// Record the last bookmark a table was offered: a page without a bookmark
/// keeps the previous one, so the final flush still sees the table as offered
/// up to the last bookmark.
fn note_offered(offered: &mut Option<Value>, bookmark: Option<&Value>) {
    if let Some(b) = bookmark {
        *offered = Some(b.clone());
    }
}

/// Wait for room in the table's queue, giving up only when the table has made
/// no progress for the stall window.
async fn offer<'a>(
    tx: &'a mpsc::Sender<StreamPage>,
    progress: &Progress,
    table: &str,
    options: &DemuxOptions,
) -> Result<mpsc::Permit<'a, StreamPage>, Refused> {
    if tx.is_closed() {
        return Err(Refused::Closed);
    }
    let started = Instant::now();
    let mut warned = false;
    loop {
        match tokio::time::timeout(STALL_CHECK, tx.reserve()).await {
            Ok(Ok(permit)) => {
                if warned || started.elapsed() >= STALL_CHECK {
                    set_blocked_gauge(&options.pipeline, table, 0.0);
                }
                return Ok(permit);
            }
            Ok(Err(_)) => return Err(Refused::Closed),
            Err(_) => {
                let blocked = started.elapsed();
                set_blocked_gauge(&options.pipeline, table, blocked.as_secs_f64());
                if !warned && blocked >= BLOCKED_WARN_AFTER {
                    warned = true;
                    tracing::warn!(
                        table = %table,
                        blocked_secs = blocked.as_secs(),
                        "mirror: the shared stream is waiting for this table's pipeline to take a page"
                    );
                }
                if progress.since() >= options.stalled_send {
                    return Err(Refused::Stalled);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_bookmark_less_page_keeps_the_last_offered_bookmark() {
        let mut offered = None;
        note_offered(&mut offered, Some(&serde_json::json!("B1")));
        note_offered(&mut offered, None);
        assert_eq!(offered, Some(serde_json::json!("B1")));
        note_offered(&mut offered, Some(&serde_json::json!("B2")));
        assert_eq!(offered, Some(serde_json::json!("B2")));
    }

    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn channel_source_forwards_only_the_stream_identity() {
        use faucet_conformance::forwarding::{HookSource, assert_source_forwards_every_hook};
        let probe = HookSource::default();
        let (feed, source) = channel("t", Arc::new(probe.clone()), Default::default());
        drop(feed);
        assert_eq!(source.state_key().as_deref(), Some("hook"));
        assert_source_forwards_every_hook(
            &source,
            &probe,
            &[
                "fetch_with_context",
                "fetch_all",
                "fetch_with_context_incremental",
                "fetch_all_incremental",
                "stream_pages",
                "supports_columnar",
                "stream_batches",
                "native_output_formats",
                "stream_native",
                "apply_start_bookmark",
                "legacy_state_keys",
                "legacy_state_keys_need_validation",
                "capture_resume_position",
                "lag",
                "is_shardable",
                "enumerate_shards",
                "apply_shard",
                "range_digest",
                "supports_discover",
                "discover",
                "set_roundtrip_recorder",
                "set_run_clock",
                "set_cancel",
                "check",
            ],
        )
        .await;
    }

    /// A scripted shared stream: pages of `{table, v}` records whose bookmark is
    /// a plain integer, ordered numerically.
    struct Script {
        pages: Vec<StreamPage>,
        started: Mutex<Option<Value>>,
        fail_after: Option<usize>,
        polls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Source for Script {
        async fn fetch_with_context(
            &self,
            _ctx: &HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![])
        }

        fn stream_pages<'a>(
            &'a self,
            _ctx: &'a HashMap<String, Value>,
            _batch_size: usize,
        ) -> Pin<Box<dyn futures::Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>>
        {
            let start = self
                .started
                .lock()
                .unwrap()
                .clone()
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            let pages: Vec<Result<StreamPage, FaucetError>> = self
                .pages
                .iter()
                .filter(|p| {
                    p.bookmark
                        .as_ref()
                        .and_then(Value::as_u64)
                        .unwrap_or(u64::MAX)
                        > start
                })
                .cloned()
                .enumerate()
                .map(|(i, p)| {
                    self.polls.fetch_add(1, Ordering::SeqCst);
                    match self.fail_after {
                        Some(n) if i >= n => Err(FaucetError::Source("stream broke".into())),
                        _ => Ok(p),
                    }
                })
                .collect();
            Box::pin(futures::stream::iter(pages))
        }

        async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
            *self.started.lock().unwrap() = Some(bookmark);
            Ok(())
        }

        fn record_table(&self, record: &Value) -> Option<String> {
            record.get("table")?.as_str().map(str::to_string)
        }

        fn position_le(&self, a: &Value, b: &Value) -> Option<bool> {
            Some(a.as_u64()? <= b.as_u64()?)
        }

        fn record_covered(&self, record: &Value, position: &Value) -> Option<bool> {
            Some(record.get("at")?.as_u64()? <= position.as_u64()?)
        }

        fn connector_name(&self) -> &'static str {
            "script"
        }
    }

    fn page(bm: u64, tables: &[&str]) -> StreamPage {
        StreamPage {
            // A record no table claims is skipped by the demux.
            records: tables
                .iter()
                .map(|t| json!({"table": t, "v": bm}))
                .chain(std::iter::once(json!({"v": bm})))
                .collect(),
            bookmark: Some(json!(bm)),
        }
    }

    fn script(pages: Vec<StreamPage>) -> Arc<Script> {
        Arc::new(Script {
            pages,
            started: Mutex::new(None),
            fail_after: None,
            polls: AtomicUsize::new(0),
        })
    }

    fn router(active: &[&str], follow: bool) -> Router {
        let set: BTreeSet<String> = active.iter().map(|s| s.to_string()).collect();
        Router {
            active: set.clone(),
            known: set,
            qualifier: None,
            follow: follow.then(|| crate::yaml::from_str("{}").unwrap()),
        }
    }

    /// Open a table pipeline stand-in: apply its start position, stream, and
    /// collect every page it receives.
    async fn consume(src: ChannelSource, start: Option<u64>) -> Vec<StreamPage> {
        if let Some(s) = start {
            src.apply_start_bookmark(json!(s)).await.unwrap();
        }
        let ctx = HashMap::new();
        let mut pages = src.stream_pages(&ctx, 0);
        let mut out = Vec::new();
        while let Some(p) = pages.next().await {
            out.push(p.unwrap());
        }
        out
    }

    #[tokio::test]
    async fn routes_by_table_and_resumes_each_from_its_own_position() {
        let src = script(vec![
            page(1, &["a", "b"]),
            page(2, &["a"]),
            page(3, &["b", "x"]),
        ]);
        let live: LiveStats = Default::default();
        let (fa, ca) = channel("a", src.clone(), live.clone());
        let (fb, cb) = channel("b", src.clone(), live.clone());
        let a = tokio::spawn(consume(ca, Some(0)));
        let b = tokio::spawn(consume(cb, Some(1)));
        let out = run_demux(
            src.clone(),
            vec![fa, fb],
            router(&["a", "b"], false),
            vec![],
            Default::default(),
            CancellationToken::new(),
            live.clone(),
            &DemuxOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            out.started_at,
            Some(json!(0)),
            "resumes from the earliest table"
        );
        let a = a.await.unwrap();
        let b = b.await.unwrap();
        let recs = |ps: &[StreamPage]| {
            ps.iter()
                .flat_map(|p| p.records.iter().map(|r| r["v"].as_u64().unwrap()))
                .collect::<Vec<_>>()
        };
        assert_eq!(recs(&a), vec![1, 2]);
        assert_eq!(recs(&b), vec![3], "page 1 was already applied by b");
        assert_eq!(
            a.last().unwrap().bookmark,
            Some(json!(3)),
            "idle tables get the final position"
        );
        assert_eq!(b.last().unwrap().bookmark, Some(json!(3)));
        assert!(out.new_tables.is_empty() && out.dead.is_empty());
        let live = live.lock().unwrap();
        assert_eq!(live["a"].changes, 2);
        assert_eq!(live["b"].changes, 1);
        assert!(live["a"].last_applied_at.is_some());
    }

    #[tokio::test]
    async fn a_replayed_page_straddling_a_tables_position_drops_what_it_applied() {
        // The replay coalesced changes 1, 2 and 4 into one page that ends past
        // b's committed position 3: b already applied the change at 2.
        let src = script(vec![StreamPage {
            records: vec![
                json!({"table": "a", "at": 1, "v": 1}),
                json!({"table": "b", "at": 2, "v": 2}),
                json!({"table": "b", "at": 4, "v": 4}),
            ],
            bookmark: Some(json!(4)),
        }]);
        let (fa, ca) = channel("a", src.clone(), Default::default());
        let (fb, cb) = channel("b", src.clone(), Default::default());
        let a = tokio::spawn(consume(ca, Some(0)));
        let b = tokio::spawn(consume(cb, Some(3)));
        run_demux(
            src.clone(),
            vec![fa, fb],
            router(&["a", "b"], false),
            vec![],
            Default::default(),
            CancellationToken::new(),
            Default::default(),
            &DemuxOptions::default(),
        )
        .await
        .unwrap();
        let values = |ps: Vec<StreamPage>| {
            ps.iter()
                .flat_map(|p| p.records.iter().map(|r| r["v"].as_u64().unwrap()))
                .collect::<Vec<_>>()
        };
        assert_eq!(values(a.await.unwrap()), vec![1]);
        assert_eq!(
            values(b.await.unwrap()),
            vec![4],
            "no duplicate of change 2"
        );
    }

    /// A table whose pipeline never opens ends the cycle before the stream is
    /// read: its failure is recorded at once and the others reconnect from
    /// their committed positions. (Edited: the test asserted that the stream
    /// went on streaming from the dead table's position while the table stayed
    /// disconnected for the rest of the cycle — the defect R173 fixes.)
    #[tokio::test]
    async fn a_table_that_fails_to_open_ends_the_cycle_before_streaming() {
        let src = script(vec![page(1, &["a"]), page(2, &["a"]), page(3, &["a"])]);
        let (fa, ca) = channel("a", src.clone(), Default::default());
        let (fb, cb) = channel("b", src.clone(), Default::default());
        drop(cb);
        let a = tokio::spawn(consume(ca, Some(2)));
        let committed: BTreeMap<String, Value> =
            [("a".to_string(), json!(2)), ("b".to_string(), json!(1))].into();
        let out = run_demux(
            src.clone(),
            vec![fa, fb],
            router(&["a", "b"], false),
            vec![],
            committed,
            CancellationToken::new(),
            Default::default(),
            &DemuxOptions::default(),
        )
        .await
        .unwrap();
        assert!(out.dead.contains("b"));
        assert_eq!(out.started_at, None, "the stream was never opened");
        assert!(a.await.unwrap().is_empty(), "a's feed was closed unread");
        assert_eq!(src.polls.load(Ordering::SeqCst), 0);
    }

    async fn demux_with_lost_b(
        committed_b: Option<u64>,
        a_at: Option<u64>,
    ) -> (DemuxOutcome, Vec<u64>, Vec<u64>) {
        let src = script((1..=8).map(|bm| page(bm, &["a", "b"])).collect());
        let mut feeds = Vec::new();
        let mut a = None;
        if let Some(at) = a_at {
            let (fa, ca) = channel("a", src.clone(), Default::default());
            feeds.push(fa);
            a = Some(tokio::spawn(consume(ca, Some(at))));
        }
        let (fb, cb) = channel("b", src.clone(), Default::default());
        feeds.push(fb);
        let b = tokio::spawn(consume(cb, None));
        let committed: BTreeMap<String, Value> = committed_b
            .map(|c| [("b".to_string(), json!(c))].into())
            .unwrap_or_default();
        let out = run_demux(
            src.clone(),
            feeds,
            router(&["a", "b"], false),
            vec![],
            committed,
            CancellationToken::new(),
            Default::default(),
            &DemuxOptions::default(),
        )
        .await
        .unwrap();
        let values = |ps: Vec<StreamPage>| {
            ps.iter()
                .flat_map(|p| p.records.iter().map(|r| r["v"].as_u64().unwrap()))
                .collect::<Vec<_>>()
        };
        let a = match a {
            Some(a) => values(a.await.unwrap()),
            None => Vec::new(),
        };
        (out, a, values(b.await.unwrap()))
    }

    /// A table whose state key lost its position resumes from its last known
    /// position when that rewinds nothing for the others.
    #[tokio::test]
    async fn a_table_without_a_position_resumes_from_a_newer_join_point() {
        let (out, a, b) = demux_with_lost_b(Some(6), Some(5)).await;
        assert_eq!(out.started_at, Some(json!(5)));
        assert_eq!(a, vec![6, 7, 8]);
        assert_eq!(b, vec![7, 8], "b is filtered at its join point");
        assert!(out.resnapshot.is_empty() && out.dead.is_empty());
    }

    /// An older join point would rewind the shared stream for every table:
    /// the table goes back to snapshot instead, and the stream starts where
    /// the others are.
    #[tokio::test]
    async fn a_table_whose_join_point_is_older_goes_back_to_snapshot() {
        let (out, a, b) = demux_with_lost_b(Some(2), Some(5)).await;
        assert_eq!(out.started_at, Some(json!(5)), "nothing rewinds");
        assert_eq!(a, vec![6, 7, 8]);
        assert!(b.is_empty(), "b is not streamed");
        assert!(out.dead.contains("b"));
        assert!(out.resnapshot["b"].contains("older"));
    }

    #[tokio::test]
    async fn a_table_with_no_known_position_goes_back_to_snapshot() {
        let (out, a, b) = demux_with_lost_b(None, Some(5)).await;
        assert_eq!(out.started_at, Some(json!(5)));
        assert_eq!(a, vec![6, 7, 8]);
        assert!(b.is_empty());
        assert!(out.resnapshot["b"].contains("no committed position"));
    }

    #[tokio::test]
    async fn a_lone_table_without_a_position_resumes_from_its_join_point() {
        let (out, _, b) = demux_with_lost_b(Some(2), None).await;
        assert_eq!(out.started_at, Some(json!(2)));
        assert_eq!(b, vec![3, 4, 5, 6, 7, 8]);
        assert!(out.resnapshot.is_empty());
    }

    #[tokio::test]
    async fn floors_hold_the_resume_point_back() {
        let src = script(vec![page(1, &["a"]), page(2, &["a"]), page(3, &["a"])]);
        let (fa, ca) = channel("a", src.clone(), Default::default());
        let a = tokio::spawn(consume(ca, Some(2)));
        let out = run_demux(
            src.clone(),
            vec![fa],
            router(&["a"], false),
            vec![json!(1)],
            Default::default(),
            CancellationToken::new(),
            Default::default(),
            &DemuxOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            out.started_at,
            Some(json!(1)),
            "a snapshotting table's floor wins"
        );
        let got: Vec<u64> = a
            .await
            .unwrap()
            .iter()
            .flat_map(|p| p.records.iter().map(|r| r["v"].as_u64().unwrap()))
            .collect();
        assert_eq!(got, vec![3], "the active table still skips what it applied");
    }

    #[tokio::test]
    async fn a_new_matching_table_ends_the_cycle() {
        let src = script(vec![page(1, &["a"]), page(2, &["fresh"]), page(3, &["a"])]);
        let (fa, ca) = channel("a", src.clone(), Default::default());
        let a = tokio::spawn(consume(ca, Some(0)));
        let out = run_demux(
            src.clone(),
            vec![fa],
            router(&["a"], true),
            vec![],
            Default::default(),
            CancellationToken::new(),
            Default::default(),
            &DemuxOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(out.new_tables, BTreeSet::from(["fresh".to_string()]));
        let a = a.await.unwrap();
        assert_eq!(
            a.last().unwrap().bookmark,
            Some(json!(2)),
            "stopped after page 2"
        );
    }

    /// (Edited with the test above: a dead table ends the cycle instead of the
    /// rest streaming on without it.)
    #[tokio::test]
    async fn a_table_that_never_opens_is_dead_and_the_cycle_ends() {
        let src = script(vec![page(1, &["a", "b"])]);
        let (fa, ca) = channel("a", src.clone(), Default::default());
        let (fb, cb) = channel("b", src.clone(), Default::default());
        drop(cb);
        let a = tokio::spawn(consume(ca, Some(0)));
        let out = run_demux(
            src.clone(),
            vec![fa, fb],
            router(&["a", "b"], false),
            vec![],
            Default::default(),
            CancellationToken::new(),
            Default::default(),
            &DemuxOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(out.dead, BTreeSet::from(["b".to_string()]));
        assert_eq!(out.started_at, None);
        assert!(a.await.unwrap().is_empty());
    }

    /// A table whose pipeline goes away mid-cycle is dead, and the cycle ends
    /// once the page in flight has been offered to every table. (Edited: the
    /// test asserted the other table streamed all eight pages with its sibling
    /// gone — the defect.)
    #[tokio::test]
    async fn a_table_that_goes_away_mid_cycle_is_dead_and_ends_the_cycle() {
        let src = script((1..=8).map(|i| page(i, &["a", "b"])).collect());
        let (fa, ca) = channel("a", src.clone(), Default::default());
        let (fb, cb) = channel("b", src.clone(), Default::default());
        let a = tokio::spawn(consume(ca, Some(0)));
        let b = tokio::spawn(async move {
            cb.apply_start_bookmark(json!(0)).await.unwrap();
            let ctx = HashMap::new();
            let mut pages = cb.stream_pages(&ctx, 0);
            pages.next().await;
        });
        let out = run_demux(
            src.clone(),
            vec![fa, fb],
            router(&["a", "b"], false),
            vec![],
            Default::default(),
            CancellationToken::new(),
            Default::default(),
            &DemuxOptions::default(),
        )
        .await
        .unwrap();
        b.await.unwrap();
        assert_eq!(out.dead, BTreeSet::from(["b".to_string()]));
        let a = a.await.unwrap();
        assert!(
            !a.is_empty() && a.len() < 8,
            "a got the pages offered before the cycle ended: {}",
            a.len()
        );
    }

    /// R173: a table in the middle dying on the first page does not make the
    /// others miss it: the page is still offered to every live table, and no
    /// table is sent a bookmark past a page it did not get.
    #[tokio::test]
    async fn a_dead_middle_table_does_not_starve_the_others_of_the_page() {
        let src = script(vec![page(1, &["a", "b", "c"]), page(2, &["a", "b", "c"])]);
        let (fa, ca) = channel("a", src.clone(), Default::default());
        let (fb, cb) = channel("b", src.clone(), Default::default());
        let (fc, cc) = channel("c", src.clone(), Default::default());
        let a = tokio::spawn(consume(ca, Some(0)));
        let c = tokio::spawn(consume(cc, Some(0)));
        // b opens (its stream is polled once) and then goes away.
        let b = tokio::spawn(async move {
            cb.apply_start_bookmark(json!(0)).await.unwrap();
            let ctx = HashMap::new();
            let mut pages = cb.stream_pages(&ctx, 0);
            let _ = tokio::time::timeout(Duration::from_millis(1), pages.next()).await;
            drop(pages);
        });
        // Let b's pipeline close before the first page is offered: its ready
        // signal is already sent, its queue's receiver is gone.
        b.await.unwrap();
        let options = DemuxOptions::default();
        let out = {
            let demux = run_demux(
                src.clone(),
                vec![fa, fb, fc],
                router(&["a", "b", "c"], false),
                vec![],
                Default::default(),
                CancellationToken::new(),
                Default::default(),
                &options,
            );
            demux.await.unwrap()
        };
        assert_eq!(out.dead, BTreeSet::from(["b".to_string()]));
        let recs = |ps: &[StreamPage]| {
            ps.iter()
                .flat_map(|p| p.records.iter().map(|r| r["v"].as_u64().unwrap()))
                .collect::<Vec<_>>()
        };
        let (a, c) = (a.await.unwrap(), c.await.unwrap());
        assert_eq!(recs(&a).first(), Some(&1), "a got page 1");
        assert_eq!(recs(&c).first(), Some(&1), "c got page 1");
        // Neither survivor was sent a bookmark beyond what it was offered.
        let last = |ps: &[StreamPage]| ps.last().and_then(|p| p.bookmark.clone()?.as_u64());
        assert!(last(&a) <= Some(2) && last(&c) <= Some(2));
        assert!(!out.reached_final.contains("b"));
    }

    /// A send waiting on a full queue warns once it has waited long enough and
    /// reports the table closed when its pipeline goes away meanwhile.
    #[tokio::test(start_paused = true)]
    #[allow(clippy::disallowed_methods)] // virtual time stands in for a slow destination
    async fn a_send_waiting_on_a_full_queue_sees_the_pipeline_go_away() {
        let (tx, rx) = mpsc::channel::<StreamPage>(1);
        tx.send(page(1, &["a"])).await.unwrap();
        let progress = Progress::new();
        let options = DemuxOptions {
            stalled_send: Duration::from_secs(600),
            pipeline: "p".into(),
        };
        let (refused, ()) = tokio::join!(offer(&tx, &progress, "a", &options), async move {
            tokio::time::sleep(BLOCKED_WARN_AFTER + Duration::from_secs(2)).await;
            drop(rx);
        });
        assert_eq!(refused.err(), Some(Refused::Closed));
    }

    /// R173 / R3-4: a table that takes nothing while its queue is full is
    /// dropped once the no-progress window passes, and the stream is never
    /// blocked longer than that; the others finish the page first.
    #[tokio::test(start_paused = true)]
    async fn a_table_that_never_consumes_stalls_after_the_window() {
        let src = script((1..=10).map(|i| page(i, &["a", "b"])).collect());
        let (fa, ca) = channel("a", src.clone(), Default::default());
        let (fb, cb) = channel("b", src.clone(), Default::default());
        let a = tokio::spawn(consume(ca, Some(0)));
        // b opens and then never takes a page, keeping its receiver alive.
        let b = tokio::spawn(async move {
            cb.apply_start_bookmark(json!(0)).await.unwrap();
            let ctx = HashMap::new();
            let mut pages = cb.stream_pages(&ctx, 0);
            // Takes the first page and never asks for another.
            pages.next().await;
            std::future::pending::<()>().await;
        });
        let started = Instant::now();
        let out = run_demux(
            src.clone(),
            vec![fa, fb],
            router(&["a", "b"], false),
            vec![],
            Default::default(),
            CancellationToken::new(),
            Default::default(),
            &DemuxOptions {
                stalled_send: Duration::from_secs(30),
                pipeline: "p".into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            out.stalled.keys().collect::<Vec<_>>(),
            vec!["b"],
            "{:?}",
            out.stalled
        );
        assert!(out.stalled["b"].contains("30s"), "{:?}", out.stalled);
        assert!(out.dead.is_empty(), "a stall is not a dead pipeline");
        assert!(
            started.elapsed() < Duration::from_secs(40),
            "the shared stream was not held longer than the window: {:?}",
            started.elapsed()
        );
        assert!(!out.reached_final.contains("b"));
        assert!(!a.await.unwrap().is_empty(), "a finished the page");
        b.abort();
    }

    /// R3-4: a slow table that keeps taking pages is not stalled, however long
    /// one page takes, because the window measures no progress.
    #[tokio::test(start_paused = true)]
    #[allow(clippy::disallowed_methods)] // virtual time stands in for a slow destination
    async fn a_slow_table_that_keeps_progressing_never_stalls() {
        let src = script((1..=12).map(|i| page(i, &["a"])).collect());
        let (fa, ca) = channel("a", src.clone(), Default::default());
        // Takes a page every 20 s: with 4 queued pages the queue is full for
        // far longer than the 30 s window, but progress is steady.
        let a = tokio::spawn(async move {
            ca.apply_start_bookmark(json!(0)).await.unwrap();
            let ctx = HashMap::new();
            let mut pages = ca.stream_pages(&ctx, 0);
            let mut got = 0;
            while pages.next().await.is_some() {
                got += 1;
                tokio::time::sleep(Duration::from_secs(20)).await;
            }
            got
        });
        let out = run_demux(
            src.clone(),
            vec![fa],
            router(&["a"], false),
            vec![],
            Default::default(),
            CancellationToken::new(),
            Default::default(),
            &DemuxOptions {
                stalled_send: Duration::from_secs(30),
                pipeline: "p".into(),
            },
        )
        .await
        .unwrap();
        assert!(out.stalled.is_empty() && out.dead.is_empty());
        assert_eq!(a.await.unwrap(), 12);
    }

    /// R176: a page only counts as applied when the pipeline asks for the next
    /// one, never when it is queued; a source that reports no positions never
    /// leaves a table offered-but-unconfirmed.
    #[tokio::test]
    async fn a_page_is_applied_when_its_pipeline_asks_for_the_next() {
        let live: LiveStats = Default::default();
        let src = script(vec![]);
        let (feed, source) = channel("t", src, live.clone());
        let applied = |live: &LiveStats| {
            live.lock()
                .unwrap()
                .get("t")
                .and_then(|l| l.last_applied_at)
        };
        source.apply_start_bookmark(json!(0)).await.unwrap();
        let ctx = HashMap::new();
        let mut pages = source.stream_pages(&ctx, 0);
        feed.tx
            .send(StreamPage {
                records: vec![json!({"v": 1})],
                bookmark: Some(json!(1)),
            })
            .await
            .unwrap();
        feed.tx
            .send(StreamPage {
                records: vec![json!({"v": 2})],
                bookmark: None,
            })
            .await
            .unwrap();
        // Taking a page does not confirm it.
        assert!(pages.next().await.is_some());
        assert!(
            applied(&live).is_none(),
            "queued and taken, not yet applied"
        );
        // Asking for the next page does: the pipeline finished the first.
        assert!(pages.next().await.is_some());
        assert!(
            applied(&live).is_some(),
            "page 1 confirmed when page 2 was requested"
        );
        let first = applied(&live);
        // A page with no bookmark confirms nothing.
        drop(feed.tx);
        assert!(pages.next().await.is_none());
        assert_eq!(applied(&live), first);
    }

    #[tokio::test]
    async fn source_errors_surface_after_flushing_positions() {
        let src = Arc::new(Script {
            pages: vec![page(1, &["a"]), page(2, &["b"]), page(3, &["a"])],
            started: Mutex::new(None),
            fail_after: Some(2),
            polls: AtomicUsize::new(0),
        });
        let (fa, ca) = channel("a", src.clone(), Default::default());
        let a = tokio::spawn(consume(ca, Some(0)));
        let err = run_demux(
            src.clone(),
            vec![fa],
            router(&["a"], false),
            vec![],
            Default::default(),
            CancellationToken::new(),
            Default::default(),
            &DemuxOptions::default(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("stream broke"), "{err}");
        let a = a.await.unwrap();
        assert_eq!(
            a.last().unwrap().bookmark,
            Some(json!(2)),
            "the last good position is committed"
        );
        assert!(src.polls.load(Ordering::SeqCst) >= 3);
    }

    #[tokio::test]
    async fn cancellation_before_open_streams_nothing() {
        let src = script(vec![page(1, &["a"])]);
        let (fa, _ca) = channel("a", src.clone(), Default::default());
        let cancel = CancellationToken::new();
        cancel.cancel();
        let out = run_demux(
            src.clone(),
            vec![fa],
            router(&["a"], false),
            vec![],
            Default::default(),
            cancel,
            Default::default(),
            &DemuxOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(out.dead, BTreeSet::from(["a".to_string()]));
    }

    #[tokio::test]
    async fn doubles_fetch_nothing() {
        let ctx = HashMap::new();
        assert!(Unordered.fetch_with_context(&ctx).await.unwrap().is_empty());
        let s = script(Vec::new());
        assert!(s.fetch_with_context(&ctx).await.unwrap().is_empty());
    }

    struct Unordered;

    #[async_trait::async_trait]
    impl Source for Unordered {
        async fn fetch_with_context(
            &self,
            _ctx: &HashMap<String, Value>,
        ) -> Result<Vec<Value>, FaucetError> {
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn positions_the_source_cannot_order_are_refused() {
        let src: Arc<dyn Source> = Arc::new(Unordered);
        let (fa, ca) = channel("a", src.clone(), Default::default());
        let (fb, cb) = channel("b", src.clone(), Default::default());
        tokio::spawn(consume(ca, Some(1)));
        tokio::spawn(consume(cb, Some(2)));
        let err = run_demux(
            src,
            vec![fa, fb],
            router(&["a", "b"], false),
            vec![],
            Default::default(),
            CancellationToken::new(),
            Default::default(),
            &DemuxOptions::default(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("cannot order"), "{err}");
    }

    #[tokio::test]
    async fn a_closed_feed_is_an_empty_source() {
        let (feed, source) = channel("t", Arc::new(EmptySource), Default::default());
        drop(feed);
        assert!(
            source
                .fetch_with_context(&HashMap::new())
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(source.connector_name(), "mirror");
        assert!(
            EmptySource
                .fetch_with_context(&HashMap::new())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn channel_source_reports_the_inner_identity() {
        let src = script(vec![]);
        let (_f, c) = channel("a", src.clone(), Default::default());
        assert_eq!(c.connector_name(), "script");
        assert_eq!(c.record_table(&json!({"table": "a"})).as_deref(), Some("a"));
        assert_eq!(c.position_le(&json!(1), &json!(2)), Some(true));
        assert_eq!(c.position_min(&[json!(4), json!(2)]), Some(json!(2)));
        assert_eq!(c.record_covered(&json!({"at": 1}), &json!(1)), Some(true));
        assert_eq!(c.record_covered(&json!({"at": 2}), &json!(1)), Some(false));
        assert_eq!(
            c.state_key().as_deref(),
            Some("mirror"),
            "resumable even when the inner has no key"
        );
        assert_eq!(c.state_schema(), 0);
        assert_eq!(c.migrate_state(0, json!(1)).unwrap(), json!(1));
        assert!(!c.supports_exactly_once());
        assert_eq!(c.replay_guarantee(), src.replay_guarantee());
        assert_eq!(c.dataset_uri(), src.dataset_uri());
        assert_eq!(c.config_schema(), src.config_schema());
        drop(_f);
        assert!(
            c.fetch_with_context(&HashMap::new())
                .await
                .unwrap()
                .is_empty()
        );
    }
}
