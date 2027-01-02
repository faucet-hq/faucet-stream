//! The DynamoDB `Source` implementation: parallel scan / query with
//! per-segment cursors, and DynamoDB Streams CDC with lineage-ordered shard
//! workers, cumulative per-shard bookmarks, gap handling and idle /
//! max-messages termination.

use crate::config::{DynamoDbSourceConfig, OnGap, ReadMode};
use crate::envelope::snapshot_envelope;
use crate::lag::{LagTracker, now_ms, probe_starts};
use crate::lineage::{
    Planner, capture_bookmark, detect_gaps, ids_and_parents, stale_empty_shards, start_for,
    unverified_empty_shards,
};
use crate::scan::{ScanEvent, expressions, run_segment_in};
use crate::sched::Scheduler;
use crate::state::{ScanBookmark, SegmentCursor, StreamBookmark, state_key};
use crate::streams::{
    IteratorOutcome, ShardEvent, acquire_iterator_in, describe_shards_in, peek_oldest_in,
    read_slice_in, refresh_shards,
};
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::types::TableDescription;
use aws_sdk_dynamodbstreams::Client as StreamsClient;
use faucet_common_dynamodb::{KeyAttribute, key_of, key_schema, sdk_error_parts};
use faucet_core::io::{CallContext, CallSlot};
use faucet_core::{FaucetError, ShardSpec, Stream, StreamPage};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type PageStream<'a> = Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>>;

/// Amazon DynamoDB source. See the crate README for semantics.
pub struct DynamoDbSource {
    config: DynamoDbSourceConfig,
    client: Client,
    streams: StreamsClient,
    start_bookmark: Mutex<Option<Value>>,
    shard: Mutex<Option<(u32, u32)>>,
    lag: Mutex<LagTracker>,
    lag_warned: std::sync::atomic::AtomicBool,
    calls: CallSlot,
    complete_read: faucet_core::ReadCompleteness,
}

/// Parse a `{segment, total_segments}` shard descriptor. Pure.
pub(crate) fn parse_segment_shard(spec: &ShardSpec) -> Result<(u32, u32), FaucetError> {
    let get = |k: &str| {
        spec.descriptor
            .get(k)
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
    };
    match (get("segment"), get("total_segments")) {
        (Some(s), Some(t)) if t > 0 && s < t => Ok((s, t)),
        _ => Err(FaucetError::Source(format!(
            "dynamodb: invalid scan shard descriptor {} (expected {{segment, total_segments}})",
            spec.descriptor
        ))),
    }
}

/// Plan `total` scan segments as shards. Pure.
pub(crate) fn plan_segment_shards(total: u32) -> Vec<ShardSpec> {
    (0..total)
        .map(|i| {
            ShardSpec::new(
                i.to_string(),
                json!({"segment": i, "total_segments": total}),
            )
        })
        .collect()
}

/// Wait until `at` through `calls` (ended by its cancel token / deadline),
/// or forever when there is nothing to wait for.
async fn wait_until(calls: &CallContext, at: Option<Instant>) -> Result<(), FaucetError> {
    match at {
        Some(t) => {
            calls
                .wait(t.saturating_duration_since(Instant::now()))
                .await
        }
        None => std::future::pending().await,
    }
}

fn chunk_size(batch_size: usize) -> usize {
    if batch_size == 0 {
        usize::MAX
    } else {
        batch_size
    }
}

/// The recovery replay after a gap resnapshot: `max_messages` must not cut it
/// short (an old event left applied over the fresh snapshot, a live item
/// deleted), so the cap waits until every shard open at the start has read a
/// record created after the recovery began (`tip_ms`) or reported itself caught
/// up (or finished). With no recovery the cap always applies.
#[derive(Debug, Default)]
pub(crate) struct Recovery {
    tip_ms: i64,
    pending: std::collections::BTreeSet<String>,
}

impl Recovery {
    pub(crate) fn begin(tip_ms: i64, shards: impl IntoIterator<Item = String>) -> Self {
        Self {
            tip_ms,
            pending: shards.into_iter().collect(),
        }
    }

    /// `shard` emitted a record created at `created_ms`.
    pub(crate) fn read_to(&mut self, shard: &str, created_ms: i64) {
        if created_ms > self.tip_ms {
            self.pending.remove(shard);
        }
    }

    /// `shard` reported caught up, or finished.
    pub(crate) fn settled(&mut self, shard: &str) {
        self.pending.remove(shard);
    }

    /// Whether `max_messages` may stop the run now.
    pub(crate) fn cap_allowed(&self) -> bool {
        self.pending.is_empty()
    }
}

impl DynamoDbSource {
    /// Create a new DynamoDB source. Validates the config and builds the AWS
    /// clients; no network I/O until streaming.
    pub async fn new(config: DynamoDbSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let region = config.region.as_deref();
        let endpoint = config.endpoint_url.as_deref();
        let client =
            faucet_common_dynamodb::build_client(region, endpoint, &config.credentials).await?;
        let streams =
            faucet_common_dynamodb::build_streams_client(region, endpoint, &config.credentials)
                .await?;
        let complete_read =
            faucet_core::ReadCompleteness::new().with_max_keys(config.resnapshot_max_keys);
        Ok(Self {
            config,
            client,
            streams,
            start_bookmark: Mutex::new(None),
            shard: Mutex::new(None),
            lag: Mutex::new(LagTracker::default()),
            lag_warned: std::sync::atomic::AtomicBool::new(false),
            calls: CallSlot::new(CallContext::new()),
            complete_read,
        })
    }

    async fn describe_table(&self) -> Result<TableDescription, FaucetError> {
        let out = self
            .calls
            .call("describe_table", || async {
                Ok(self
                    .client
                    .describe_table()
                    .table_name(&self.config.table_name)
                    .send()
                    .await)
            })
            .await?
            .map_err(|e| {
                FaucetError::Source(format!(
                    "dynamodb: DescribeTable '{}' failed: {}",
                    self.config.table_name,
                    sdk_error_parts(&e).1
                ))
            })?;
        out.table().cloned().ok_or_else(|| {
            FaucetError::Source(format!(
                "dynamodb: DescribeTable '{}' returned no table",
                self.config.table_name
            ))
        })
    }

    async fn resolve_stream_arn(&self) -> Result<String, FaucetError> {
        if let Some(arn) = &self.config.stream_arn {
            return Ok(arn.clone());
        }
        let desc = self.describe_table().await?;
        desc.latest_stream_arn().map(str::to_string).ok_or_else(|| {
            FaucetError::Source(format!(
                "dynamodb: table '{}' has no stream — enable DynamoDB Streams \
                 (NEW_AND_OLD_IMAGES) or set stream_arn",
                self.config.table_name
            ))
        })
    }

    fn start_bookmark(&self) -> Option<Value> {
        self.start_bookmark
            .lock()
            .expect("bookmark mutex poisoned")
            .clone()
    }

    /// Segments this instance reads and the segment total.
    fn scan_targets(&self) -> (Vec<u32>, u32) {
        match *self.shard.lock().expect("shard mutex poisoned") {
            Some((segment, total)) => (vec![segment], total),
            None if self.config.mode == ReadMode::Scan => {
                ((0..self.config.segments).collect(), self.config.segments)
            }
            None => (vec![0], 1),
        }
    }

    /// Scan/query pages. `snapshot` wraps each item in an `op: "r"` envelope;
    /// `emit_cursors` puts the cumulative cursors on intermediate pages;
    /// `final_bookmark` goes on the last page.
    fn scan_stream<'a>(
        &'a self,
        targets: Vec<u32>,
        total: u32,
        resume: BTreeMap<u32, SegmentCursor>,
        snapshot: Option<Vec<KeyAttribute>>,
        emit_cursors: bool,
        final_bookmark: Value,
    ) -> PageStream<'a> {
        let chunk = chunk_size(self.config.batch_size);
        Box::pin(async_stream::try_stream! {
            let exprs = expressions(&self.config);
            let fingerprint = crate::state::request_fingerprint(&self.config);
            let (tx, mut rx) = tokio::sync::mpsc::channel::<ScanEvent>(16);
            let cursors: BTreeMap<u32, SegmentCursor> = resume
                .into_iter()
                .filter(|(s, _)| targets.contains(s))
                .collect();
            // A fixed pool of workers pulls segments from one queue, so the
            // number of tasks is bounded by `max_concurrency` however many
            // segments there are (up to a million), and each worker clones the
            // config once. The set aborts its tasks when dropped, so a dropped
            // stream stops the reads.
            let queue: std::collections::VecDeque<(u32, Option<SegmentCursor>)> = targets
                .iter()
                .filter_map(|&segment| {
                    let cursor = cursors.get(&segment).cloned();
                    (cursor != Some(SegmentCursor::Done)).then_some((segment, cursor))
                })
                .collect();
            let workers = self.config.max_concurrency.min(queue.len());
            let queue = Arc::new(std::sync::Mutex::new(queue));
            let mut pool = tokio::task::JoinSet::new();
            for _ in 0..workers {
                let queue = queue.clone();
                let client = self.client.clone();
                let config = self.config.clone();
                let exprs = exprs.clone();
                let tx = tx.clone();
                let calls = self.calls.get();
                pool.spawn(async move {
                    loop {
                        let next = queue.lock().expect("segment queue poisoned").pop_front();
                        let Some((segment, cursor)) = next else { break };
                        run_segment_in(
                            &calls, &client, &config, &exprs, segment, total, cursor, tx.clone(),
                        )
                        .await;
                    }
                });
            }
            drop(tx);

            // The cursor bookmark is kept serialized per segment and only the
            // segments that delivered are re-rendered (CDC-L8).
            let mut cursor_json: BTreeMap<u32, Value> = cursors
                .iter()
                .map(|(s, c)| (*s, serde_json::to_value(c).unwrap_or(Value::Null)))
                .collect();
            let bookmark = |json: &BTreeMap<u32, Value>| {
                emit_cursors.then(|| {
                    ScanBookmark::value_of_parts(total, json, Some(fingerprint.as_str()))
                })
            };
            let mut buffer: Vec<Value> = Vec::new();
            let mut total_items = 0usize;
            let mut failure = None;
            while let Some(event) = rx.recv().await {
                match event {
                    ScanEvent::Page { segment, items, next } => {
                        for item in items {
                            let record = match &snapshot {
                                Some(keys) => {
                                    let key = key_of(&item, keys);
                                    snapshot_envelope(item, key, &self.config.table_name)
                                }
                                None => item,
                            };
                            buffer.push(record);
                            total_items += 1;
                            if buffer.len() >= chunk {
                                yield StreamPage {
                                    records: std::mem::take(&mut buffer),
                                    bookmark: bookmark(&cursor_json),
                                };
                            }
                        }
                        cursor_json.insert(
                            segment,
                            serde_json::to_value(&next).unwrap_or(Value::Null),
                        );
                    }
                    ScanEvent::Failed { segment, error } => {
                        tracing::error!(segment, error = %error, "dynamodb: segment failed");
                        failure = Some(error);
                        break;
                    }
                }
            }
            pool.abort_all();
            if let Some(error) = failure {
                Err(error)?;
            }
            tracing::info!(table = %self.config.table_name, items = total_items,
                segments = targets.len(), total_segments = total, "dynamodb scan complete");
            yield StreamPage { records: buffer, bookmark: Some(final_bookmark) };
        })
    }

    /// Lag from the bookmark, without consuming: peek each open shard's
    /// oldest unread record.
    async fn probe_lag(&self) -> Result<Option<faucet_core::SourceLag>, FaucetError> {
        let calls = self.calls.get();
        let arn = self.resolve_stream_arn().await?;
        let described = describe_shards_in(&calls, &self.streams, &arn).await?;
        let bm = self
            .start_bookmark()
            .map(|v| StreamBookmark::parse(&v))
            .transpose()?
            .unwrap_or_default();
        let mut tracker = LagTracker::default();
        for (shard, start) in probe_starts(&bm, &described, self.config.start_position) {
            match peek_oldest_in(&calls, &self.streams, &self.config, &arn, &shard, &start).await? {
                Some(ts) => tracker.observe(&shard, ts),
                None => tracker.caught_up(&shard),
            }
        }
        Ok(tracker.lag(now_ms()))
    }

    /// Whether a run that finds a gap reads the whole table (`on_gap: resnapshot`).
    /// Whether a resnapshot is a complete read whose cleanup deletes the
    /// destination rows of items it did not see.
    fn resnapshots(&self) -> bool {
        self.config.mode == ReadMode::Streams
            && self.config.on_gap == OnGap::Resnapshot
            && self.config.resnapshot_deletes
    }

    fn with_lag(&self, f: impl FnOnce(&mut LagTracker)) {
        if let Ok(mut t) = self.lag.lock() {
            f(&mut t);
        }
    }

    fn cdc_stream<'a>(&'a self) -> PageStream<'a> {
        let chunk = chunk_size(self.config.batch_size);
        Box::pin(async_stream::try_stream! {
            self.with_lag(|t| *t = LagTracker::default());
            self.complete_read.reset();
            let calls = self.calls.get();
            let arn = self.resolve_stream_arn().await?;
            let described = describe_shards_in(&calls, &self.streams, &arn).await?;
            let mut bm = self
                .start_bookmark()
                .map(|v| StreamBookmark::parse(&v))
                .transpose()?
                .unwrap_or_default();

            // After a resnapshot the stream is replayed over the fresh table
            // image. `max_messages` must not cut that replay short (an old event
            // left applied over the snapshot, or a live item deleted, with no
            // later event to repair it), so the cap waits until each shard has
            // read past `recover_tip_ms` (everything that existed when recovery
            // began) or reported itself caught up.
            let mut recovery = Recovery::default();
            let mut gaps = detect_gaps(&bm, &arn, &described);
            let unverified = unverified_empty_shards(&bm, &described);
            if !unverified.is_empty() {
                tracing::warn!(
                    connector = "dynamodb",
                    shards = %unverified.join(", "),
                    "the bookmark predates empty-shard verification, so records written to these \
                     shards and trimmed before this run cannot be detected; verification applies \
                     from this run on"
                );
            }
            if gaps.is_empty() {
                gaps.extend(stale_empty_shards(&bm, &described, crate::state::unix_now()));
            }
            if gaps.is_empty() {
                let (ids, _) = ids_and_parents(&described);
                for (id, seq) in bm.shards.iter().filter(|(id, s)| !s.is_empty() && ids.contains(*id)) {
                    let start = crate::lineage::StartAt::After(seq.clone());
                    if let IteratorOutcome::Trimmed =
                        acquire_iterator_in(&calls, &self.streams, &arn, id, &start).await?
                    {
                        gaps.push(format!("shard {id} was trimmed past sequence {seq}"));
                    }
                }
            }
            if !gaps.is_empty() {
                let reasons = gaps.join("; ");
                match self.config.on_gap {
                    OnGap::Fail => Err(FaucetError::Source(format!(
                        "dynamodb streams: cannot resume table '{}' without losing changes: \
                         {reasons}. Set on_gap: resnapshot to re-read the table, or reset the \
                         pipeline state",
                        self.config.table_name
                    )))?,
                    OnGap::Resnapshot => {
                        if self.resnapshots() {
                            tracing::warn!(table = %self.config.table_name, reasons = %reasons,
                                "dynamodb streams: bookmark is past the trim horizon; \
                                 resnapshotting (a complete read: destination rows of items it \
                                 does not see are deleted after the run)");
                        } else {
                            tracing::warn!(table = %self.config.table_name, reasons = %reasons,
                                "dynamodb streams: bookmark is past the trim horizon; \
                                 resnapshotting without deletes (resnapshot_deletes: false): \
                                 destination rows of items deleted during the gap are kept");
                        }
                        let keys = key_schema(&self.describe_table().await?)?;
                        let capture = capture_bookmark(&arn, &described);
                        let mut snap = self.scan_stream(
                            vec![0], 1, BTreeMap::new(), Some(keys), false, capture.to_value(),
                        );
                        self.complete_read.begin();
                        while let Some(page) = futures::StreamExt::next(&mut snap).await {
                            yield page?;
                        }
                        self.complete_read.complete();
                        bm = capture;
                        recovery = Recovery::begin(
                            crate::lag::now_ms(),
                            described.iter().map(|s| s.id.clone()),
                        );
                    }
                }
            }
            bm.stream_arn = Some(arn.clone());
            let (ids, parents) = ids_and_parents(&described);
            bm.prune_finished(&ids, &parents);
            let mut sched = Scheduler::new(
                Planner::new(described, &bm.finished),
                self.config.shard_concurrency,
            );
            let (tx, mut rx) = tokio::sync::mpsc::channel::<ShardEvent>(64);
            let mut workers = tokio::task::JoinSet::new();
            let idle = self.config.idle_termination_secs.map(Duration::from_secs);
            let max_messages = self.config.max_messages;
            let mut buffer: Vec<Value> = Vec::new();
            let mut total = 0usize;
            let mut failure: Option<FaucetError> = None;
            let mut last_record = Instant::now();
            let admit = |sched: &mut Scheduler, bm: &mut StreamBookmark| {
                let now = Instant::now();
                for id in sched.ready() {
                    // An opened-but-empty shard with a verification time resumes
                    // from its trim horizon with a creation-time floor; one
                    // without (a bookmark that predates verification) reads
                    // from the horizon unfiltered, as before.
                    let verified = (bm.shards.get(&id).map(String::as_str) == Some(""))
                        .then(|| bm.verified_at.get(&id).copied())
                        .flatten();
                    let start = start_for(
                        bm.shards.get(&id).map(String::as_str),
                        sched.planner().parent_known(&id),
                        self.config.start_position,
                    );
                    bm.open(&id);
                    match verified {
                        Some(secs) => sched.admit_verified(&id, secs * 1000, now),
                        None => sched.admit(&id, start, now),
                    }
                }
            };
            admit(&mut sched, &mut bm);

            'consume: loop {
                while workers.try_join_next().is_some() {}
                let now = Instant::now();
                let idle_deadline = idle.map(|w| last_record + w);
                if idle_deadline.is_some_and(|d| now >= d) {
                    tracing::info!(table = %self.config.table_name,
                        "dynamodb streams: idle termination");
                    break 'consume;
                }
                for lease in sched.dispatch(now) {
                    workers.spawn(read_slice_in(
                        calls.clone(),
                        self.streams.clone(),
                        self.config.clone(),
                        arn.clone(),
                        lease,
                        tx.clone(),
                    ));
                }
                if sched.is_idle() {
                    break 'consume;
                }
                let wakeup = sched.next_wakeup();
                let woke = tokio::select! {
                    ev = rx.recv() => Ok(Some(ev)),
                    r = wait_until(&calls, wakeup) => r.map(|()| None),
                    r = wait_until(&calls, idle_deadline) => r.map(|()| None),
                };
                let Some(event) = woke? else {
                    continue 'consume;
                };
                match event {
                    Some(ShardEvent::Records { shard_id, records }) => {
                        if let Some(ts) = records.iter().filter_map(|(_, r)| r["ts_ms"].as_i64()).max() {
                            self.with_lag(|t| t.observe(&shard_id, ts));
                            recovery.read_to(&shard_id, ts);
                        }
                        for (sequence, record) in records {
                            buffer.push(record);
                            total += 1;
                            bm.advance(&shard_id, &sequence);
                            if buffer.len() >= chunk {
                                yield StreamPage {
                                    records: std::mem::take(&mut buffer),
                                    bookmark: Some(bm.to_value()),
                                };
                            }
                            if let Some(max) = max_messages
                                && total >= max
                                && recovery.cap_allowed()
                            {
                                tracing::info!(table = %self.config.table_name, max,
                                    "dynamodb streams: max_messages reached");
                                break 'consume;
                            }
                        }
                        last_record = Instant::now();
                    }
                    Some(ShardEvent::Yielded { lease, delay, caught_up }) => {
                        if caught_up {
                            recovery.settled(&lease.shard_id);
                            self.with_lag(|t| t.caught_up(&lease.shard_id));
                            bm.verify_empty(&lease.shard_id, crate::state::unix_now());
                        }
                        sched.yielded(lease, Instant::now() + delay);
                    }
                    Some(ShardEvent::Done { shard_id }) => {
                        self.with_lag(|t| t.close(&shard_id));
                        recovery.settled(&shard_id);
                        bm.finish(&shard_id);
                        sched.finished(&shard_id);
                        if !sched.planner().has_children(&shard_id) {
                            // The children of a finished shard are only found by
                            // asking again. Giving up quietly would let the run
                            // end "successfully" with a child unread (the next
                            // run finds it through the bookmark's finished list,
                            // but only while it is inside the 24 h retention),
                            // so a refresh that keeps failing fails the run.
                            match refresh_shards(&calls, &self.streams, &arn).await {
                                Ok(fresh) => sched.planner().merge(fresh),
                                Err(e) => {
                                    tracing::error!(error = %e, shard = %shard_id,
                                        "dynamodb streams: shard refresh failed; stopping so \
                                         the child shards are read by the next run");
                                    failure = Some(e);
                                    break 'consume;
                                }
                            }
                        }
                        admit(&mut sched, &mut bm);
                    }
                    Some(ShardEvent::Failed { shard_id, error }) => {
                        tracing::error!(shard = %shard_id, error = %error,
                            "dynamodb streams: shard worker failed");
                        failure = Some(error);
                        break 'consume;
                    }
                    None => break 'consume,
                }
                // The cap was reached while a recovery replay still had to pass
                // the tip; it stops as soon as the last shard has.
                if let Some(max) = max_messages
                    && total >= max
                    && recovery.cap_allowed()
                {
                    tracing::info!(table = %self.config.table_name, max,
                        "dynamodb streams: max_messages reached after the recovery replay");
                    break 'consume;
                }
            }
            rx.close();
            workers.abort_all();
            if let Some(error) = failure {
                Err(error)?;
            }
            tracing::info!(table = %self.config.table_name, records = total,
                "dynamodb streams source complete");
            yield StreamPage { records: buffer, bookmark: Some(bm.to_value()) };
        })
    }
}

#[faucet_core::async_trait]
impl faucet_core::Source for DynamoDbSource {
    async fn fetch_with_context(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        use futures::StreamExt;
        let mut pages = self.stream_pages(context, self.config.batch_size);
        let mut all = Vec::new();
        while let Some(page) = pages.next().await {
            all.extend(page?.records);
        }
        Ok(all)
    }

    fn stream_pages<'a>(
        &'a self,
        _context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> PageStream<'a> {
        if self.config.mode == ReadMode::Streams {
            return self.cdc_stream();
        }
        let (targets, total) = self.scan_targets();
        let resume = self
            .start_bookmark()
            .map(|v| {
                ScanBookmark::from_value(&v)
                    .for_request(total, &crate::state::request_fingerprint(&self.config))
            })
            .unwrap_or_default();
        self.scan_stream(
            targets,
            total,
            resume,
            None,
            true,
            ScanBookmark::default().to_value(),
        )
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(DynamoDbSourceConfig))
            .expect("schema serialization")
    }

    fn state_key(&self) -> Option<String> {
        Some(state_key(self.config.mode, &self.config.table_name))
    }

    async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
        *self.start_bookmark.lock().expect("bookmark mutex poisoned") = Some(bookmark);
        Ok(())
    }

    /// Streams mode: every current shard opened at its trim horizon, so a
    /// CDC run started after a snapshot replays the retained window and
    /// converges. Other modes: `None`.
    async fn capture_resume_position(&self) -> Result<Option<Value>, FaucetError> {
        if self.config.mode != ReadMode::Streams {
            return Ok(None);
        }
        let arn = self.resolve_stream_arn().await?;
        let described = describe_shards_in(&self.calls.get(), &self.streams, &arn).await?;
        Ok(Some(capture_bookmark(&arn, &described).to_value()))
    }

    fn capabilities(&self) -> faucet_core::Capabilities {
        faucet_core::Capabilities::of_source(self)
            .to_builder()
            .reports_lag(self.config.mode == ReadMode::Streams)
            .table_routing(self.config.mode == ReadMode::Streams)
            .complete_reads(self.resnapshots())
            .build()
    }

    fn read_completeness(&self) -> Option<faucet_core::ReadCompleteness> {
        self.resnapshots().then(|| self.complete_read.clone())
    }

    /// Streams mode: now minus the creation time of the newest record read
    /// from each open shard, the largest across shards; before this run has
    /// read, the age of each open shard's oldest unconsumed record at the
    /// bookmark (one `Limit: 1` read per shard). A shard with nothing to read
    /// counts as caught up. A failed probe is logged once and reported as no
    /// lag. Other modes: `None`.
    async fn lag(&self) -> Result<Option<faucet_core::SourceLag>, FaucetError> {
        if self.config.mode != ReadMode::Streams {
            return Ok(None);
        }
        if let Some(lag) = self.lag.lock().ok().and_then(|t| t.lag(now_ms())) {
            return Ok(Some(lag));
        }
        match self.probe_lag().await {
            Ok(lag) => Ok(lag),
            Err(e) => {
                if !self
                    .lag_warned
                    .swap(true, std::sync::atomic::Ordering::Relaxed)
                {
                    tracing::warn!(error = %e,
                        "dynamodb streams: lag probe failed; lag is not reported (logged once)");
                }
                Ok(None)
            }
        }
    }

    fn is_shardable(&self) -> bool {
        self.config.mode == ReadMode::Scan
    }

    /// One shard per scan segment: `segments` when configured above 1,
    /// otherwise `target`.
    async fn enumerate_shards(&self, target: usize) -> Result<Vec<ShardSpec>, FaucetError> {
        if self.config.mode != ReadMode::Scan {
            return Ok(vec![ShardSpec::whole()]);
        }
        let total = if self.config.segments > 1 {
            self.config.segments
        } else {
            u32::try_from(target)
                .unwrap_or(crate::config::MAX_SEGMENTS)
                .clamp(1, crate::config::MAX_SEGMENTS)
        };
        Ok(plan_segment_shards(total))
    }

    async fn apply_shard(&self, shard: &ShardSpec) -> Result<(), FaucetError> {
        if shard.is_whole() {
            return Ok(());
        }
        if self.config.mode != ReadMode::Scan {
            return Err(FaucetError::Source(format!(
                "dynamodb: mode {} is not shardable",
                self.config.mode.as_str()
            )));
        }
        let parsed = parse_segment_shard(shard)?;
        *self.shard.lock().expect("shard mutex poisoned") = Some(parsed);
        Ok(())
    }

    fn supports_discover(&self) -> bool {
        true
    }

    /// `ListTables` + `DescribeTable` per table (metadata only).
    async fn discover(&self) -> Result<Vec<faucet_core::DatasetDescriptor>, FaucetError> {
        let mut names = Vec::new();
        let mut start: Option<String> = None;
        loop {
            let out = self
                .calls
                .call("list_tables", || async {
                    Ok(self
                        .client
                        .list_tables()
                        .set_exclusive_start_table_name(start.clone())
                        .send()
                        .await)
                })
                .await?
                .map_err(|e| {
                    FaucetError::Source(format!(
                        "dynamodb: ListTables failed: {}",
                        sdk_error_parts(&e).1
                    ))
                })?;
            names.extend(out.table_names().iter().cloned());
            start = out.last_evaluated_table_name().map(str::to_string);
            if start.is_none() {
                break;
            }
        }
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            let desc = self
                .calls
                .call("describe_table", || async {
                    Ok(self.client.describe_table().table_name(&name).send().await)
                })
                .await?
                .map_err(|e| {
                    FaucetError::Source(format!(
                        "dynamodb: DescribeTable '{name}' failed: {}",
                        sdk_error_parts(&e).1
                    ))
                })?;
            if let Some(d) = desc
                .table()
                .and_then(crate::discover::descriptor_from_table)
            {
                out.push(d);
            }
        }
        Ok(out)
    }

    fn connector_name(&self) -> &'static str {
        "dynamodb"
    }

    fn set_call_context(&self, ctx: CallContext) {
        self.calls.install(ctx);
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.calls.install_recorder(recorder);
    }

    fn record_table(&self, record: &Value) -> Option<String> {
        stream_record_table(self.config.mode, record)
    }

    fn dataset_uri(&self) -> String {
        format!(
            "dynamodb://{}/{}",
            self.config.region.as_deref().unwrap_or("default"),
            self.config.table_name
        )
    }

    /// Side-effect-free probe: `DescribeTable`, plus `DescribeStream` in
    /// streams mode (no records read, no iterator opened).
    async fn check(
        &self,
        ctx: &faucet_core::CheckContext,
    ) -> Result<faucet_core::CheckReport, FaucetError> {
        use faucet_core::{CheckReport, Probe};
        let start = std::time::Instant::now();
        let mut report = CheckReport::default();
        let table = tokio::time::timeout(ctx.timeout, self.describe_table()).await;
        let stream_arn = match table {
            Err(_) => {
                report
                    .probes
                    .push(Probe::fail("describe_table", start.elapsed(), "timed out"));
                return Ok(report);
            }
            Ok(Err(e)) => {
                report.probes.push(Probe::fail(
                    "describe_table",
                    start.elapsed(),
                    e.to_string(),
                ));
                return Ok(report);
            }
            Ok(Ok(desc)) => {
                report
                    .probes
                    .push(Probe::pass("describe_table", start.elapsed()));
                if self.config.mode == ReadMode::Streams {
                    let view = desc
                        .stream_specification()
                        .and_then(|s| s.stream_view_type());
                    if let Some(problem) = stream_view_problem(view) {
                        report.probes.push(Probe::fail(
                            "stream_view_type",
                            start.elapsed(),
                            problem,
                        ));
                    } else if view.is_some() {
                        report
                            .probes
                            .push(Probe::pass("stream_view_type", start.elapsed()));
                    }
                }
                self.config
                    .stream_arn
                    .clone()
                    .or_else(|| desc.latest_stream_arn().map(str::to_string))
            }
        };
        if self.config.mode == ReadMode::Streams {
            let start = std::time::Instant::now();
            let probe = match stream_arn {
                None => Probe::fail(
                    "describe_stream",
                    start.elapsed(),
                    "table has no stream — enable DynamoDB Streams (NEW_AND_OLD_IMAGES)",
                ),
                Some(arn) => {
                    let sent = self
                        .calls
                        .get()
                        .with_timeout(ctx.timeout)
                        .call("describe_stream", || async {
                            Ok(self
                                .streams
                                .describe_stream()
                                .stream_arn(&arn)
                                .limit(1)
                                .send()
                                .await)
                        })
                        .await;
                    match sent {
                        Err(FaucetError::Timeout { .. }) => {
                            Probe::fail("describe_stream", start.elapsed(), "timed out")
                        }
                        Err(e) => Probe::fail("describe_stream", start.elapsed(), e.to_string()),
                        Ok(Ok(_)) => Probe::pass("describe_stream", start.elapsed()),
                        Ok(Err(e)) => {
                            Probe::fail("describe_stream", start.elapsed(), sdk_error_parts(&e).1)
                        }
                    }
                }
            };
            report.probes.push(probe);
        }
        Ok(report)
    }
}

/// Why a stream view type cannot feed a mirror: `KEYS_ONLY` and `OLD_IMAGE`
/// records carry no new image, so `cdc_unwrap` has no row to upsert.
fn stream_view_problem(view: Option<&aws_sdk_dynamodb::types::StreamViewType>) -> Option<String> {
    use aws_sdk_dynamodb::types::StreamViewType as V;
    match view {
        Some(V::NewImage | V::NewAndOldImages) | None => None,
        Some(other) => Some(format!(
            "stream view type {} carries no new image, so inserts and updates cannot be \
             mirrored — set the table's stream to NEW_IMAGE or NEW_AND_OLD_IMAGES",
            other.as_str()
        )),
    }
}

/// The table a DynamoDB Streams envelope belongs to. Scan / query items are
/// user data, so a `table` attribute there is never read as routing.
fn stream_record_table(mode: crate::config::ReadMode, record: &Value) -> Option<String> {
    if mode != crate::config::ReadMode::Streams {
        return None;
    }
    record.get("table")?.as_str().map(str::to_string)
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    /// The value-fidelity corpus (#885) through the attribute-value
    /// conversion this source reads items through. DynamoDB numbers have no negative zero.
    #[test]
    fn the_fidelity_corpus_decodes_unchanged() {
        use faucet_conformance::fidelity;
        let sent = fidelity::corpus();
        let landed: Vec<serde_json::Value> = sent
            .iter()
            .map(|r| {
                let item = faucet_common_dynamodb::json_to_item(r).unwrap();
                faucet_common_dynamodb::item_to_json(&item).unwrap()
            })
            .collect();
        fidelity::assert_round_trip(
            &sent,
            &landed,
            fidelity::Tolerance::exact().skipping("negative_zero"),
        );
    }

    #[test]
    fn routes_only_stream_envelopes() {
        use crate::config::ReadMode;
        let env = serde_json::json!({"op": "c", "table": "orders"});
        assert_eq!(
            stream_record_table(ReadMode::Streams, &env),
            Some("orders".into())
        );
        assert_eq!(stream_record_table(ReadMode::Scan, &env), None);
        assert_eq!(
            stream_record_table(ReadMode::Streams, &serde_json::json!({})),
            None
        );
    }

    #[test]
    fn only_views_with_a_new_image_can_feed_a_mirror() {
        use aws_sdk_dynamodb::types::StreamViewType as V;
        assert!(stream_view_problem(None).is_none());
        assert!(stream_view_problem(Some(&V::NewImage)).is_none());
        assert!(stream_view_problem(Some(&V::NewAndOldImages)).is_none());
        let keys = stream_view_problem(Some(&V::KeysOnly)).unwrap();
        assert!(keys.contains("KEYS_ONLY") && keys.contains("NEW_AND_OLD_IMAGES"));
        assert!(
            stream_view_problem(Some(&V::OldImage))
                .unwrap()
                .contains("OLD_IMAGE")
        );
    }
    use super::*;
    use faucet_core::Source as _;

    async fn offline(mut config: DynamoDbSourceConfig) -> DynamoDbSource {
        config.endpoint_url = Some("http://127.0.0.1:1".into());
        config.region = Some("us-east-1".into());
        config.credentials = faucet_common_dynamodb::DynamoDbCredentials::AccessKey {
            access_key_id: "test".into(),
            secret_access_key: "test".into(),
            session_token: None,
        };
        config.retry.max_retries = 0;
        DynamoDbSource::new(config).await.expect("source builds")
    }

    fn streams_config() -> DynamoDbSourceConfig {
        let mut c = DynamoDbSourceConfig::new("t");
        c.mode = ReadMode::Streams;
        c.max_messages = Some(1);
        c
    }

    #[test]
    fn segment_shards_plan_and_parse() {
        let shards = plan_segment_shards(3);
        assert_eq!(shards.len(), 3);
        assert_eq!(shards[2].id, "2");
        assert_eq!(parse_segment_shard(&shards[1]).unwrap(), (1, 3));
        for bad in [
            json!({"segment": 3, "total_segments": 3}),
            json!({"segment": 0, "total_segments": 0}),
            json!({"segment": 0}),
            json!(null),
        ] {
            assert!(parse_segment_shard(&ShardSpec::new("x", bad)).is_err());
        }
        assert_eq!(chunk_size(0), usize::MAX);
        assert_eq!(chunk_size(5), 5);
    }

    #[tokio::test]
    async fn new_validates() {
        assert!(
            DynamoDbSource::new(DynamoDbSourceConfig::new(""))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn identity_and_shard_hooks() {
        let mut cfg = DynamoDbSourceConfig::new("orders");
        cfg.segments = 4;
        let source = offline(cfg).await;
        assert_eq!(source.connector_name(), "dynamodb");
        assert_eq!(source.dataset_uri(), "dynamodb://us-east-1/orders");
        assert_eq!(source.state_key().as_deref(), Some("dynamodb:orders"));
        assert!(!source.supports_exactly_once());
        assert!(source.supports_discover());
        assert!(source.is_shardable());
        assert!(source.config_schema()["properties"]["table_name"].is_object());
        assert_eq!(source.scan_targets(), (vec![0, 1, 2, 3], 4));
        assert_eq!(source.enumerate_shards(16).await.unwrap().len(), 4);
        source.apply_shard(&ShardSpec::whole()).await.unwrap();
        assert_eq!(source.scan_targets().1, 4);
        source
            .apply_shard(&plan_segment_shards(4)[2])
            .await
            .unwrap();
        assert_eq!(source.scan_targets(), (vec![2], 4));
        assert!(source.capture_resume_position().await.unwrap().is_none());

        let single = offline(DynamoDbSourceConfig::new("orders")).await;
        assert_eq!(single.enumerate_shards(6).await.unwrap().len(), 6);
        assert_eq!(single.enumerate_shards(0).await.unwrap().len(), 1);

        let mut q = DynamoDbSourceConfig::new("orders");
        q.mode = ReadMode::Query;
        q.key_condition_expression = Some("pk = :p".into());
        let q = offline(q).await;
        assert_eq!(q.scan_targets(), (vec![0], 1));

        let s = offline(streams_config()).await;
        assert!(!s.is_shardable());
        assert_eq!(s.state_key().as_deref(), Some("dynamodb-streams:t"));
        assert!(s.enumerate_shards(4).await.unwrap()[0].is_whole());
        assert!(s.apply_shard(&plan_segment_shards(2)[0]).await.is_err());
    }

    #[tokio::test]
    async fn bookmark_is_held() {
        let source = offline(DynamoDbSourceConfig::new("t")).await;
        source.apply_start_bookmark(json!({"a": 1})).await.unwrap();
        assert_eq!(source.start_bookmark(), Some(json!({"a": 1})));
    }

    #[tokio::test]
    async fn offline_errors_are_typed() {
        use futures::StreamExt;
        let source = offline(DynamoDbSourceConfig::new("t")).await;
        let err = source.fetch_all().await.unwrap_err();
        assert!(err.to_string().contains("scan of 't'"), "{err}");
        assert!(
            source
                .discover()
                .await
                .unwrap_err()
                .to_string()
                .contains("ListTables")
        );
        let report = source
            .check(&faucet_core::CheckContext {
                timeout: Duration::from_secs(30),
            })
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 1);

        let s = offline(streams_config()).await;
        let ctx = HashMap::new();
        let first = s.stream_pages(&ctx, 10).next().await.unwrap();
        assert!(first.unwrap_err().to_string().contains("DescribeTable"));
        assert!(s.capture_resume_position().await.is_err());

        let mut with_arn = streams_config();
        with_arn.stream_arn = Some("arn:aws:dynamodb:us-east-1:0:table/t/stream/x".into());
        let s = offline(with_arn).await;
        let first = s.stream_pages(&ctx, 10).next().await.unwrap();
        assert!(first.unwrap_err().to_string().contains("DescribeStream"));
    }

    #[tokio::test]
    async fn check_times_out_cleanly() {
        let source = offline(streams_config()).await;
        let report = source
            .check(&faucet_core::CheckContext {
                timeout: Duration::from_millis(1),
            })
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 1);
    }

    use crate::test_support::{dynamo, err, ok, on, streams};
    use wiremock::MockServer;

    fn mock_source(uri: &str, config: DynamoDbSourceConfig) -> DynamoDbSource {
        DynamoDbSource {
            config,
            client: dynamo(uri),
            streams: streams(uri),
            start_bookmark: Mutex::new(None),
            shard: Mutex::new(None),
            lag: Mutex::new(LagTracker::default()),
            lag_warned: std::sync::atomic::AtomicBool::new(false),
            calls: CallSlot::default(),
            complete_read: faucet_core::ReadCompleteness::new(),
        }
    }

    #[tokio::test]
    async fn table_and_stream_resolution_errors() {
        let server = MockServer::start().await;
        on(&server, "DynamoDB_20120810.DescribeTable", ok(json!({})), 1).await;
        on(
            &server,
            "DynamoDB_20120810.DescribeTable",
            ok(json!({"Table": {"TableName": "t"}})),
            1,
        )
        .await;
        let source = mock_source(&server.uri(), streams_config());
        let e = source
            .capture_resume_position()
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("returned no table"), "{e}");
        let e = source
            .capture_resume_position()
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("has no stream"), "{e}");

        on(
            &server,
            "DynamoDB_20120810.ListTables",
            ok(json!({"TableNames": ["t"]})),
            1,
        )
        .await;
        on(
            &server,
            "DynamoDB_20120810.DescribeTable",
            err(400, "ResourceNotFoundException"),
            1,
        )
        .await;
        let e = source.discover().await.unwrap_err().to_string();
        assert!(e.contains("DescribeTable 't' failed"), "{e}");
    }

    #[tokio::test]
    async fn trimmed_bookmark_is_a_gap() {
        let server = MockServer::start().await;
        on(
            &server,
            "DynamoDBStreams_20120810.DescribeStream",
            ok(json!({"StreamDescription": {"Shards": [{"ShardId": "s1"}]}})),
            1,
        )
        .await;
        on(
            &server,
            "DynamoDBStreams_20120810.GetShardIterator",
            err(400, "TrimmedDataAccessException"),
            1,
        )
        .await;
        let mut cfg = streams_config();
        cfg.stream_arn = Some("arn".into());
        let source = mock_source(&server.uri(), cfg);
        source
            .apply_start_bookmark(json!({"stream_arn": "arn", "shards": {"s1": "5"}}))
            .await
            .unwrap();
        let e = source.fetch_all().await.unwrap_err().to_string();
        assert!(e.contains("trimmed past sequence 5"), "{e}");
    }

    #[tokio::test]
    async fn an_empty_shard_unverified_past_retention_is_a_gap() {
        let server = MockServer::start().await;
        on(
            &server,
            "DynamoDBStreams_20120810.DescribeStream",
            ok(json!({"StreamDescription": {"Shards": [{"ShardId": "s1"}]}})),
            1,
        )
        .await;
        let mut cfg = streams_config();
        cfg.stream_arn = Some("arn".into());
        let source = mock_source(&server.uri(), cfg);
        source
            .apply_start_bookmark(
                json!({"stream_arn": "arn", "shards": {"s1": ""}, "verified_at": {"s1": 0}}),
            )
            .await
            .unwrap();
        let e = source.fetch_all().await.unwrap_err().to_string();
        assert!(e.contains("shard s1 was last read"), "{e}");
    }

    #[tokio::test]
    async fn sink_time_between_pages_is_not_idleness() {
        let server = MockServer::start().await;
        mock_stream(&server, json!([{"ShardId": "a"}])).await;
        mock_shard(&server, "a", true).await;
        let mut cfg = one_worker();
        cfg.max_messages = Some(4);
        cfg.batch_size = 1;
        cfg.idle_termination_secs = Some(1);
        let source = mock_source(&server.uri(), cfg);
        let ctx = std::collections::HashMap::new();
        let mut pages = faucet_core::Source::stream_pages(&source, &ctx, 1);
        let mut records = 0;
        while let Some(page) = futures::StreamExt::next(&mut pages).await {
            let page = page.unwrap();
            records += page.records.len();
            tokio::time::sleep(Duration::from_millis(1300)).await;
        }
        assert_eq!(records, 4);
    }

    async fn mock_shard(server: &MockServer, id: &str, open: bool) {
        use wiremock::matchers::{body_partial_json, header, method};
        use wiremock::{Mock, ResponseTemplate};
        let respond = |body: Value| {
            ResponseTemplate::new(200)
                .insert_header("content-type", "application/x-amz-json-1.0")
                .set_body_string(body.to_string())
        };
        Mock::given(method("POST"))
            .and(header(
                "x-amz-target",
                "DynamoDBStreams_20120810.GetShardIterator",
            ))
            .and(body_partial_json(json!({"ShardId": id})))
            .respond_with(respond(json!({"ShardIterator": format!("it-{id}")})))
            .mount(server)
            .await;
        let mut page = json!({"Records": [{"eventID": id, "eventName": "INSERT", "dynamodb": {
            "Keys": {"pk": {"S": id}}, "NewImage": {"pk": {"S": id}}, "SequenceNumber": "1",
            "ApproximateCreationDateTime": 1_000_000_000}}]});
        if open {
            page["NextShardIterator"] = json!(format!("it-{id}"));
        }
        Mock::given(method("POST"))
            .and(header(
                "x-amz-target",
                "DynamoDBStreams_20120810.GetRecords",
            ))
            .and(body_partial_json(
                json!({"ShardIterator": format!("it-{id}")}),
            ))
            .respond_with(respond(page))
            .mount(server)
            .await;
    }

    async fn mock_stream(server: &MockServer, shards: Value) {
        on(
            server,
            "DynamoDBStreams_20120810.DescribeStream",
            ok(json!({"StreamDescription": {"Shards": shards}})),
            100,
        )
        .await;
    }

    fn one_worker() -> DynamoDbSourceConfig {
        let mut cfg = streams_config();
        cfg.stream_arn = Some("arn".into());
        cfg.shard_concurrency = 1;
        cfg.max_messages = Some(60);
        cfg.batch_size = 0;
        cfg
    }

    #[tokio::test]
    async fn one_worker_rotates_over_every_busy_shard() {
        let server = MockServer::start().await;
        mock_stream(
            &server,
            json!([{"ShardId": "a"}, {"ShardId": "b"}, {"ShardId": "c"}]),
        )
        .await;
        for id in ["a", "b", "c"] {
            mock_shard(&server, id, true).await;
        }
        let source = mock_source(&server.uri(), one_worker());
        let records = source.fetch_all().await.unwrap();
        assert_eq!(records.len(), 60);
        for id in ["a", "b", "c"] {
            let n = records.iter().filter(|r| r["shard_id"] == id).count();
            assert!(n >= 8, "shard {id} starved: {n} records");
        }
        let lag = source.lag().await.unwrap().expect("busy shards report lag");
        assert!(lag.seconds.unwrap() > 1.0e8, "{lag:?}");
    }

    #[tokio::test]
    async fn one_worker_reads_children_after_parents_drain() {
        let server = MockServer::start().await;
        mock_stream(
            &server,
            json!([{"ShardId": "p"}, {"ShardId": "child", "ParentShardId": "p"}, {"ShardId": "other"}]),
        )
        .await;
        mock_shard(&server, "p", false).await;
        mock_shard(&server, "child", true).await;
        mock_shard(&server, "other", true).await;
        let source = mock_source(&server.uri(), one_worker());
        let records = source.fetch_all().await.unwrap();
        let first = |id: &str| records.iter().position(|r| r["shard_id"] == id);
        assert_eq!(records.iter().filter(|r| r["shard_id"] == "p").count(), 1);
        assert!(first("child").unwrap() > first("p").unwrap());
        assert!(first("other").is_some());
    }

    #[tokio::test]
    async fn idle_streams_terminate_and_empty_streams_end() {
        let server = MockServer::start().await;
        mock_stream(&server, json!([{"ShardId": "q"}])).await;
        on(
            &server,
            "DynamoDBStreams_20120810.GetShardIterator",
            ok(json!({"ShardIterator": "it"})),
            2,
        )
        .await;
        on(
            &server,
            "DynamoDBStreams_20120810.GetRecords",
            ok(json!({"Records": [], "NextShardIterator": "it"})),
            100,
        )
        .await;
        let mut cfg = one_worker();
        cfg.max_messages = None;
        cfg.idle_termination_secs = Some(1);
        let source = mock_source(&server.uri(), cfg.clone());
        assert_eq!(
            source.lag().await.unwrap(),
            Some(faucet_core::SourceLag::seconds(0.0)),
            "an empty shard probes as caught up"
        );
        assert!(source.fetch_all().await.unwrap().is_empty());
        assert_eq!(
            source.lag().await.unwrap(),
            Some(faucet_core::SourceLag::seconds(0.0))
        );

        let server = MockServer::start().await;
        mock_stream(&server, json!([])).await;
        let source = mock_source(&server.uri(), cfg);
        assert!(source.fetch_all().await.unwrap().is_empty());
        assert_eq!(source.lag().await.unwrap(), None);
    }

    #[tokio::test]
    async fn lag_probes_from_the_bookmark_before_reading() {
        let server = MockServer::start().await;
        mock_stream(&server, json!([{"ShardId": "a"}, {"ShardId": "b"}])).await;
        mock_shard(&server, "a", true).await;
        mock_shard(&server, "b", false).await;
        let source = mock_source(&server.uri(), one_worker());
        source
            .apply_start_bookmark(
                json!({"stream_arn": "arn", "shards": {"a": "0"}, "finished": []}),
            )
            .await
            .unwrap();
        let lag = source.lag().await.unwrap().expect("probe lag");
        assert!(lag.seconds.unwrap() > 1.0e8, "{lag:?}");

        let failing = mock_source("http://127.0.0.1:1", one_worker());
        assert_eq!(failing.lag().await.unwrap(), None);
        assert_eq!(failing.lag().await.unwrap(), None);
    }

    #[tokio::test]
    async fn scan_mode_reports_no_lag() {
        let source = offline(DynamoDbSourceConfig::new("t")).await;
        assert_eq!(source.lag().await.unwrap(), None);
    }

    /// R84: a pool of `max_concurrency` workers reads every one of many
    /// segments exactly once.
    #[tokio::test]
    async fn many_segments_are_each_read_once_by_a_small_worker_pool() {
        use futures::StreamExt as _;
        use wiremock::matchers::{header, method};
        use wiremock::{Mock, Request, Respond, ResponseTemplate};

        struct Counting {
            seen: Arc<Mutex<Vec<u64>>>,
        }
        impl Respond for Counting {
            fn respond(&self, req: &Request) -> ResponseTemplate {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                self.seen
                    .lock()
                    .unwrap()
                    .push(body["Segment"].as_u64().unwrap());
                ok(json!({"Items": [{"pk": {"S": "x"}}], "Count": 1}))
                    .set_delay(std::time::Duration::from_millis(5))
            }
        }
        let server = MockServer::start().await;
        let seen = Arc::new(Mutex::new(Vec::new()));
        Mock::given(method("POST"))
            .and(header("x-amz-target", "DynamoDB_20120810.Scan"))
            .respond_with(Counting { seen: seen.clone() })
            .mount(&server)
            .await;
        let mut config = DynamoDbSourceConfig::new("t");
        config.mode = ReadMode::Scan;
        config.segments = 40;
        config.max_concurrency = 3;
        let source = mock_source(&server.uri(), config);
        let ctx = HashMap::new();
        let mut pages = source.stream_pages(&ctx, 1000);
        let mut records = 0;
        let mut last = None;
        while let Some(p) = pages.next().await {
            let p = p.unwrap();
            records += p.records.len();
            last = p.bookmark.or(last);
        }
        assert_eq!(records, 40);
        let mut segs = seen.lock().unwrap().clone();
        segs.sort_unstable();
        assert_eq!(segs, (0..40).collect::<Vec<u64>>(), "each segment once");
        assert!(last.is_some());
    }

    /// R334: the cap is deferred until each shard read past the recovery tip
    /// or settled; with no recovery it always applies.
    #[test]
    fn the_recovery_defers_the_cap_until_every_shard_passed_the_tip() {
        assert!(Recovery::default().cap_allowed());
        let mut r = Recovery::begin(1_000, ["s1".to_string(), "s2".to_string()]);
        assert!(!r.cap_allowed());
        r.read_to("s1", 900); // an old record: still replaying
        assert!(!r.cap_allowed());
        r.read_to("s1", 1_001); // past the tip
        assert!(!r.cap_allowed(), "s2 is still replaying");
        r.settled("s2"); // caught up (or finished)
        assert!(r.cap_allowed());
    }
}
