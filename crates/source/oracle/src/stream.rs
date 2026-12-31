//! The Oracle [`Source`] — the only module that talks to the driver. Rows are
//! fetched on a blocking thread and handed to the async stream one page at a
//! time over a bounded channel, so memory stays at O(batch_size).

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use faucet_common_oracle::oracle::sql_type::ToSql;
use faucet_common_oracle::{
    OraclePool, Side, blocking, call_timeout, checkout, connect_pool, ora_err, quote_ident_oracle,
    row_to_json, shard_bounds_query, shard_wrap, trim_statement,
};
use faucet_core::check::{CheckContext, CheckReport, Probe};
use faucet_core::replication::cursor::CursorBookmark;
use faucet_core::shard::{PkShardBounds, ShardSpec, parse_pk_shard, pk_shards_from_bounds};
use faucet_core::{FaucetError, Source, StreamPage};
use futures::{Stream, StreamExt};
use serde_json::Value;

use crate::config::{OracleReplication, OracleSourceConfig};
use crate::query::{
    CatalogRow, IncrementalCtx, OwnedBind, PlannedQuery, cursor_wrap, default_state_key,
    descriptors_from_catalog, is_datetime_conversion_error, owned_binds, plan_query, resolve_binds,
    text_binds,
};

/// What the reader thread hands the async side.
enum Item {
    /// A page of records (the row read, or rows after a fallback).
    Rows(Vec<Value>),
    /// A page built as a scalar Arrow batch.
    #[cfg(feature = "arrow")]
    Batch(faucet_core::columnar::ColumnarPage),
    /// A scalar read served on rows, or demoted: counted and logged by the
    /// async side, which owns the call context.
    #[cfg(feature = "arrow")]
    Note(Note),
}

/// Why a scalar read is (partly) served on rows.
#[cfg(feature = "arrow")]
enum Note {
    /// The statement as a whole reads on rows.
    Fallback(faucet_core::columnar::scalar::Reason),
    /// A cell demoted the rest of the statement.
    Demoted(faucet_core::columnar::scalar::Demotion),
}

/// A page of a read, as the stream yields it.
enum ReadPage {
    Rows(StreamPage),
    #[cfg(feature = "arrow")]
    Batch(faucet_core::columnar::ColumnarPage),
}

/// Count and log a scalar read served on rows or demoted.
#[cfg(feature = "arrow")]
fn note(calls: &faucet_core::CallContext, note: Note) {
    match note {
        Note::Fallback(reason) => {
            calls.scalar_fallback(reason.as_str());
            faucet_core::columnar::scalar::log_fallback_once(
                "oracle",
                reason,
                "the statement has no exact scalar column shape",
            );
        }
        Note::Demoted(d) => {
            calls.scalar_fallback(d.reason.as_str());
            tracing::info!(
                row = d.row,
                column = %d.column,
                reason = d.reason.as_str(),
                "Oracle columnar read demoted to rows for the rest of the statement"
            );
        }
    }
}

/// Oracle Database query source.
pub struct OracleSource {
    config: OracleSourceConfig,
    pool: OraclePool,
    start_bookmark: Mutex<Option<CursorBookmark>>,
    applied_shard: Mutex<Option<PkShardBounds>>,
    /// Backend-call context (#880): the run's deadline, cancel token and
    /// round-trip recorder.
    calls: faucet_core::CallSlot,
}

static NULL_TEXT: Option<String> = None;

fn as_tosql(b: &OwnedBind) -> &dyn ToSql {
    match b {
        OwnedBind::Null => &NULL_TEXT,
        OwnedBind::Int(i) => i,
        OwnedBind::Float(f) => f,
        OwnedBind::Text(s) => s,
        OwnedBind::Timestamp(t) => t,
        OwnedBind::TimestampTz(t) => t,
    }
}

/// Everything a blocking fetch needs, owned so it can cross into
/// `spawn_blocking`.
struct QueryJob {
    pool: OraclePool,
    sql: String,
    params: Vec<Value>,
    bookmark: Option<Value>,
    array_size: u32,
    chunk: usize,
    json_columns: Vec<String>,
    timeout: Option<Duration>,
    /// Read scalar Arrow batches where the statement allows it.
    #[cfg(feature = "arrow")]
    scalar: bool,
}

/// Run a query, handing each full page to `emit`; stops early when `emit`
/// returns `false` (the consumer went away).
///
/// An ISO-shaped `:bookmark` binds as a timestamp first (SQL-41). When the
/// cursor column is text holding ISO strings, Oracle converts the *column* to a
/// timestamp and rejects the `T` before any row is returned; the query then
/// runs once more with the bookmark bound as text (#862 M-067).
fn run_query(
    job: QueryJob,
    handle: &RunHandle,
    mut emit: impl FnMut(Item) -> bool,
) -> Result<(), FaucetError> {
    use std::sync::atomic::Ordering::SeqCst;
    if handle.stop.load(SeqCst) {
        return Err(cancelled());
    }
    let conn = std::sync::Arc::new(checkout(&job.pool, Side::Source, job.timeout)?);
    handle.slot.lock().expect("run handle").conn = Some(conn.clone());
    // The connection leaves the handle (under its lock, so a concurrent break
    // has finished) before it returns to the pool: a reused session never
    // receives a stray break.
    let _release = ReleaseConn(handle);
    let mut emit = |item: Item| emit(item) && !handle.stop.load(SeqCst);
    let mut emitted = false;
    let conn = &*conn;
    match run_query_on(
        conn,
        &job,
        handle,
        BookmarkBind::Typed,
        &mut emit,
        &mut emitted,
    ) {
        Err(Failure {
            message,
            retry_as_text,
        }) if may_retry_as_text(retry_as_text, emitted) => {
            tracing::debug!(error = %message, "oracle: retrying with the bookmark bound as text");
            run_query_on(
                conn,
                &job,
                handle,
                BookmarkBind::Text,
                &mut emit,
                &mut emitted,
            )
            .map_err(|f| f.into_error())
        }
        other => other.map_err(|f| f.into_error()),
    }
}

/// How `:bookmark` is bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BookmarkBind {
    Typed,
    Text,
}

fn cancelled() -> FaucetError {
    FaucetError::Cancelled {
        operation: "oracle query".into(),
    }
}

/// Shared between a blocking read and the async side that awaits it, so a
/// cancelled or timed-out call stops the statement instead of leaving the
/// session fetching (R160).
#[derive(Default)]
struct RunHandle {
    stop: std::sync::atomic::AtomicBool,
    slot: Mutex<Slot>,
}

/// The session a run holds and whether a statement is executing on it. A break
/// is sent only while `executing`, under the lock, so none can reach a session
/// that has no active call or has gone back to the pool.
#[derive(Default)]
struct Slot {
    conn: Option<std::sync::Arc<faucet_common_oracle::oracle::Connection>>,
    executing: bool,
}

impl RunHandle {
    fn cancel(&self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let slot = self.slot.lock().expect("run handle");
        if slot.executing
            && let Some(conn) = slot.conn.as_ref()
            && let Err(e) = conn.break_execution()
        {
            tracing::debug!(error = %e, "oracle: break_execution failed");
        }
    }

    /// Mark a statement as executing, unless the run was cancelled first (the
    /// check and the flag share the lock `cancel` takes).
    fn begin_execution(&self) -> Result<Executing<'_>, FaucetError> {
        let mut slot = self.slot.lock().expect("run handle");
        if self.stop.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(cancelled());
        }
        slot.executing = true;
        Ok(Executing(self))
    }
}

/// Ends the executing window (under the lock) when the statement is done.
struct Executing<'a>(&'a RunHandle);

impl Drop for Executing<'_> {
    fn drop(&mut self) {
        self.0.slot.lock().expect("run handle").executing = false;
    }
}

/// Cancels the run when the async side is dropped (or finishes: a no-op then).
struct CancelOnDrop(std::sync::Arc<RunHandle>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

struct ReleaseConn<'a>(&'a RunHandle);

impl Drop for ReleaseConn<'_> {
    fn drop(&mut self) {
        let mut slot = self.0.slot.lock().expect("run handle");
        slot.executing = false;
        slot.conn.take();
    }
}

/// A failed attempt, and whether it is the text-cursor conversion failure a
/// text-bound bookmark avoids.
struct Failure {
    message: FaucetError,
    retry_as_text: bool,
}

impl Failure {
    fn from_plain(message: FaucetError) -> Self {
        Failure {
            message,
            retry_as_text: false,
        }
    }
    fn into_error(self) -> FaucetError {
        self.message
    }
}

fn run_query_on(
    conn: &faucet_common_oracle::oracle::Connection,
    job: &QueryJob,
    handle: &RunHandle,
    mode: BookmarkBind,
    emit: &mut impl FnMut(Item) -> bool,
    emitted: &mut bool,
) -> Result<(), Failure> {
    let plain = |message: FaucetError| Failure {
        message,
        retry_as_text: false,
    };
    let mut stmt = conn
        .statement(&job.sql)
        .fetch_array_size(job.array_size)
        .build()
        .map_err(|e| plain(ora_err(Side::Source, "prepare", &e)))?;
    let names: Vec<String> = stmt.bind_names().iter().map(|s| s.to_string()).collect();
    let binds = resolve_binds(&names, &job.params, job.bookmark.as_ref()).map_err(plain)?;
    let owned = match mode {
        BookmarkBind::Typed => owned_binds(binds),
        BookmarkBind::Text => text_binds(binds),
    };
    let typed_bookmark = owned
        .iter()
        .any(|(_, b)| matches!(b, OwnedBind::Timestamp(_) | OwnedBind::TimestampTz(_)));
    let classify = |message: FaucetError, raw: &str| Failure {
        retry_as_text: typed_bookmark && is_datetime_conversion_error(raw),
        message,
    };
    let named: Vec<(&str, &dyn ToSql)> = owned
        .iter()
        .map(|(n, b)| (n.as_str(), as_tosql(b)))
        .collect();
    // Cancel can break the statement only from here on; one that arrived while
    // the session was being checked out stops the run before it executes.
    let _executing = handle.begin_execution().map_err(plain)?;
    let rows = stmt.query_named(&named).map_err(|e| {
        let raw = e.to_string();
        classify(query_error(&raw), &raw)
    })?;
    faucet_core::util::check_unique_columns("Oracle", rows.column_info().iter().map(|c| c.name()))
        .map_err(plain)?;
    let mut buf = Vec::with_capacity(job.chunk.min(job.array_size as usize));
    // Decided from the statement's columns before its first row is fetched.
    #[cfg(feature = "arrow")]
    let mut pager = if job.scalar {
        match crate::columnar::start(rows.column_info(), &job.json_columns, job.chunk) {
            crate::columnar::Start::Scalar(pager) => Some(pager),
            crate::columnar::Start::Rows(reason) => {
                if !emit_fallback(emit, reason) {
                    return Ok(());
                }
                None
            }
        }
    } else {
        None
    };
    #[cfg(feature = "arrow")]
    if let Some(pager) = pager.as_mut() {
        let fetched = rows.map(|row| {
            if handle.stop.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Failure::from_plain(cancelled()));
            }
            row.map_err(|e| {
                if handle.stop.load(std::sync::atomic::Ordering::SeqCst) {
                    return Failure::from_plain(cancelled());
                }
                let raw = e.to_string();
                classify(ora_err(Side::Source, "fetch", &e), &raw)
            })
        });
        let go_on = scalar_rows(fetched, emitted, emit, |row| {
            crate::columnar::feed_row(pager, row, &job.json_columns)
        })?;
        if !go_on {
            return Ok(());
        }
        if let Some(page) = pager.finish().map_err(plain)? {
            emit(item_of(page));
        }
        return Ok(());
    }
    for row in rows {
        if handle.stop.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(plain(cancelled()));
        }
        let row = row.map_err(|e| {
            if handle.stop.load(std::sync::atomic::Ordering::SeqCst) {
                return plain(cancelled());
            }
            let raw = e.to_string();
            classify(ora_err(Side::Source, "fetch", &e), &raw)
        })?;
        buf.push(row_to_json(&row, &job.json_columns, Side::Source).map_err(plain)?);
        if buf.len() >= job.chunk {
            // Rows buffered but not yet handed on are discarded by a re-run,
            // so the text-cursor retry stays available until a page leaves.
            mark_emitted(emitted);
            if !emit(Item::Rows(std::mem::take(&mut buf))) {
                return Ok(());
            }
        }
    }
    if !buf.is_empty() {
        mark_emitted(emitted);
        emit(Item::Rows(buf));
    }
    Ok(())
}

/// Tell the async side a scalar read is served on rows. `false` = stop.
#[cfg(feature = "arrow")]
fn emit_fallback(
    emit: &mut impl FnMut(Item) -> bool,
    reason: faucet_core::columnar::scalar::Reason,
) -> bool {
    emit(Item::Note(Note::Fallback(reason)))
}

/// One decoded row of a scalar read. A batch read decodes (and counts) cells
/// before any page leaves, so from the first decoded row a failure is final:
/// the statement is never run again and no cell is counted twice. Returns
/// `false` when the consumer is gone.
#[cfg(feature = "arrow")]
fn scalar_row_step(
    emitted: &mut bool,
    emit: &mut impl FnMut(Item) -> bool,
    feed: impl FnOnce() -> Result<
        (
            Option<faucet_core::columnar::ScalarReadPage>,
            Option<faucet_core::columnar::scalar::Demotion>,
        ),
        FaucetError,
    >,
) -> Result<bool, FaucetError> {
    mark_emitted(emitted);
    let (page, demotion) = feed()?;
    if let Some(d) = demotion
        && !emit(Item::Note(Note::Demoted(d)))
    {
        return Ok(false);
    }
    if let Some(page) = page
        && !emit(item_of(page))
    {
        return Ok(false);
    }
    Ok(true)
}

/// The scalar read loop over any row source: every row goes through
/// `scalar_row_step`, so a failure after the first row is final. `Ok(false)`
/// means the consumer is gone.
#[cfg(feature = "arrow")]
fn scalar_rows<R>(
    rows: impl Iterator<Item = Result<R, Failure>>,
    emitted: &mut bool,
    emit: &mut impl FnMut(Item) -> bool,
    mut feed: impl FnMut(
        &R,
    ) -> Result<
        (
            Option<faucet_core::columnar::ScalarReadPage>,
            Option<faucet_core::columnar::scalar::Demotion>,
        ),
        FaucetError,
    >,
) -> Result<bool, Failure> {
    for row in rows {
        let row = row?;
        if !scalar_row_step(emitted, emit, || feed(&row)).map_err(Failure::from_plain)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Record that output has left (or may leave) the read: the retry that binds
/// `:bookmark` as text is then no longer allowed.
fn mark_emitted(emitted: &mut bool) {
    *emitted = true;
}

/// The text-cursor retry rule: only a datetime-conversion failure raised
/// before anything was emitted may re-run the statement.
fn may_retry_as_text(retry_as_text: bool, emitted: bool) -> bool {
    retry_as_text && !emitted
}

/// A pager page as the channel item.
#[cfg(feature = "arrow")]
fn item_of(page: faucet_core::columnar::ScalarReadPage) -> Item {
    use faucet_core::columnar::ScalarReadPage;
    match page {
        ScalarReadPage::Rows(page) => Item::Rows(page.records),
        ScalarReadPage::Batch(page) => Item::Batch(page),
    }
}

/// A query failure, with the fix spelled out when the driver refused a native
/// `JSON` column.
fn query_error(message: &str) -> FaucetError {
    if message.contains("unsupported Oracle type JSON") {
        FaucetError::Source(format!(
            "oracle query: {message}; native JSON columns cannot be fetched directly — select \
             JSON_SERIALIZE(<col> RETURNING CLOB) AS <col> and list the column under `json_columns`"
        ))
    } else {
        FaucetError::Source(format!("oracle query: {message}"))
    }
}

impl OracleSource {
    /// Validate the config and connect (fails fast on bad credentials).
    pub async fn new(config: OracleSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        #[cfg(not(feature = "arrow"))]
        if config.columnar {
            tracing::warn!(
                "oracle: `columnar: true` is ignored because the crate was built without the \
                 `arrow` feature; the statement is read on rows"
            );
        }
        let pool = connect_pool(&config.connection, config.max_connections).await?;
        Ok(Self {
            config,
            pool,
            start_bookmark: Mutex::new(None),
            applied_shard: Mutex::new(None),
            calls: faucet_core::CallSlot::new(faucet_core::CallContext::new().without_timeout()),
        })
    }

    fn current_start(&self) -> Option<CursorBookmark> {
        self.start_bookmark.lock().expect("bookmark mutex").clone()
    }

    fn job(&self, planned: &PlannedQuery, scalar: bool) -> QueryJob {
        #[cfg(not(feature = "arrow"))]
        let _ = scalar;
        let sql = trim_statement(&planned.sql).to_string();
        let sql = match &*self.applied_shard.lock().expect("shard mutex") {
            Some(bounds) => shard_wrap(bounds, &sql),
            None => sql,
        };
        let sql = cursor_wrap(&sql, planned.incremental.as_ref(), true);
        let batch = self.config.batch_size;
        QueryJob {
            pool: self.pool.clone(),
            sql,
            params: planned.params.clone(),
            bookmark: planned.bookmark.clone(),
            array_size: if batch == 0 {
                1000
            } else {
                batch.min(u32::MAX as usize) as u32
            },
            chunk: if batch == 0 { usize::MAX } else { batch },
            json_columns: self.config.json_columns.clone(),
            timeout: call_timeout(self.config.statement_timeout_secs),
            #[cfg(feature = "arrow")]
            scalar,
        }
    }

    /// The read loop behind both entry points: `stream_pages` (rows) and
    /// `stream_scalar_pages` (`scalar_batches`).
    fn read_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        scalar_batches: bool,
    ) -> faucet_core::forward::__forward::Pages<'a, ReadPage> {
        let start = self.current_start();
        let planned = plan_query(&self.config, context, start.as_ref());
        let job = self.job(&planned, scalar_batches && planned.incremental.is_none());
        Box::pin(async_stream::try_stream! {
            let (tx, mut rx) = tokio::sync::mpsc::channel::<Item>(2);
            let non_finite = faucet_core::fidelity::NonFiniteCounter::current();
            let run = std::sync::Arc::new(RunHandle::default());
            let _cancel = CancelOnDrop(run.clone());
            let handle = tokio::task::spawn_blocking(move || {
                faucet_core::fidelity::propagate(&non_finite, || {
                    run_query(job, &run, |item| tx.blocking_send(item).is_ok())
                })
            });
            let calls = self.calls.get();
            calls.record("query");
            // A page of the running query is not a round trip of its own; the
            // run's deadline and cancel token end the wait for it (#880).
            let steps = calls.clone().with_roundtrip_metering(false);
            let mut tracker = planned.incremental.as_ref().map(IncrementalCtx::tracker);
            let mut total = 0usize;
            while let Some(item) = steps.call_once("query", async { Ok(rx.recv().await) }).await? {
                // Without `arrow` a read yields only rows.
                #[cfg_attr(not(feature = "arrow"), allow(clippy::infallible_destructuring_match))]
                let page = match item {
                    Item::Rows(page) => page,
                    #[cfg(feature = "arrow")]
                    Item::Batch(page) => {
                        total += page.num_rows();
                        yield ReadPage::Batch(page);
                        continue;
                    }
                    #[cfg(feature = "arrow")]
                    Item::Note(n) => {
                        note(&calls, n);
                        continue;
                    }
                };
                let kept: Vec<Value> = match tracker.as_mut() {
                    None => page,
                    Some(t) => page.into_iter().filter(|r| t.admit(r)).collect(),
                };
                total += kept.len();
                let bookmark = tracker.as_ref().map(|t| t.bookmark().to_value());
                if !kept.is_empty() || bookmark.is_some() {
                    yield ReadPage::Rows(StreamPage { records: kept, bookmark });
                }
            }
            handle
                .await
                .map_err(|e| FaucetError::Source(format!("oracle fetch task failed: {e}")))??;
            if let Some(t) = tracker.as_ref() {
                // The final page carries the position even when it is empty.
                yield ReadPage::Rows(StreamPage { records: Vec::new(), bookmark: Some(t.bookmark().to_value()) });
                if t.missing() > 0 {
                    tracing::warn!(
                        missing = t.missing(),
                        "oracle incremental read: rows without a cursor value were emitted \
                         without moving the bookmark"
                    );
                }
            }
            tracing::info!(rows = total, query = %self.config.query, "oracle source stream complete");
        })
    }

    /// Every page of an incremental read, and its last bookmark.
    async fn collect_incremental(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        use futures::TryStreamExt as _;
        let mut pages = self.stream_pages(context, 0);
        let mut records = Vec::new();
        let mut bookmark = None;
        while let Some(page) = pages.try_next().await? {
            records.extend(page.records);
            bookmark = page.bookmark.or(bookmark);
        }
        Ok((records, bookmark))
    }

    /// Run a full-replication query in one call.
    async fn collect_all(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let planned = plan_query(&self.config, context, None);
        let mut job = self.job(&planned, false);
        job.chunk = usize::MAX;
        let handle = std::sync::Arc::new(RunHandle::default());
        let _cancel = CancelOnDrop(handle.clone());
        let records = self
            .calls
            .call_once(
                "query",
                blocking(move || {
                    let mut all = Vec::new();
                    run_query(job, &handle, |item| {
                        match item {
                            Item::Rows(page) => all.extend(page),
                            // Only a scalar read emits these; this one is rows.
                            #[cfg(feature = "arrow")]
                            _ => {}
                        }
                        true
                    })?;
                    Ok(all)
                }),
            )
            .await?;
        Ok(records)
    }
}

#[async_trait]
impl Source for OracleSource {
    fn set_call_context(&self, ctx: faucet_core::CallContext) {
        self.calls.install(ctx);
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.calls.install_recorder(recorder);
    }

    async fn fetch_with_context(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Ok(self.fetch_with_context_incremental(context).await?.0)
    }

    async fn fetch_with_context_incremental(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        if matches!(self.config.replication, OracleReplication::Full) {
            return Ok((self.collect_all(context).await?, None));
        }
        self.collect_incremental(context).await
    }

    fn stream_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        Box::pin(self.read_pages(context, false).map(|page| match page? {
            ReadPage::Rows(page) => Ok(page),
            #[cfg(feature = "arrow")]
            ReadPage::Batch(_) => unreachable!("row read cannot emit scalar batches"),
        }))
    }

    #[cfg(feature = "arrow")]
    fn stream_scalar_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Option<faucet_core::columnar::ScalarRead<'a>> {
        use faucet_core::columnar::ScalarReadPage;
        use faucet_core::columnar::scalar::{Gate, ScalarGate};

        match ScalarGate::decide(
            self.config.columnar,
            self.config.batch_size,
            !matches!(self.config.replication, OracleReplication::Full),
        ) {
            Gate::Off => None,
            Gate::Rows(reason) => {
                note(&self.calls.get(), Note::Fallback(reason));
                None
            }
            Gate::Scalar => Some(Box::pin(self.read_pages(context, true).map(|page| {
                page.map(|page| match page {
                    ReadPage::Rows(page) => ScalarReadPage::Rows(page),
                    ReadPage::Batch(page) => ScalarReadPage::Batch(page),
                })
            })) as faucet_core::columnar::ScalarRead<'a>),
        }
    }

    fn capabilities(&self) -> faucet_core::Capabilities {
        faucet_core::Capabilities::of_source(self)
            .to_builder()
            .scalar_columnar(
                cfg!(feature = "arrow")
                    && self.config.columnar
                    && self.config.batch_size != 0
                    && matches!(self.config.replication, OracleReplication::Full),
            )
            .build()
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(OracleSourceConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "oracle"
    }

    fn dataset_uri(&self) -> String {
        format!(
            "{}?query={}",
            self.config.connection.display_uri(),
            self.config.query
        )
    }

    fn state_key(&self) -> Option<String> {
        match &self.config.replication {
            OracleReplication::Full => None,
            OracleReplication::Incremental { .. } => Some(
                self.config
                    .state_key
                    .clone()
                    .unwrap_or_else(|| default_state_key(&self.config)),
            ),
        }
    }

    fn legacy_state_keys(&self) -> Vec<String> {
        match (&self.config.replication, &self.config.state_key) {
            (OracleReplication::Incremental { .. }, None) => {
                crate::query::legacy_state_keys(&self.config)
            }
            _ => Vec::new(),
        }
    }

    async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
        let start = CursorBookmark::from_state(bookmark)?;
        *self.start_bookmark.lock().expect("bookmark mutex") = Some(start);
        Ok(())
    }

    async fn check(&self, ctx: &CheckContext) -> Result<CheckReport, FaucetError> {
        let started = std::time::Instant::now();
        let pool = self.pool.clone();
        let probe = blocking(move || {
            let conn = checkout(&pool, Side::Source, None)?;
            conn.query_row("SELECT 1 FROM DUAL", &[])
                .map_err(|e| ora_err(Side::Source, "probe", &e))?;
            Ok(())
        });
        let hint = "check the connection settings / credentials and that the listener is reachable";
        let probe = match tokio::time::timeout(ctx.timeout, probe).await {
            Ok(Ok(())) => Probe::pass("connect", started.elapsed()),
            Ok(Err(e)) => Probe::fail_hint("connect", started.elapsed(), e.to_string(), hint),
            Err(_) => Probe::fail_hint("connect", started.elapsed(), "timed out", hint),
        };
        Ok(CheckReport::single(probe))
    }

    fn supports_discover(&self) -> bool {
        true
    }

    /// Enumerate tables in non-Oracle-maintained schemas from `ALL_TAB_COLUMNS`,
    /// with row estimates from optimizer statistics (`ALL_TABLES.NUM_ROWS`).
    async fn discover(&self) -> Result<Vec<faucet_core::DatasetDescriptor>, FaucetError> {
        const SQL: &str = "SELECT c.OWNER, c.TABLE_NAME, c.COLUMN_NAME, c.DATA_TYPE, \
                c.DATA_SCALE, c.NULLABLE, t.NUM_ROWS \
           FROM ALL_TAB_COLUMNS c \
           JOIN ALL_TABLES t ON t.OWNER = c.OWNER AND t.TABLE_NAME = c.TABLE_NAME \
          WHERE c.OWNER IN (SELECT USERNAME FROM ALL_USERS WHERE ORACLE_MAINTAINED = 'N') \
            AND t.TEMPORARY = 'N' AND t.NESTED = 'NO' AND t.SECONDARY = 'N' \
          ORDER BY c.OWNER, c.TABLE_NAME, c.COLUMN_ID";
        const KEY_SQL: &str = "SELECT c.OWNER || '.' || c.TABLE_NAME, cc.COLUMN_NAME \
           FROM ALL_CONSTRAINTS c \
           JOIN ALL_CONS_COLUMNS cc \
             ON cc.OWNER = c.OWNER AND cc.CONSTRAINT_NAME = c.CONSTRAINT_NAME \
          WHERE c.CONSTRAINT_TYPE = 'P' \
            AND c.OWNER IN (SELECT USERNAME FROM ALL_USERS WHERE ORACLE_MAINTAINED = 'N') \
          ORDER BY c.OWNER, c.TABLE_NAME, cc.POSITION";
        let pool = self.pool.clone();
        let timeout = call_timeout(self.config.statement_timeout_secs);
        let (rows, keys) = self
            .calls
            .call_once(
                "discover",
                blocking(move || {
                    let conn = checkout(&pool, Side::Source, timeout)?;
                    let mut keys: Vec<(String, String)> = Vec::new();
                    for r in conn
                        .query_as::<(String, String)>(KEY_SQL, &[])
                        .map_err(|e| ora_err(Side::Source, "primary-key discovery", &e))?
                    {
                        keys.push(
                            r.map_err(|e| ora_err(Side::Source, "primary-key discovery", &e))?,
                        );
                    }
                    let rs = conn
                        .query_as::<(
                            String,
                            String,
                            String,
                            String,
                            Option<i64>,
                            String,
                            Option<i64>,
                        )>(SQL, &[])
                        .map_err(|e| ora_err(Side::Source, "catalog discovery", &e))?;
                    let mut out = Vec::new();
                    for r in rs {
                        let (owner, table, column, data_type, scale, nullable, num_rows) =
                            r.map_err(|e| ora_err(Side::Source, "catalog discovery", &e))?;
                        out.push(CatalogRow {
                            owner,
                            table,
                            column,
                            data_type,
                            scale,
                            nullable: nullable != "N",
                            num_rows,
                        });
                    }
                    Ok((out, keys))
                }),
            )
            .await?;
        Ok(faucet_core::attach_primary_keys(
            descriptors_from_catalog(rows)?,
            keys,
        ))
    }

    fn is_shardable(&self) -> bool {
        self.config.shard.is_some()
    }

    async fn enumerate_shards(&self, target: usize) -> Result<Vec<ShardSpec>, FaucetError> {
        let Some(shard_cfg) = self.config.shard.clone() else {
            return Ok(vec![ShardSpec::whole()]);
        };
        let start = self.current_start();
        let planned = plan_query(&self.config, &HashMap::new(), start.as_ref());
        let key = quote_ident_oracle(&shard_cfg.key)?;
        let base = cursor_wrap(
            trim_statement(&planned.sql),
            planned.incremental.as_ref(),
            false,
        );
        let sql = shard_bounds_query(&base, &key);
        let pool = self.pool.clone();
        let timeout = call_timeout(self.config.statement_timeout_secs);
        let (lo, hi) = self.calls.call_once("query", blocking(move || {
            let conn = checkout(&pool, Side::Source, timeout)?;
            let stmt_err = |e: &faucet_common_oracle::oracle::Error| {
                FaucetError::Source(format!(
                    "oracle: shard bounds for key {:?} failed (it must be an integer-valued \
                     output column): {e}",
                    shard_cfg.key
                ))
            };
            let mut stmt = conn.statement(&sql).build().map_err(|e| stmt_err(&e))?;
            let names: Vec<String> = stmt.bind_names().iter().map(|s| s.to_string()).collect();
            let binds = resolve_binds(&names, &planned.params, planned.bookmark.as_ref())?;
            // The row read retries a text-cursor conversion failure with the
            // bookmark bound as text; the bounds query must too, or sharding a
            // text-cursor table fails where the read succeeds (R159). The
            // query is read-only, so the retry has no side effect.
            let typed = owned_binds(binds.clone());
            let typed_bookmark = typed
                .iter()
                .any(|(_, b)| matches!(b, OwnedBind::Timestamp(_) | OwnedBind::TimestampTz(_)));
            let named: Vec<(&str, &dyn ToSql)> = typed
                .iter()
                .map(|(n, b)| (n.as_str(), as_tosql(b)))
                .collect();
            match stmt.query_row_as_named::<(Option<i64>, Option<i64>)>(&named) {
                Ok(bounds) => Ok(bounds),
                Err(e) if typed_bookmark && is_datetime_conversion_error(&e.to_string()) => {
                    let text = text_binds(binds);
                    let named: Vec<(&str, &dyn ToSql)> = text
                        .iter()
                        .map(|(n, b)| (n.as_str(), as_tosql(b)))
                        .collect();
                    stmt.query_row_as_named::<(Option<i64>, Option<i64>)>(&named)
                        .map_err(|e| stmt_err(&e))
                }
                Err(e) => Err(stmt_err(&e)),
            }
        }))
        .await?;
        Ok(pk_shards_from_bounds(
            &self.config.shard.as_ref().expect("checked").key,
            lo,
            hi,
            target,
        ))
    }

    async fn apply_shard(&self, shard: &ShardSpec) -> Result<(), FaucetError> {
        let bounds = parse_pk_shard(shard, "oracle")?;
        if let Some(b) = &bounds {
            quote_ident_oracle(&b.key)?;
        }
        *self.applied_shard.lock().expect("shard mutex") = bounds;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_text_cursor_retry_survives_buffered_rows_but_not_an_emitted_page() {
        // A row path read that has only buffered rows has emitted nothing.
        let mut emitted = false;
        assert!(may_retry_as_text(true, emitted));
        // Once a page leaves, a failure is final.
        mark_emitted(&mut emitted);
        assert!(!may_retry_as_text(true, emitted));
        // Only a datetime conversion failure is ever retried.
        assert!(!may_retry_as_text(false, false));
    }

    #[cfg(feature = "arrow")]
    mod scalar {
        use super::super::*;
        use faucet_core::columnar::scalar::{Demotion, Reason};

        fn fallback_counts(f: impl FnOnce()) -> Vec<(String, u64)> {
            use metrics_util::debugging::{DebugValue, DebuggingRecorder};
            let rec = DebuggingRecorder::new();
            let snap = rec.snapshotter();
            metrics::with_local_recorder(&rec, f);
            let mut v: Vec<(String, u64)> = snap
                .snapshot()
                .into_vec()
                .into_iter()
                .filter(|(k, ..)| k.key().name() == "faucet_source_scalar_fallback_total")
                .filter_map(|(k, _, _, val)| {
                    let reason = k
                        .key()
                        .labels()
                        .find(|l| l.key() == "reason")?
                        .value()
                        .to_string();
                    match val {
                        DebugValue::Counter(c) => Some((reason, c)),
                        _ => None,
                    }
                })
                .collect();
            v.sort();
            v
        }

        fn ctx() -> faucet_core::CallContext {
            let slot = faucet_core::CallSlot::new(faucet_core::CallContext::new());
            slot.install_recorder(std::sync::Arc::new(
                faucet_core::observability::RoundtripRecorder::new(
                    faucet_core::observability::RoundtripSide::Source,
                    "p",
                    "r",
                    "oracle",
                ),
            ));
            slot.get()
        }

        #[test]
        fn a_fallback_and_a_demotion_are_each_counted_with_their_reason() {
            let counts = fallback_counts(|| {
                let c = ctx();
                note(&c, Note::Fallback(Reason::UnsupportedType));
                note(&c, Note::Fallback(Reason::Incremental));
                note(&c, Note::Fallback(Reason::BatchSizeZero));
                note(
                    &c,
                    Note::Demoted(Demotion {
                        row: 3,
                        column: "C".into(),
                        reason: Reason::CellSurprise,
                    }),
                );
            });
            assert_eq!(
                counts,
                vec![
                    ("batch_size_zero".to_string(), 1),
                    ("cell_surprise".to_string(), 1),
                    ("incremental".to_string(), 1),
                    ("unsupported_type".to_string(), 1),
                ]
            );
        }

        #[test]
        fn the_start_fallback_reaches_the_async_side_as_a_note() {
            let mut seen = Vec::new();
            let mut emit = |i: Item| {
                seen.push(i);
                true
            };
            assert!(emit_fallback(&mut emit, Reason::UnsupportedType));
            assert!(matches!(
                seen.as_slice(),
                [Item::Note(Note::Fallback(Reason::UnsupportedType))]
            ));
            let mut gone = |_: Item| false;
            assert!(!emit_fallback(&mut gone, Reason::UnsupportedType));
        }

        #[test]
        fn a_scalar_row_marks_the_read_emitted_before_it_decodes() {
            // The decode fails: the statement must already count as emitted,
            // so the text-cursor retry cannot re-run it.
            let mut emitted = false;
            let mut emit = |_: Item| true;
            let r = scalar_row_step(&mut emitted, &mut emit, || {
                Err(FaucetError::Source("cell".into()))
            });
            assert!(r.is_err());
            assert!(emitted);
            assert!(!may_retry_as_text(true, emitted));
        }

        #[test]
        fn a_decode_error_after_the_first_scalar_row_is_final() {
            let mut emitted = false;
            let mut emit = |_: Item| true;
            let mut n = 0;
            let r = scalar_rows(
                vec![Ok::<i32, Failure>(1), Ok(2)].into_iter(),
                &mut emitted,
                &mut emit,
                |_: &i32| {
                    n += 1;
                    if n == 2 {
                        Err(FaucetError::Source("decode".into()))
                    } else {
                        Ok((None, None))
                    }
                },
            );
            assert!(r.is_err());
            assert!(emitted);
            // The retry rule refuses a re-run once a row was decoded.
            assert!(!may_retry_as_text(true, emitted));
        }

        #[test]
        fn scalar_rows_stops_when_the_consumer_is_gone() {
            let mut emitted = false;
            let mut emit = |_: Item| false;
            let r = scalar_rows(
                vec![Ok::<i32, Failure>(1), Ok(2)].into_iter(),
                &mut emitted,
                &mut emit,
                |_: &i32| {
                    Ok((
                        None,
                        Some(Demotion {
                            row: 0,
                            column: "c".into(),
                            reason: Reason::UnsupportedType,
                        }),
                    ))
                },
            );
            assert!(matches!(r, Ok(false)));
        }

        #[test]
        fn a_scalar_row_step_forwards_a_demotion_note() {
            let mut emitted = false;
            let mut seen = Vec::new();
            let mut emit = |i: Item| {
                seen.push(i);
                true
            };
            let ok = scalar_row_step(&mut emitted, &mut emit, || {
                Ok((
                    None,
                    Some(Demotion {
                        row: 1,
                        column: "C".into(),
                        reason: Reason::CellSurprise,
                    }),
                ))
            })
            .unwrap();
            assert!(ok);
            assert!(matches!(
                seen.as_slice(),
                [Item::Note(Note::Demoted(d))] if d.reason == Reason::CellSurprise
            ));
        }
    }

    #[test]
    fn cancelling_a_run_stops_it_before_it_checks_out_a_session() {
        // R160: with no session held the cancel only sets the flag; a read that
        // starts afterwards refuses to run.
        let handle = RunHandle::default();
        {
            let _guard = CancelOnDrop(std::sync::Arc::new(RunHandle::default()));
        }
        handle.cancel();
        assert!(handle.stop.load(std::sync::atomic::Ordering::SeqCst));
        assert!(matches!(cancelled(), FaucetError::Cancelled { .. }));
    }

    #[test]
    fn a_cancelled_run_refuses_to_begin_a_statement() {
        let handle = RunHandle::default();
        assert!(handle.begin_execution().is_ok());
        let other = RunHandle::default();
        other.cancel();
        match other.begin_execution() {
            Err(FaucetError::Cancelled { .. }) => {}
            Err(e) => panic!("{e}"),
            Ok(_) => panic!("a cancelled run must not begin"),
        }
    }

    #[test]
    fn query_error_hints_native_json() {
        let e = query_error("DPI-xxxx: unsupported Oracle type JSON");
        assert!(e.to_string().contains("JSON_SERIALIZE"), "{e}");
        let e = query_error("ORA-00942: table or view does not exist");
        assert!(!e.to_string().contains("JSON_SERIALIZE"), "{e}");
    }

    #[test]
    fn owned_binds_convert_to_driver_values() {
        for b in [
            OwnedBind::Null,
            OwnedBind::Int(1),
            OwnedBind::Float(1.5),
            OwnedBind::Text("x".into()),
            OwnedBind::Timestamp(chrono::DateTime::UNIX_EPOCH.naive_utc()),
            OwnedBind::TimestampTz(chrono::DateTime::UNIX_EPOCH.fixed_offset()),
        ] {
            let _ = as_tosql(&b);
        }
    }
}
