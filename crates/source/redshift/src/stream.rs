//! Amazon Redshift query source implementation.
//!
//! Redshift is PostgreSQL wire-compatible, so the source streams rows through
//! `sqlx`'s Postgres cursor, re-framing them into `batch_size`-sized pages. It
//! supports full and incremental replication: an incremental read wraps the
//! query in a `>=` cursor filter ordered by the cursor and drops the rows it
//! already emitted at the bookmark value (`CursorTracker`).

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Mutex;

use async_trait::async_trait;
use faucet_common_redshift::data_api::{self, DataColumn, Effect};
use faucet_common_redshift::{DataApiClient, RedshiftPool};
use faucet_core::replication::cursor::{CursorBookmark, CursorTracker};
use faucet_core::util::{quote_ident, substitute_context_bind_params};
use faucet_core::{FaucetError, Source, Stream, StreamPage};
use serde_json::Value;

use crate::config::{BOOKMARK_TOKEN, RedshiftReplication, RedshiftSourceConfig};
use crate::convert::bind_params;
use crate::plan::decode_row;

/// A source that executes a SQL query against Amazon Redshift and returns rows
/// as JSON objects.
pub struct RedshiftSource {
    config: RedshiftSourceConfig,
    backend: Backend,
    /// Bookmark applied via [`Source::apply_start_bookmark`] (incremental only).
    start_bookmark: Mutex<Option<CursorBookmark>>,
    /// Backend-call context (#880): the query and every page of rows run
    /// through it.
    calls: faucet_core::CallSlot,
    /// Test seam: demote a scalar read to rows after this many rows, as a cell
    /// the batch cannot hold exactly would (see [`Self::demote_scalar_read_after_rows`]).
    #[cfg(feature = "arrow")]
    demote_after_rows: Option<usize>,
}

/// How statements reach Redshift.
enum Backend {
    /// The PostgreSQL wire protocol (`password`, `iam`).
    Wire(RedshiftPool),
    /// The Redshift Data API over HTTPS (`redshift_data_api`).
    DataApi(Box<DataApiClient>),
}

/// A backend ready to run a query: the wire pool with fresh credentials, or
/// the Data API client.
enum Conn<'a> {
    Wire(sqlx::PgPool),
    DataApi(&'a DataApiClient),
}

/// One page of a read: records, or (scalar columnar read) an Arrow batch.
enum ReadPage {
    Rows(StreamPage),
    #[cfg(feature = "arrow")]
    Batch(faucet_core::columnar::ColumnarPage),
}

#[cfg(feature = "arrow")]
impl From<faucet_core::columnar::ScalarReadPage> for ReadPage {
    fn from(page: faucet_core::columnar::ScalarReadPage) -> Self {
        match page {
            faucet_core::columnar::ScalarReadPage::Rows(page) => Self::Rows(page),
            faucet_core::columnar::ScalarReadPage::Batch(page) => Self::Batch(page),
        }
    }
}

/// Up to `max` more rows of a cursor: decoded records, or (scalar columnar
/// read over the wire) the undecoded rows.
enum Fetched {
    Values(Vec<Value>),
    #[cfg(feature = "arrow")]
    Rows(Vec<sqlx::postgres::PgRow>),
}

/// Count and log a scalar read served on rows.
#[cfg(feature = "arrow")]
fn note_fallback(
    calls: &faucet_core::io::CallContext,
    reason: faucet_core::columnar::scalar::Reason,
    detail: &str,
) {
    calls.scalar_fallback(reason.as_str());
    faucet_core::columnar::scalar::log_fallback_once("redshift", reason, detail);
}

/// Count and log the one demotion of a statement's read.
#[cfg(feature = "arrow")]
fn note_demotion(
    calls: &faucet_core::io::CallContext,
    demotion: Option<faucet_core::columnar::scalar::Demotion>,
) {
    if let Some(d) = demotion {
        calls.scalar_fallback(d.reason.as_str());
        tracing::info!(
            row = d.row,
            column = %d.column,
            reason = d.reason.as_str(),
            "Redshift columnar read demoted to rows for the rest of the statement"
        );
    }
}

/// Where the rows of a running query come from.
enum Cursor<'a> {
    Wire(futures::stream::BoxStream<'a, Result<sqlx::postgres::PgRow, sqlx::Error>>),
    DataApi {
        api: &'a DataApiClient,
        id: String,
        token: Option<String>,
        columns: Vec<DataColumn>,
        done: bool,
        /// Evidence that the pages add up to the whole result.
        walk: PageWalk,
    },
}

/// The most consecutive empty pages a Data API result may serve: a service
/// that keeps issuing fresh tokens for empty pages cannot hold a read open.
const MAX_EMPTY_PAGES: u32 = 32;

/// Result-completeness evidence for a Data API read: a repeated `NextToken` is
/// a cycle (it would duplicate rows or spin), a run of empty pages is bounded,
/// and at the end the rows read must equal the total the service reported
/// (`GetStatementResult.TotalNumRows`; `DescribeStatement.ResultRows` is not used: the
/// API documents it as rows returned *or affected*). Pure.
#[derive(Debug, Default)]
struct PageWalk {
    expected: Option<i64>,
    rows_seen: u64,
    empty_run: u32,
    tokens: std::collections::HashSet<String>,
}

impl PageWalk {
    /// One page arrived with `rows` rows, a total (if reported) and the next
    /// token (if any). Returns whether the result is exhausted.
    fn page(
        &mut self,
        rows: usize,
        total: Option<i64>,
        next: Option<&str>,
    ) -> Result<bool, FaucetError> {
        if let Some(t) = total {
            self.expected = Some(t);
        }
        self.rows_seen += rows as u64;
        self.empty_run = if rows == 0 { self.empty_run + 1 } else { 0 };
        let Some(token) = next else {
            if let Some(want) = self.expected
                && want as u64 != self.rows_seen
            {
                return Err(FaucetError::Source(format!(
                    "redshift data api: the statement returned {} of {want} row(s); the result \
                     is incomplete",
                    self.rows_seen
                )));
            }
            return Ok(true);
        };
        if !self.tokens.insert(token.to_string()) {
            return Err(FaucetError::Source(
                "redshift data api: the service repeated a result page token; reading on would \
                 duplicate rows or never end"
                    .into(),
            ));
        }
        if self.empty_run > MAX_EMPTY_PAGES {
            return Err(FaucetError::Source(format!(
                "redshift data api: {MAX_EMPTY_PAGES} empty result pages in a row; stopping"
            )));
        }
        Ok(false)
    }
}

/// Incremental-read context (column + starting position).
struct IncrementalCtx {
    column: String,
    start: CursorBookmark,
}

impl RedshiftSource {
    /// Create a new source. Validates config and builds a lazily-connected pool
    /// (no I/O — connectivity is verified on first query or via
    /// [`Source::check`]).
    pub fn new(config: RedshiftSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let backend = match DataApiClient::from_connection(&config.connection, FaucetError::Source)?
        {
            Some(api) => Backend::DataApi(Box::new(api)),
            None => Backend::Wire(faucet_common_redshift::connect_lazy(
                &config.connection,
                config.max_connections,
            )?),
        };
        Ok(Self {
            config,
            backend,
            start_bookmark: Mutex::new(None),
            calls: faucet_core::CallSlot::new(faucet_core::CallContext::new().without_timeout()),
            #[cfg(feature = "arrow")]
            demote_after_rows: None,
        })
    }

    /// Force a `columnar: true` read to demote to rows after `rows` rows of the
    /// statement, exactly as a cell outside its column's scalar kind does.
    /// For tests of the demoted read; never set in production.
    #[doc(hidden)]
    #[cfg(feature = "arrow")]
    #[must_use]
    pub fn demote_scalar_read_after_rows(mut self, rows: usize) -> Self {
        self.demote_after_rows = Some(rows);
        self
    }

    /// The effective incremental start bookmark (persisted bookmark, else the
    /// configured `initial_value`), or `None` for full replication.
    fn incremental_ctx(&self) -> Option<IncrementalCtx> {
        match &self.config.replication {
            RedshiftReplication::Full => None,
            RedshiftReplication::Incremental {
                column,
                initial_value,
            } => {
                let start = self
                    .start_bookmark
                    .lock()
                    .expect("start_bookmark mutex poisoned")
                    .clone()
                    .unwrap_or_else(|| CursorBookmark::initial(initial_value.clone()));
                Some(IncrementalCtx {
                    column: column.clone(),
                    start,
                })
            }
        }
    }

    /// Build the effective SQL and ordered positional bind values for a parent
    /// context + optional incremental cursor, whose bookmark binds as
    /// `CAST($n AS <cast>)` (the cursor column's type).
    ///
    /// Bind order is: static [`config.params`](RedshiftSourceConfig::params),
    /// then parent-context `{key}` values, then the `${bookmark}` value (when
    /// the query contains that token), then the bookmark of the outer
    /// `column >= …` filter.
    fn resolve_query(
        &self,
        context: &HashMap<String, Value>,
        incr: Option<&IncrementalCtx>,
        cast: &str,
    ) -> (String, Vec<Value>) {
        let mut binds = self.config.params.clone();
        let mut sql = self.config.query.clone();

        if !context.is_empty() {
            let (rewritten, ctx_values) =
                substitute_context_bind_params(&sql, context, binds.len() + 1, |i| format!("${i}"));
            sql = rewritten;
            binds.extend(ctx_values);
        }

        let Some(ctx) = incr else {
            return (sql, binds);
        };
        let cast = bookmark_cast(cast, &ctx.start.value);
        if sql.contains(BOOKMARK_TOKEN) {
            let marker = format!("CAST(${} AS {cast})", binds.len() + 1);
            sql = sql.replace(BOOKMARK_TOKEN, &marker);
            binds.push(ctx.start.value.clone());
        }
        binds.push(ctx.start.value.clone());
        let c = quote_ident(&ctx.column);
        let inner = sql.trim_end_matches(|ch: char| ch.is_whitespace() || ch == ';');
        (
            format!(
                "SELECT * FROM ({inner}\n) AS q WHERE q.{c} >= CAST(${n} AS {cast}) ORDER BY q.{c}",
                n = binds.len()
            ),
            binds,
        )
    }

    /// The cursor column's type, as the server describes the query's output.
    async fn cursor_cast(
        &self,
        context: &HashMap<String, Value>,
        column: &str,
    ) -> Result<String, FaucetError> {
        let described = self.describe(context).await.map_err(|e| match e {
            FaucetError::Source(m) => FaucetError::Source(format!(
                "redshift: could not describe the incremental query: {m}"
            )),
            other => other,
        })?;
        let name = described
            .iter()
            .find(|(c, _, _)| c == column)
            .map(|(_, t, _)| t.clone())
            .ok_or_else(|| {
                FaucetError::Config(format!(
                    "redshift: incremental replication `column` {column:?} is not a column of \
                     the query's output"
                ))
            })?;
        cast_type(&name)
    }

    /// The query's output columns as `(name, type name, nullable)`: a
    /// describe on the wire, a `LIMIT 0` run of the query through the Data
    /// API (which has no describe).
    async fn describe(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<(String, String, Option<bool>)>, FaucetError> {
        use sqlx::Executor;
        let (probe, binds) = self.resolve_query(context, None, "");
        let probe = probe.replace(BOOKMARK_TOKEN, "NULL");
        let calls = self.calls.get();
        match &self.backend {
            Backend::Wire(pool) => {
                let pool = pool.get(&calls).await?;
                let described = faucet_common_redshift::calls::once(&calls, "describe", async {
                    (&pool)
                        .describe(&probe)
                        .await
                        .map_err(|e| FaucetError::Source(e.to_string()))
                })
                .await?;
                Ok(described
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(i, c)| {
                        (
                            sqlx::Column::name(c).to_string(),
                            sqlx::TypeInfo::name(sqlx::Column::type_info(c)).to_string(),
                            described.nullable(i),
                        )
                    })
                    .collect())
            }
            Backend::DataApi(api) => {
                let inner = probe.trim_end_matches(|ch: char| ch.is_whitespace() || ch == ';');
                let sql = format!("SELECT * FROM ({inner}\n) AS q LIMIT 0");
                let (columns, _) = api
                    .query(&calls, &data_api::named_parameters(&sql, &binds))
                    .await?;
                Ok(columns
                    .into_iter()
                    .map(|c| (c.name, c.type_name, c.nullable))
                    .collect())
            }
        }
    }

    /// Start `sql` and return where its rows come from.
    async fn open<'a>(
        calls: &faucet_core::io::CallContext,
        conn: &'a Conn<'a>,
        sql: &'a str,
        binds: &'a [Value],
    ) -> Result<Cursor<'a>, FaucetError> {
        use futures::StreamExt;
        match conn {
            Conn::DataApi(api) => {
                let done = api
                    .execute(calls, Effect::Read, &data_api::named_parameters(sql, binds))
                    .await?;
                Ok(Cursor::DataApi {
                    api,
                    id: done.id,
                    token: None,
                    columns: Vec::new(),
                    done: !done.has_result_set,
                    walk: PageWalk::default(),
                })
            }
            Conn::Wire(pool) => {
                let query = bind_params(sqlx::query(sql), binds)?;
                calls.record("query");
                Ok(Cursor::Wire(query.fetch(pool).boxed()))
            }
        }
    }

    /// Up to `max` more rows of `cursor` as JSON objects, and whether it is
    /// exhausted. A Data API page is read whole. With `raw` (scalar columnar
    /// read) a wire cursor hands its rows back undecoded.
    async fn next_chunk(
        calls: &faucet_core::io::CallContext,
        cursor: &mut Cursor<'_>,
        max: usize,
        raw: bool,
    ) -> Result<(Fetched, bool), FaucetError> {
        #[cfg(not(feature = "arrow"))]
        let _ = raw;
        match cursor {
            Cursor::Wire(rows) => {
                let reads = calls.clone().with_roundtrip_metering(false);
                let fetched =
                    faucet_common_redshift::calls::next_rows(&reads, "fetch", rows, max, |e| {
                        FaucetError::Source(format!("redshift query failed: {e}"))
                    })
                    .await?;
                let exhausted = fetched.len() < max;
                if let Some(first) = fetched.first() {
                    faucet_core::util::check_unique_columns(
                        "Redshift",
                        sqlx::Row::columns(first).iter().map(sqlx::Column::name),
                    )?;
                }
                #[cfg(feature = "arrow")]
                if raw {
                    return Ok((Fetched::Rows(fetched), exhausted));
                }
                let mut plan = None;
                let rows = fetched
                    .iter()
                    .map(|row| decode_row(&mut plan, row))
                    .collect::<Result<_, _>>()?;
                Ok((Fetched::Values(rows), exhausted))
            }
            Cursor::DataApi {
                api,
                id,
                token,
                columns,
                done,
                walk,
            } => {
                if *done {
                    return Ok((Fetched::Values(Vec::new()), true));
                }
                let page = api.result_page(calls, id, token.as_deref()).await?;
                if columns.is_empty() {
                    faucet_core::util::check_unique_columns(
                        "Redshift",
                        page.columns.iter().map(|c| c.name.as_str()),
                    )?;
                    *columns = page.columns;
                }
                let rows = page
                    .rows
                    .iter()
                    .map(|f| data_api::row_to_json(columns, f).map(Value::Object))
                    .collect::<Result<_, _>>()?;
                let rows: Vec<Value> = rows;
                *done = walk.page(rows.len(), page.total_rows, page.next_token.as_deref())?;
                *token = page.next_token;
                Ok((Fetched::Values(rows), *done))
            }
        }
    }
}

impl RedshiftSource {
    /// The one read loop. With `scalar_batches` (the gated scalar columnar
    /// read, wire backend, full replication) the first row decides whether the
    /// statement is read into Arrow batches or on rows; otherwise every page
    /// is records.
    fn read_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        scalar_batches: bool,
    ) -> faucet_core::forward::__forward::Pages<'a, ReadPage> {
        let batch_size = self.config.batch_size;

        Box::pin(async_stream::try_stream! {
            let incr = self.incremental_ctx();
            let cast = match &incr {
                Some(ic) => self.cursor_cast(context, &ic.column).await?,
                None => String::new(),
            };
            let (query_str, binds) = self.resolve_query(context, incr.as_ref(), &cast);
            let mut tracker = incr
                .as_ref()
                .map(|ic| CursorTracker::new(ic.column.clone(), ic.start.clone()));
            let calls = self.calls.get();
            let conn = match &self.backend {
                Backend::Wire(p) => Conn::Wire(p.get(&calls).await?),
                Backend::DataApi(api) => Conn::DataApi(api),
            };
            let mut cursor = Self::open(&calls, &conn, &query_str, &binds).await?;
            let chunk = if batch_size == 0 { usize::MAX } else { batch_size };
            let cap = if batch_size == 0 { 1024 } else { batch_size };
            let mut buffer: Vec<Value> = Vec::with_capacity(if scalar_batches { 0 } else { cap });
            let mut total = 0usize;
            let wire_rows = scalar_batches
                && tracker.is_none()
                && matches!(cursor, Cursor::Wire(_));
            #[cfg(feature = "arrow")]
            let mut scalar: Option<(faucet_core::columnar::scalar::ScalarPager, crate::plan::DecodePlan)> = None;
            #[cfg(feature = "arrow")]
            let mut decide_format = wire_rows;
            #[cfg(feature = "arrow")]
            let mut row_plan = None;
            #[cfg(feature = "arrow")]
            let mut fed_rows = 0usize;

            loop {
            let (fetched, exhausted) = Self::next_chunk(&calls, &mut cursor, chunk, wire_rows).await?;
            match fetched {
                Fetched::Values(values) => {
                    for obj in values {
                        if tracker.as_mut().is_none_or(|t| t.admit(&obj)) {
                            buffer.push(obj);
                        }
                        if buffer.len() >= chunk {
                            let page = std::mem::replace(&mut buffer, Vec::with_capacity(cap));
                            total += page.len();
                            let bookmark = tracker.as_ref().map(|t| t.bookmark().to_value());
                            yield ReadPage::Rows(StreamPage { records: page, bookmark });
                        }
                    }
                }
                #[cfg(feature = "arrow")]
                Fetched::Rows(rows) => {
                    for row in &rows {
                        if decide_format {
                            decide_format = false;
                            let candidate = crate::plan::DecodePlan::for_row(row);
                            match crate::columnar::start(&candidate, batch_size) {
                                crate::columnar::Start::Scalar(pager) => scalar = Some((pager, candidate)),
                                crate::columnar::Start::Rows(reason) => {
                                    note_fallback(&calls, reason, "the statement has a column with no exact scalar kind");
                                }
                            }
                        }
                        if let Some((pager, scalar_plan)) = scalar.as_mut() {
                            if pager.is_scalar() && self.demote_after_rows == Some(fed_rows) {
                                let demotion = pager.demote_at_row_boundary(
                                    faucet_core::columnar::scalar::Reason::CellSurprise,
                                )?;
                                note_demotion(&calls, demotion);
                            }
                            fed_rows += 1;
                            let page = if pager.is_scalar() {
                                let demotion = crate::columnar::feed_row(pager, scalar_plan, row)?;
                                note_demotion(&calls, demotion);
                                pager.end_row()?
                            } else {
                                let record = decode_row(&mut row_plan, row)?;
                                pager.push_record(record)?
                            };
                            if let Some(page) = page {
                                total += match &page {
                                    faucet_core::columnar::ScalarReadPage::Rows(p) => p.records.len(),
                                    faucet_core::columnar::ScalarReadPage::Batch(p) => p.num_rows(),
                                };
                                yield ReadPage::from(page);
                            }
                            continue;
                        }
                        buffer.push(decode_row(&mut row_plan, row)?);
                        if buffer.len() >= chunk {
                            let page = std::mem::replace(&mut buffer, Vec::with_capacity(cap));
                            total += page.len();
                            yield ReadPage::Rows(StreamPage { records: page, bookmark: None });
                        }
                    }
                }
            }
            if exhausted {
                break;
            }
            }

            #[cfg(feature = "arrow")]
            if let Some((pager, _)) = scalar.as_mut() {
                let last = pager.finish()?;
                if let Some(page) = last {
                    total += match &page {
                        faucet_core::columnar::ScalarReadPage::Rows(p) => p.records.len(),
                        faucet_core::columnar::ScalarReadPage::Batch(p) => p.num_rows(),
                    };
                    yield ReadPage::from(page);
                }
            }
            if !buffer.is_empty() || tracker.is_some() {
                total += buffer.len();
                let bookmark = tracker.as_ref().map(|t| t.bookmark().to_value());
                yield ReadPage::Rows(StreamPage { records: buffer, bookmark });
            }
            if let Some(missing) = tracker.as_ref().map(CursorTracker::missing).filter(|n| *n > 0) {
                tracing::warn!(
                    missing,
                    "Redshift incremental read: rows without a cursor value were emitted \
                     without moving the bookmark"
                );
            }

            tracing::info!(
                rows = total,
                batch_size,
                query = %self.config.query,
                "Redshift source stream complete",
            );
        })
    }
}

/// The cast a bookmark binds through. The server describes a column's type
/// without its precision and scale, and a bare `NUMERIC` / `DECIMAL` on
/// Redshift is `DECIMAL(18,0)`, which would round a fractional bookmark and
/// skip the rows just above it. A decimal cursor is cast at the widest
/// precision and the bookmark's own scale instead, which is exact (the
/// bookmark is rendered at the column's scale).
fn bookmark_cast(cast: &str, bookmark: &Value) -> String {
    let base = cast.trim().to_ascii_uppercase();
    if !matches!(base.as_str(), "NUMERIC" | "DECIMAL") {
        return cast.to_string();
    }
    let text = match bookmark {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        _ => String::new(),
    };
    let mantissa = text.split(['e', 'E']).next().unwrap_or("");
    let scale = mantissa
        .split_once('.')
        .map_or(0, |(_, frac)| {
            frac.chars().filter(char::is_ascii_digit).count()
        })
        .min(37);
    format!("NUMERIC(38,{scale})")
}

/// A server-reported type name usable in `CAST(… AS <name>)`.
fn cast_type(name: &str) -> Result<String, FaucetError> {
    let ok = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | ' ' | '"' | '[' | ']'));
    if ok {
        Ok(name.to_string())
    } else {
        Err(FaucetError::Config(format!(
            "redshift: the incremental cursor column has type {name:?}, which cannot be \
             compared to a bookmark; cast it in the query"
        )))
    }
}

/// Derive a stable state key from the host, database, and query.
fn default_state_key(config: &RedshiftSourceConfig) -> String {
    // Fixed FNV-1a: the key is durable and `DefaultHasher` is not stable across Rust releases.
    let material = format!(
        "{}\u{1f}{}\u{1f}{}\u{1f}{}",
        config.connection.endpoint_label(),
        config.connection.port,
        config.connection.database,
        config.query
    );
    format!(
        "redshift:{:016x}",
        faucet_core::shard::shard_hash(&material)
    )
}

/// The logical type of a described column as this source renders it (#955).
fn declared_type(type_name: &str) -> faucet_core::LogicalType {
    use faucet_core::LogicalType as L;
    match type_name.to_ascii_uppercase().as_str() {
        "TIMETZ" | "INTERVAL" | "OID" => L::String,
        _ => L::from_sql_type(type_name, None, None).unwrap_or(L::String),
    }
}

#[async_trait]
impl Source for RedshiftSource {
    fn connector_name(&self) -> &'static str {
        "redshift"
    }

    fn capabilities(&self) -> faucet_core::Capabilities {
        faucet_core::Capabilities::of_source(self)
            .to_builder()
            .declared_columns(true)
            .scalar_columnar(
                cfg!(feature = "arrow")
                    && self.config.columnar
                    && self.config.batch_size != 0
                    && matches!(self.config.replication, RedshiftReplication::Full)
                    && matches!(self.backend, Backend::Wire(_)),
            )
            .build()
    }

    /// The query's columns from a describe of it (#955). The server reports
    /// no decimal precision, so a `NUMERIC` is declared unbounded.
    async fn declared_columns(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Option<faucet_core::DeclaredColumns>, FaucetError> {
        let Ok(described) = self.describe(context).await else {
            return Ok(None);
        };
        Ok(Some(faucet_core::DeclaredColumns::new(
            described.into_iter().map(|(name, ty, nullable)| {
                faucet_core::DeclaredColumn::new(name, declared_type(&ty), nullable != Some(false))
            }),
        )))
    }

    fn set_call_context(&self, ctx: faucet_core::io::CallContext) {
        self.calls.install(ctx);
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.calls.install_recorder(recorder);
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(RedshiftSourceConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        let conn = &self.config.connection;
        if conn.uses_data_api() {
            return format!(
                "redshift://{}/{}?query={}",
                conn.endpoint_label(),
                conn.database,
                self.config.query
            );
        }
        format!(
            "redshift://{}:{}/{}?query={}",
            self.config.connection.host,
            self.config.connection.port,
            self.config.connection.database,
            self.config.query
        )
    }

    fn state_key(&self) -> Option<String> {
        match &self.config.replication {
            RedshiftReplication::Full => None,
            RedshiftReplication::Incremental { .. } => Some(
                self.config
                    .state_key
                    .clone()
                    .unwrap_or_else(|| default_state_key(&self.config)),
            ),
        }
    }

    async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
        let start = CursorBookmark::from_state(bookmark)?;
        *self
            .start_bookmark
            .lock()
            .expect("start_bookmark mutex poisoned") = Some(start);
        Ok(())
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
        use futures::StreamExt;
        let mut records = Vec::new();
        let mut bookmark = None;
        let mut s = self.stream_pages(context, self.config.batch_size);
        while let Some(page) = s.next().await {
            let page = page?;
            records.extend(page.records);
            bookmark = page.bookmark.or(bookmark);
        }
        Ok((records, bookmark))
    }

    /// Stream rows from the `sqlx` cursor without buffering the full result set.
    /// Each emitted [`StreamPage`] holds up to
    /// [`RedshiftSourceConfig::batch_size`] rows.
    ///
    /// For incremental replication rows arrive in cursor order, the rows
    /// already emitted at the bookmark value are dropped, and every page
    /// carries the bookmark after its last row (the final page carries one even
    /// when empty).
    fn stream_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        use futures::StreamExt;
        Box::pin(self.read_pages(context, false).map(|page| match page? {
            ReadPage::Rows(page) => Ok(page),
            #[cfg(feature = "arrow")]
            ReadPage::Batch(_) => unreachable!("row read cannot emit scalar batches"),
        }))
    }

    /// The opt-in scalar columnar read (#1191): `None` unless `columnar: true`
    /// on a full, batched read over the PostgreSQL wire protocol.
    #[cfg(feature = "arrow")]
    fn stream_scalar_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Option<faucet_core::columnar::ScalarRead<'a>> {
        use faucet_core::columnar::ScalarReadPage;
        use faucet_core::columnar::scalar::{Gate, Reason, ScalarGate};
        use futures::StreamExt;

        match ScalarGate::decide(
            self.config.columnar,
            self.config.batch_size,
            !matches!(self.config.replication, RedshiftReplication::Full),
        ) {
            Gate::Off => None,
            Gate::Rows(reason) => {
                note_fallback(
                    &self.calls.get(),
                    reason,
                    "the read cannot be scalar batches",
                );
                None
            }
            Gate::Scalar if matches!(self.backend, Backend::DataApi(_)) => {
                note_fallback(
                    &self.calls.get(),
                    Reason::Backend,
                    "the Data API result is read on rows",
                );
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

    /// Preflight probe for `faucet doctor`: acquire a connection and run
    /// `SELECT 1` (non-scanning — never executes the configured query).
    async fn check(
        &self,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};

        let started = std::time::Instant::now();
        let calls = self.calls.get();
        let ping = async {
            match &self.backend {
                Backend::Wire(pool) => {
                    let pool = pool.get(&calls).await?;
                    faucet_common_redshift::calls::once(&calls, "query", async {
                        sqlx::query("SELECT 1")
                            .execute(&pool)
                            .await
                            .map(|_| ())
                            .map_err(|e| FaucetError::Source(e.to_string()))
                    })
                    .await
                }
                Backend::DataApi(api) => api
                    .query(&calls, &data_api::Statement::new("SELECT 1"))
                    .await
                    .map(|_| ()),
            }
        };
        let probe = match tokio::time::timeout(ctx.timeout, ping).await {
            Ok(Ok(_)) => Probe::pass("auth", started.elapsed()),
            Ok(Err(e)) => Probe::fail_hint(
                "auth",
                started.elapsed(),
                e.to_string(),
                "check host/port/database/user/credentials and that the cluster is reachable",
            ),
            Err(_) => Probe::fail_hint(
                "auth",
                started.elapsed(),
                "timed out",
                "check host/port/database/user/credentials and that the cluster is reachable",
            ),
        };
        Ok(CheckReport::single(probe))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod walk_tests {
    use super::*;

    /// R229 / R224: the pages must add up to the reported total, tokens never
    /// repeat and a run of empty pages is bounded.
    #[test]
    fn the_page_walk_reconciles_totals_and_refuses_cycles() {
        // Total from the page wins over the described count; exact match passes.
        let mut w = PageWalk::default();
        assert!(!w.page(2, Some(5), Some("t1")).unwrap());
        assert!(w.page(3, Some(5), None).unwrap());
        // Short result.
        let mut w = PageWalk::default();
        assert!(!w.page(2, Some(5), Some("t1")).unwrap());
        let e = w.page(1, Some(5), None).unwrap_err().to_string();
        assert!(e.contains("3 of 5"), "{e}");
        // No evidence at all: nothing to compare.
        let mut w = PageWalk::default();
        assert!(w.page(4, None, None).unwrap());
        // A repeated token is a cycle.
        let mut w = PageWalk::default();
        assert!(!w.page(1, None, Some("a")).unwrap());
        assert!(
            w.page(1, None, Some("a"))
                .unwrap_err()
                .to_string()
                .contains("repeated")
        );
        // Fresh tokens on endless empty pages are bounded.
        let mut w = PageWalk::default();
        let mut err = None;
        for i in 0..100 {
            if let Err(e) = w.page(0, None, Some(&format!("t{i}"))) {
                err = Some(e.to_string());
                break;
            }
        }
        assert!(err.unwrap().contains("empty result pages"));
    }
}
