//! PostgreSQL source implementation.

use crate::config::{BOOKMARK_TOKEN, PostgresReplication, PostgresSourceConfig};
use crate::plan::decode_row;
use async_trait::async_trait;
use faucet_core::io::{CallContext, CallSlot};
use faucet_core::replication::cursor::{CursorBookmark, CursorTracker};
use faucet_core::shard::{
    PkShardBounds, ShardSpec, parse_pk_shard, pk_bounds_query, pk_shards_from_bounds,
};
use faucet_core::util::quote_ident;
use faucet_core::{FaucetError, Stream, StreamPage, TimePrecision};
use futures::{StreamExt, TryStreamExt};
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use sqlx::{Column, PgPool, Row, TypeInfo, ValueRef};
use std::pin::Pin;
use std::sync::Mutex;

/// A source that executes a SQL query against PostgreSQL and returns rows as JSON.
pub struct PostgresSource {
    config: PostgresSourceConfig,
    pool: PgPool,
    /// Shard applied by the cluster coordinator (Mode B), if any. `None` (or the
    /// whole-dataset shard) means the full query is streamed. Stored behind a
    /// `Mutex` so `apply_shard(&self, …)` can record it before streaming.
    applied_shard: Mutex<Option<PkShardBounds>>,
    /// Columns already warned about under `json_big_numbers: string`.
    json_warned: Mutex<std::collections::HashSet<String>>,
    /// `NUMERIC` / `MONEY` columns of the query being read, which arrive as
    /// text and render as exact decimals (#885).
    decimal_columns: Mutex<std::collections::HashSet<String>>,
    /// `time` columns, read as server text (`24:00:00` has no chrono value)
    /// and rendered with six fraction digits.
    time_columns: Mutex<std::collections::HashSet<String>>,
    /// Bookmark loaded via [`Source::apply_start_bookmark`](faucet_core::Source::apply_start_bookmark).
    start_bookmark: Mutex<Option<Value>>,
    /// The last statement described and its columns, so the declaration
    /// (#955) and the read share one describe round trip.
    described: Mutex<Option<(String, Vec<DescribedColumn>)>>,
    /// Backend-call context (#880): the run's deadline, cancel token and
    /// recorder. `read_timeout_secs` stays the per-read bound.
    calls: CallSlot,
    /// Test seam: demote a scalar read to rows after this many rows, as a cell
    /// the batch cannot hold exactly would (see [`Self::demote_scalar_read_after_rows`]).
    #[cfg(feature = "arrow")]
    demote_after_rows: Option<(usize, faucet_core::columnar::scalar::Reason)>,
}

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

/// Count and log a scalar read served on rows.
#[cfg(feature = "arrow")]
fn note_fallback(
    calls: &faucet_core::CallContext,
    reason: faucet_core::columnar::scalar::Reason,
    detail: &str,
) {
    calls.scalar_fallback(reason.as_str());
    faucet_core::columnar::scalar::log_fallback_once(calls, "postgres", reason, detail);
}

/// Count and log the one demotion of a statement's read.
#[cfg(feature = "arrow")]
fn note_demotion(
    calls: &faucet_core::CallContext,
    demotion: Option<faucet_core::columnar::scalar::Demotion>,
) {
    if let Some(d) = demotion {
        calls.scalar_fallback(d.reason.as_str());
        tracing::info!(
            row = d.row,
            column = %d.column,
            reason = d.reason.as_str(),
            "PostgreSQL columnar read demoted to rows for the rest of the statement"
        );
    }
}

impl PostgresSource {
    /// Create a new PostgreSQL source. Establishes a connection pool.
    pub async fn new(config: PostgresSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        faucet_core::ensure_crypto_provider();

        let opts = connect_options(&config.connection_url)?;
        let pool = PgPoolOptions::new()
            .max_connections(config.max_connections)
            .connect_with(opts)
            .await
            // Connect-time, so `Config` is deliberate and stays: this runs in
            // `new()` at registry-build time, before any data moves, which is
            // what lets `faucet validate` / `doctor` surface an unreachable or
            // misconfigured destination as a configuration problem. A failure
            // *mid-query* is a different thing entirely and is reported as
            // `FaucetError::Source` (#662) — the config was fine; the database
            // went away.
            .map_err(|e| FaucetError::Config(format!("PostgreSQL connection failed: {e}")))?;

        // A build without `arrow` cannot read columns: say so once instead of
        // silently reading rows (the other SQL sources do the same).
        #[cfg(not(feature = "arrow"))]
        if config.columnar {
            tracing::warn!(
                connector = "postgres",
                "columnar: true is ignored: this build has no `arrow` feature, so the read is on rows"
            );
        }

        Ok(Self {
            config,
            pool,
            applied_shard: Mutex::new(None),
            json_warned: Mutex::new(Default::default()),
            decimal_columns: Mutex::new(Default::default()),
            time_columns: Mutex::new(Default::default()),
            start_bookmark: Mutex::new(None),
            described: Mutex::new(None),
            calls: CallSlot::new(CallContext::new().without_timeout()),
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
        self.demote_after_rows = Some((rows, faucet_core::columnar::scalar::Reason::CellSurprise));
        self
    }

    /// Like [`Self::demote_scalar_read_after_rows`], but demotes at the row
    /// boundary with the reason a statement whose columns changed under the
    /// plan has (`backend`). For tests; never set in production.
    #[doc(hidden)]
    #[cfg(feature = "arrow")]
    #[must_use]
    pub fn demote_scalar_read_as_backend_after_rows(mut self, rows: usize) -> Self {
        self.demote_after_rows = Some((rows, faucet_core::columnar::scalar::Reason::Backend));
        self
    }

    /// Run one server read as a backend call named `op`.
    async fn read<T>(
        &self,
        op: &'static str,
        fut: impl std::future::Future<Output = Result<T, sqlx::Error>>,
    ) -> Result<Result<T, sqlx::Error>, FaucetError> {
        self.calls
            .call_once(op, bounded(self.config.read_timeout_secs, fut))
            .await
    }

    /// The cursor column and starting position of an incremental read.
    fn incremental_start(&self) -> Result<Option<(String, CursorBookmark)>, FaucetError> {
        let PostgresReplication::Incremental {
            column,
            initial_value,
        } = &self.config.replication
        else {
            return Ok(None);
        };
        let stored = self
            .start_bookmark
            .lock()
            .expect("start_bookmark mutex poisoned")
            .clone();
        let start = match stored {
            Some(v) => CursorBookmark::from_state(v)?,
            None => CursorBookmark::initial(initial_value.clone()),
        };
        Ok(Some((column.clone(), start)))
    }

    /// The incremental query before ordering: the configured query with its
    /// context and `${bookmark}` bound, sharded, then filtered to
    /// `column >= start`. Returns the SQL and the bind values that follow the
    /// configured params.
    async fn incremental_base(
        &self,
        context: &std::collections::HashMap<String, Value>,
        column: &str,
        start: &Value,
        sharded: bool,
    ) -> Result<(String, Vec<Value>), FaucetError> {
        let probe = resolve_query_text(
            &faucet_core::util::sql_scan::replace_code_token(
                &self.config.query,
                BOOKMARK_TOKEN,
                faucet_core::util::sql_scan::Lex::Postgres,
                |_| "NULL".to_string(),
            )
            .0,
            self.config.params.len(),
            context,
        )
        .0;
        let described = self.describe(&probe).await?.map_err(|e| {
            FaucetError::Source(format!(
                "postgres: could not describe the incremental query: {e}"
            ))
        })?;
        let type_name = described
            .iter()
            .find(|c| c.name == column)
            .map(|c| c.type_name.clone())
            .ok_or_else(|| {
                FaucetError::Config(format!(
                    "postgres: incremental replication `column` {column:?} is not a column of \
                     the query's output"
                ))
            })?;
        let cast = CursorCast::from_type(&type_name)?;
        let (query, mut binds) = bind_bookmark_as(&self.config, context, start, &cast);
        let index = self.config.params.len() + binds.len() + 1;
        binds.push(cast.bind(start));
        Ok((
            cursor_filter_as(&self.shard_wrap_if(query, sharded), column, index, &cast),
            binds,
        ))
    }

    /// The final SQL and bind values for a fetch, and the cursor tracker of
    /// an incremental read.
    async fn plan_fetch(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<(String, Vec<Value>, Option<CursorTracker>), FaucetError> {
        match self.incremental_start()? {
            None => {
                let (query, binds) = resolve_query(&self.config, context);
                Ok((self.typed_query(self.shard_wrap(query)).await, binds, None))
            }
            Some((column, start)) => {
                let (base, binds) = self
                    .incremental_base(context, &column, &start.value, true)
                    .await?;
                let query = cursor_order(&self.typed_query(base).await, &column);
                Ok((query, binds, Some(CursorTracker::new(column, start))))
            }
        }
    }

    fn read_pages<'a>(
        &'a self,
        context: &'a std::collections::HashMap<String, Value>,
        scalar_batches: bool,
    ) -> faucet_core::forward::__forward::Pages<'a, ReadPage> {
        let batch_size = self.config.batch_size;

        Box::pin(async_stream::try_stream! {
            let (query_str, bind_values, mut tracker) = self.plan_fetch(context).await?;
            let cursor_column = match &self.config.replication {
                PostgresReplication::Incremental { column, .. } => Some(column.as_str()),
                _ => None,
            };
            let query = bind_params(
                sqlx::query(&query_str),
                &self.config.params,
                &bind_values,
            )?;

            let calls = self.calls.get();
            calls.record("query");
            let steps = calls.clone().with_roundtrip_metering(false);
            let mut rows = query.fetch(&self.pool);
            let chunk = if batch_size == 0 { usize::MAX } else { batch_size };
            let initial_capacity = if batch_size == 0 { 1024 } else { batch_size };
            let mut buffer: Vec<Value> = Vec::with_capacity(if scalar_batches { 0 } else { initial_capacity });
            let mut total = 0usize;
            let json = self.json_context();
            let mut plan = None;
            #[cfg(feature = "arrow")]
            let mut scalar: Option<(faucet_core::columnar::scalar::ScalarPager, crate::plan::DecodePlan)> = None;
            #[cfg(feature = "arrow")]
            let mut decide_format = scalar_batches && tracker.is_none();
            #[cfg(feature = "arrow")]
            let mut fed_rows = 0usize;
            #[cfg(not(feature = "arrow"))]
            let _ = scalar_batches;

            // One buffered row per step: a ready row skips the call wrapper; a
            // pending read still gets the full timeout, deadline and cancel.
            while let Some(row) = faucet_core::io::ready_first(
                &steps,
                "query",
                bounded_read(self.config.read_timeout_secs, rows.try_next()),
            )
            .await?
            {
                #[cfg(feature = "arrow")]
                {
                    if decide_format {
                        decide_format = false;
                        let candidate = crate::plan::DecodePlan::for_row(&row, &json)?;
                        match crate::columnar::start(&candidate, batch_size) {
                            crate::columnar::Start::Scalar(pager) => scalar = Some((pager, candidate)),
                            crate::columnar::Start::Rows(reason) => {
                                note_fallback(&calls, reason, "the statement has a column with no exact scalar kind");
                            }
                        }
                    }
                    if let Some((pager, scalar_plan)) = scalar.as_mut() {
                        if let Some((_, reason)) = self
                            .demote_after_rows
                            .filter(|(after, _)| pager.is_scalar() && *after == fed_rows)
                        {
                            let demotion = pager.demote_at_row_boundary(reason)?;
                            note_demotion(&calls, demotion);
                        }
                        fed_rows += 1;
                        if pager.is_scalar() && !scalar_plan.matches(&row) {
                            // The statement's columns changed under the plan:
                            // read the rest as rows, as the row path re-plans.
                            let demotion = pager.demote_at_row_boundary(
                                faucet_core::columnar::scalar::Reason::Backend,
                            )?;
                            note_demotion(&calls, demotion);
                        }
                        let page = if pager.is_scalar() {
                            let demotion = crate::columnar::feed_row(pager, scalar_plan, &row, &json)?;
                            note_demotion(&calls, demotion);
                            pager.end_row()?
                        } else {
                            let record = decode_row(&mut plan, &row, &json)?;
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
                }
                let record = decode_row(&mut plan, &row, &json)?;
                if let Some(column) = cursor_column
                    && record.get(column).is_some_and(Value::is_null)
                {
                    let raw = row.try_get_raw(column).map_err(|e| {
                        FaucetError::Source(format!("postgres: reading incremental cursor {column:?}: {e}"))
                    })?;
                    if !raw.is_null() && matches!(raw.type_info().name(), "FLOAT4" | "FLOAT8") {
                        return Err(FaucetError::Source(format!(
                            "postgres: incremental cursor column {column:?} contains a non-finite float"
                        )))?;
                    }
                }
                if let Some(t) = tracker.as_mut() {
                    t.resolve_column(&record)?;
                }
                if tracker.as_mut().is_none_or(|t| t.admit(&record)) {
                    buffer.push(record);
                }
                if buffer.len() >= chunk {
                    let page = std::mem::replace(&mut buffer, Vec::with_capacity(initial_capacity));
                    total += page.len();
                    let bookmark = tracker.as_ref().map(|t| t.bookmark().to_value());
                    yield ReadPage::Rows(StreamPage { records: page, bookmark });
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
                    "PostgreSQL incremental read: rows without a cursor value were emitted \
                     without moving the bookmark"
                );
            }

            tracing::info!(
                rows = total,
                batch_size,
                query = %self.config.query,
                "PostgreSQL source stream complete",
            );
        })
    }

    /// Every page of an incremental read, and its last bookmark.
    async fn collect_incremental(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        use faucet_core::Source as _;
        use futures::StreamExt as _;
        let mut pages = self.stream_pages(context, 0);
        let mut records = Vec::new();
        let mut bookmark = None;
        while let Some(page) = pages.next().await {
            let page = page?;
            records.extend(page.records);
            bookmark = page.bookmark.or(bookmark);
        }
        Ok((records, bookmark))
    }

    /// `query` wrapped by [`text_cast_query`] for the columns the decoder
    /// has no exact mapping for. A query the server cannot describe is
    /// returned unchanged, so its own error surfaces when it runs.
    pub(crate) async fn typed_query(&self, query: String) -> String {
        match self.describe(&query).await {
            Ok(Ok(described)) => {
                let columns: Vec<(String, String)> = described
                    .iter()
                    .map(|c| (c.name.clone(), c.type_name.clone()))
                    .collect();
                *self.decimal_columns.lock().expect("decimal columns") = columns
                    .iter()
                    .filter(|(_, t)| is_decimal_type(t))
                    .map(|(n, _)| n.clone())
                    .collect();
                *self.time_columns.lock().expect("time columns") = columns
                    .iter()
                    .filter(|(_, t)| t.eq_ignore_ascii_case("TIME"))
                    .map(|(n, _)| n.clone())
                    .collect();
                text_cast_query(&query, &columns).unwrap_or(query)
            }
            _ => query,
        }
    }

    /// Describe `query` (one `describe` round trip), reusing the last result
    /// for the same text.
    async fn describe(
        &self,
        query: &str,
    ) -> Result<Result<Vec<DescribedColumn>, sqlx::Error>, FaucetError> {
        use sqlx::Executor;
        if let Some((q, cols)) = &*self.described.lock().expect("described mutex")
            && q == query
        {
            return Ok(Ok(cols.clone()));
        }
        let described = match self.read("describe", (&self.pool).describe(query)).await? {
            Ok(d) => d,
            Err(e) => return Ok(Err(e)),
        };
        let cols: Vec<DescribedColumn> = described
            .columns()
            .iter()
            .enumerate()
            .map(|(i, c)| DescribedColumn {
                name: c.name().to_string(),
                type_name: c.type_info().name().to_string(),
                nullable: described.nullable(i) != Some(false),
                relation: c
                    .relation_id()
                    .zip(c.relation_attribute_no())
                    .map(|(r, a)| (r.0, a)),
            })
            .collect();
        *self.described.lock().expect("described mutex") = Some((query.to_string(), cols.clone()));
        Ok(Ok(cols))
    }

    /// The `(precision, scale)` of each `NUMERIC` column read straight from a
    /// table column, from `pg_attribute.atttypmod` (one more `describe` round
    /// trip, only when such a column exists).
    async fn numeric_precision(
        &self,
        cols: &[DescribedColumn],
    ) -> Result<std::collections::HashMap<(u32, i16), (u32, u32)>, FaucetError> {
        let wanted: Vec<(u32, i16)> = cols
            .iter()
            .filter(|c| c.type_name.eq_ignore_ascii_case("NUMERIC"))
            .filter_map(|c| c.relation)
            .collect();
        if wanted.is_empty() {
            return Ok(Default::default());
        }
        let rels: Vec<i64> = wanted.iter().map(|(r, _)| i64::from(*r)).collect();
        let atts: Vec<i32> = wanted.iter().map(|(_, a)| i32::from(*a)).collect();
        let rows: Vec<(i64, i32, i32)> = self
            .read(
                "describe",
                sqlx::query_as(
                    "SELECT a.attrelid::int8, a.attnum::int4, a.atttypmod FROM pg_attribute a \
                     JOIN unnest($1::int8[], $2::int4[]) AS w(rel, att) \
                     ON a.attrelid = w.rel::oid AND a.attnum = w.att",
                )
                .bind(rels)
                .bind(atts)
                .fetch_all(&self.pool),
            )
            .await?
            .map_err(|e| FaucetError::Source(format!("postgres: numeric precision lookup: {e}")))?;
        Ok(rows
            .into_iter()
            .filter_map(|(rel, att, typmod)| {
                numeric_typmod(typmod).map(|ps| ((rel as u32, att as i16), ps))
            })
            .collect())
    }

    /// The statement [`plan_fetch`](Self::plan_fetch) describes first.
    fn declared_statement(&self, context: &std::collections::HashMap<String, Value>) -> String {
        match &self.config.replication {
            PostgresReplication::Full => self.shard_wrap(resolve_query(&self.config, context).0),
            PostgresReplication::Incremental { .. } => {
                resolve_query_text(
                    &faucet_core::util::sql_scan::replace_code_token(
                        &self.config.query,
                        BOOKMARK_TOKEN,
                        faucet_core::util::sql_scan::Lex::Postgres,
                        |_| "NULL".to_string(),
                    )
                    .0,
                    self.config.params.len(),
                    context,
                )
                .0
            }
        }
    }

    pub(crate) fn json_context(&self) -> JsonContext<'_> {
        JsonContext {
            mode: self.config.json_big_numbers,
            warned: &self.json_warned,
            decimal: self
                .decimal_columns
                .lock()
                .expect("decimal columns")
                .clone(),
            time: self.time_columns.lock().expect("time columns").clone(),
        }
    }

    fn shard_wrap_if(&self, query: String, sharded: bool) -> String {
        if sharded {
            self.shard_wrap(query)
        } else {
            query
        }
    }

    /// Apply the currently-set shard (if any) to a resolved query string.
    fn shard_wrap(&self, query: String) -> String {
        match &*self.applied_shard.lock().expect("shard mutex poisoned") {
            Some(bounds) => bounds.wrap(&for_subquery(&query), quote_ident),
            None => query,
        }
    }
}

/// One column of a described statement.
#[derive(Debug, Clone)]
struct DescribedColumn {
    name: String,
    type_name: String,
    nullable: bool,
    /// The table column it reads, as `(relation oid, attribute number)`.
    relation: Option<(u32, i16)>,
}

/// `(precision, scale)` of a `numeric(p,s)` type modifier; `None` for an
/// unconstrained `numeric` (`-1`). The scale is a signed 11-bit field (PG 15+
/// allows `numeric(5,-2)` and `numeric(3,5)`); a negative scale or one past the
/// precision has no exact declared shape here, so it gets none and the column
/// is typed from its values instead of from a wrong `Decimal`.
fn numeric_typmod(typmod: i32) -> Option<(u32, u32)> {
    if typmod < 4 {
        return None;
    }
    let t = (typmod - 4) as u32;
    let precision = (t >> 16) & 0xffff;
    let raw = t & 0x7ff;
    let scale = if raw & 0x400 != 0 {
        raw as i32 - 0x800
    } else {
        raw as i32
    };
    u32::try_from(scale)
        .ok()
        .filter(|s| *s <= precision)
        .map(|s| (precision, s))
}

/// The logical type of a described column as this source renders it (#955):
/// every type the decoder does not map exactly is read as text.
fn declared_type(type_name: &str, precision: Option<(u32, u32)>) -> faucet_core::LogicalType {
    use faucet_core::LogicalType as L;
    let native = NATIVE_TYPES
        .iter()
        .any(|n| n.eq_ignore_ascii_case(type_name));
    match type_name.to_ascii_uppercase().as_str() {
        "NUMERIC" => L::Decimal {
            precision: precision.map(|p| p.0),
            scale: precision.map(|p| p.1),
        },
        "MONEY" => L::Decimal {
            precision: None,
            scale: None,
        },
        "TIME" => L::Time,
        _ if native => L::from_sql_type(type_name, None, None).unwrap_or(L::String),
        _ => L::String,
    }
}

/// Postgres types the decoder maps exactly. Every other column is read through
/// its text form (#789 SQL-12): arrays, enums, `interval`, `inet`, `money`,
/// ranges, `timetz`, `xml`, `hstore` all decoded to `null` before. `NUMERIC`
/// and `TIME` are read as text too, so `NaN` / `Infinity` and `24:00:00`
/// survive.
const NATIVE_TYPES: &[&str] = &[
    "BOOL",
    "INT2",
    "INT4",
    "INT8",
    "FLOAT4",
    "FLOAT8",
    "TEXT",
    "VARCHAR",
    "BPCHAR",
    "NAME",
    "\"CHAR\"",
    "CHAR",
    "JSON",
    "JSONB",
    "TIMESTAMPTZ",
    "TIMESTAMP",
    "DATE",
    "UUID",
    "BYTEA",
];

/// Wrap `query` so every column outside [`NATIVE_TYPES`] is read as text,
/// keeping column names and order. `None` when nothing needs a cast, or when
/// duplicate column names make the columns unaddressable from the wrapper.
fn text_cast_query(query: &str, columns: &[(String, String)]) -> Option<String> {
    let needs_cast = |t: &str| !NATIVE_TYPES.iter().any(|n| n.eq_ignore_ascii_case(t));
    if !columns.iter().any(|(_, t)| needs_cast(t)) {
        return None;
    }
    let mut seen = std::collections::HashSet::new();
    if !columns.iter().all(|(n, _)| seen.insert(n.as_str())) {
        return None;
    }
    // A trailing `;` or `--` comment is legal at top level but not inside the
    // wrapper's parentheses, and a data-modifying `WITH` is legal only at top
    // level (#862 M-066).
    if is_data_modifying_with(query) {
        return None;
    }
    let query = for_subquery(query);
    let select: Vec<String> = columns
        .iter()
        .map(|(n, t)| {
            let q = quote_ident(n);
            // `format('%s', …)` renders through the type's output function —
            // the same text postgres-cdc emits (`::text` adds a netmask to
            // `inet`, for one) — and the guard keeps NULL a NULL.
            if t.eq_ignore_ascii_case("MONEY") {
                // `money` prints in the server's locale (`$1,234.50`); its
                // `numeric` cast is the exact amount (#885).
                format!(
                    "CASE WHEN q.{q} IS NULL THEN NULL ELSE format('%s', q.{q}::numeric) END AS {q}"
                )
            } else if needs_cast(t) {
                format!("CASE WHEN q.{q} IS NULL THEN NULL ELSE format('%s', q.{q}) END AS {q}")
            } else {
                format!("q.{q}")
            }
        })
        .collect();
    Some(format!("SELECT {} FROM ({query}) AS q", select.join(", ")))
}

/// A significant token of a SQL text: a word or one punctuation character,
/// with string literals, quoted identifiers and comments skipped.
#[derive(Debug, Clone, Copy, PartialEq)]
enum SqlToken<'a> {
    Word(&'a str),
    Punct(char),
}

/// The significant tokens of `sql` with each one's end offset. Literals
/// (`'…'`, `E'…'`, `$tag$…$tag$`) and quoted identifiers count as one opaque
/// word; `--` and (nested) `/* */` comments are skipped.
fn sql_tokens(sql: &str) -> Vec<(SqlToken<'_>, usize)> {
    let b = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c == b'-' && b.get(i + 1) == Some(&b'-') {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
        } else if c == b'/' && b.get(i + 1) == Some(&b'*') {
            let mut depth = 0usize;
            while i < b.len() {
                if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
        } else if c == b'\'' || c == b'"' {
            let start = i;
            let backslash = c == b'\''
                && i > 0
                && matches!(b[i - 1], b'e' | b'E')
                && (i < 2 || !(b[i - 2].is_ascii_alphanumeric() || b[i - 2] == b'_'));
            i += 1;
            while i < b.len() {
                if backslash && b[i] == b'\\' {
                    i += 2;
                } else if b[i] == c {
                    if b.get(i + 1) == Some(&c) {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            let end = i.min(b.len());
            out.push((SqlToken::Word(&sql[start..end]), end));
        } else if c == b'$'
            && let Some(len) = sql[i + 1..]
                .find('$')
                .filter(|&n| {
                    sql[i + 1..i + 1 + n]
                        .bytes()
                        .all(|t| t.is_ascii_alphanumeric() || t == b'_')
                })
                .filter(|&n| n == 0 || !b[i + 1].is_ascii_digit())
        {
            let tag = &sql[i..i + len + 2];
            let start = i;
            let body = i + tag.len();
            i = sql[body..]
                .find(tag)
                .map_or(b.len(), |n| body + n + tag.len());
            out.push((SqlToken::Word(&sql[start..i]), i));
        } else if c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80 {
            let start = i;
            while i < b.len()
                && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] >= 0x80 || b[i] == b'$')
            {
                i += 1;
            }
            out.push((SqlToken::Word(&sql[start..i]), i));
        } else {
            let ch = sql[i..].chars().next().unwrap_or(' ');
            i += ch.len_utf8();
            out.push((SqlToken::Punct(ch), i));
        }
    }
    out
}

/// `query` made safe to nest inside `( … )`: it is cut after its last
/// significant token, so a trailing `;` and any comment around it are gone —
/// both are legal at top level, a syntax error once wrapped (#862 M-066).
fn for_subquery(query: &str) -> String {
    let end = sql_tokens(query)
        .iter()
        .rev()
        .find(|(t, _)| *t != SqlToken::Punct(';'))
        .map_or(0, |(_, end)| *end);
    format!("{}\n", &query[..end])
}

/// Whether `query` is a `WITH` whose CTEs (or main statement) modify data
/// (`DELETE` / `INSERT` / `UPDATE` / `MERGE`), which Postgres accepts only at
/// top level. A keyword counts only where a statement starts — right after a
/// parenthesis — never inside a literal, quoted identifier or comment.
fn is_data_modifying_with(query: &str) -> bool {
    let tokens = sql_tokens(query);
    if !matches!(tokens.first(), Some((SqlToken::Word(w), _)) if w.eq_ignore_ascii_case("WITH")) {
        return false;
    }
    tokens.windows(2).any(|pair| {
        matches!(pair[0].0, SqlToken::Punct('(' | ')'))
            && matches!(pair[1].0, SqlToken::Word(w)
                if ["DELETE", "INSERT", "UPDATE", "MERGE"].iter().any(|k| w.eq_ignore_ascii_case(k)))
    })
}

/// Whether a column of type `t` holds an exact decimal.
fn is_decimal_type(t: &str) -> bool {
    t.eq_ignore_ascii_case("NUMERIC") || t.eq_ignore_ascii_case("MONEY")
}

/// `"infinity"` / `"-infinity"` for Postgres's date / timestamp sentinels
/// (`i32::MAX` / `i32::MIN` days, `i64::MAX` / `i64::MIN` microseconds).
fn temporal_infinity(raw: &sqlx::postgres::PgValueRef<'_>) -> Option<Value> {
    use sqlx::{TypeInfo as _, ValueRef as _};
    if raw.is_null() {
        return None;
    }
    let date = match raw.type_info().name().to_ascii_uppercase().as_str() {
        "DATE" => true,
        "TIMESTAMP" | "TIMESTAMPTZ" => false,
        _ => return None,
    };
    infinity_sentinel(raw, date)
}

/// [`temporal_infinity`] for a cell already known to be a `date` (`date`) or
/// a timestamp.
pub(crate) fn infinity_sentinel(raw: &sqlx::postgres::PgValueRef<'_>, date: bool) -> Option<Value> {
    let bytes = raw.as_bytes().ok()?;
    let positive = match raw.format() {
        sqlx::postgres::PgValueFormat::Text => match bytes {
            b"infinity" => true,
            b"-infinity" => false,
            _ => return None,
        },
        _ if date => match i32::from_be_bytes(bytes.try_into().ok()?) {
            i32::MAX => true,
            i32::MIN => false,
            _ => return None,
        },
        _ => match i64::from_be_bytes(bytes.try_into().ok()?) {
            i64::MAX => true,
            i64::MIN => false,
            _ => return None,
        },
    };
    Some(Value::String(
        if positive { "infinity" } else { "-infinity" }.into(),
    ))
}

/// A JSON / JSONB column read exactly: every number is checked on the
/// column's text, and one a JSON value cannot hold exactly is refused or kept
/// as an exact string per `json_big_numbers` (#789 SQL-49).
pub(crate) fn json_text_to_value(
    text: &str,
    column: &str,
    mode: faucet_core::JsonBigNumbers,
    warned: &Mutex<std::collections::HashSet<String>>,
) -> Result<Value, FaucetError> {
    use faucet_core::json_numbers::JsonNumberError;
    match faucet_core::parse_json_exact(text, mode) {
        Ok((value, inexact)) => {
            if !inexact.is_empty()
                && warned
                    .lock()
                    .expect("json warning mutex poisoned")
                    .insert(column.to_string())
            {
                tracing::warn!(
                    column,
                    "PostgreSQL column holds JSON numbers a 64-bit float cannot represent \
                     exactly; emitting them as strings (json_big_numbers: string)"
                );
            }
            Ok(value)
        }
        Err(JsonNumberError::Inexact(found)) => Err(FaucetError::Source(format!(
            "PostgreSQL column {column} holds a JSON number a 64-bit float cannot represent \
             exactly ({}); set `json_big_numbers: string` to emit such numbers as exact \
             strings, or cast the column in the query",
            found[0].preview()
        ))),
        Err(JsonNumberError::Invalid(e)) => Err(FaucetError::Source(format!(
            "PostgreSQL column {column} holds invalid JSON: {e}"
        ))),
    }
}

/// The text of a `json` / `jsonb` cell (`None` for other types or NULL).
fn pg_json_text<'r>(raw: &sqlx::postgres::PgValueRef<'r>) -> Option<&'r str> {
    use sqlx::{TypeInfo as _, ValueRef as _};
    if raw.is_null() {
        return None;
    }
    let jsonb = match raw.type_info().name().to_ascii_uppercase().as_str() {
        "JSON" => false,
        "JSONB" => true,
        _ => return None,
    };
    json_cell_text(raw, jsonb)
}

/// The text of a non-NULL `json` (or, with `jsonb`, `jsonb`) cell.
pub(crate) fn json_cell_text<'r>(
    raw: &sqlx::postgres::PgValueRef<'r>,
    jsonb: bool,
) -> Option<&'r str> {
    let bytes = raw.as_bytes().ok()?;
    // Binary JSONB carries a one-byte format version before the text.
    let bytes = if jsonb && raw.format() == sqlx::postgres::PgValueFormat::Binary {
        bytes.get(1..)?
    } else {
        bytes
    };
    std::str::from_utf8(bytes).ok()
}

/// Convert a raw sqlx column value to a `serde_json::Value`.
///
/// Tries the native decodes in turn; a non-NULL cell none of them can decode
/// is an error rather than a silent `null`.
pub(crate) fn pg_value_to_json(
    row: &sqlx::postgres::PgRow,
    idx: usize,
    col_name: &str,
    json: &JsonContext<'_>,
) -> Result<Value, FaucetError> {
    if let Ok(raw) = row.try_get_raw(idx)
        && let Some(text) = pg_json_text(&raw)
    {
        return json_text_to_value(text, col_name, json.mode, json.warned);
    }

    // Try common scalar types
    if let Ok(v) = row.try_get::<String, _>(idx) {
        if json.decimal.contains(col_name) {
            return faucet_core::fidelity::decimal_text(&v)
                .map_err(|e| FaucetError::Source(format!("PostgreSQL column {col_name}: {e}")));
        }
        if json.time.contains(col_name) {
            return Ok(time_text(v));
        }
        return Ok(Value::String(v));
    }
    if let Ok(v) = row.try_get::<i64, _>(idx) {
        return Ok(Value::Number(v.into()));
    }
    if let Ok(v) = row.try_get::<i32, _>(idx) {
        return Ok(Value::Number(v.into()));
    }
    if let Ok(v) = row.try_get::<i16, _>(idx) {
        return Ok(Value::Number(v.into()));
    }
    if let Ok(v) = row.try_get::<f64, _>(idx) {
        return Ok(faucet_core::fidelity::float64(v));
    }
    if let Ok(v) = row.try_get::<f32, _>(idx) {
        return Ok(faucet_core::fidelity::float32(v));
    }
    if let Ok(v) = row.try_get::<bool, _>(idx) {
        return Ok(Value::Bool(v));
    }

    // `infinity` / `-infinity` dates and timestamps would overflow chrono
    // (a panic inside sqlx's decode), so the sentinels are read first.
    if let Ok(raw) = row.try_get_raw(idx)
        && let Some(v) = temporal_infinity(&raw)
    {
        return Ok(v);
    }

    // Richer types that would otherwise silently decode to Null (#78/#43).
    // Timestamps → RFC3339 / ISO-8601 strings.
    if let Ok(v) = row.try_get::<sqlx::types::chrono::DateTime<sqlx::types::chrono::Utc>, _>(idx) {
        return Ok(faucet_core::fidelity::timestamp(&v, TimePrecision::Micros));
    }
    if let Ok(v) = row.try_get::<sqlx::types::chrono::NaiveDateTime, _>(idx) {
        return Ok(faucet_core::fidelity::timestamp_naive(
            &v,
            TimePrecision::Micros,
        ));
    }
    if let Ok(v) = row.try_get::<sqlx::types::chrono::NaiveDate, _>(idx) {
        return Ok(Value::String(v.to_string()));
    }
    if let Ok(v) = row.try_get::<sqlx::types::chrono::NaiveTime, _>(idx) {
        return Ok(faucet_core::fidelity::time(&v, TimePrecision::Micros));
    }
    // UUID → canonical hyphenated string.
    if let Ok(v) = row.try_get::<sqlx::types::Uuid, _>(idx) {
        return Ok(Value::String(v.to_string()));
    }
    // NUMERIC / DECIMAL (read natively when the text cast could not wrap the
    // query) → its exact digits at the declared scale.
    if let Ok(raw) = row.try_get_raw(idx)
        && raw.type_info().name().eq_ignore_ascii_case("NUMERIC")
        && raw.format() == sqlx::postgres::PgValueFormat::Binary
        && let Some(v) = raw
            .as_bytes()
            .ok()
            .and_then(faucet_core::fidelity::decimal_from_pg_numeric)
    {
        return Ok(v);
    }
    if let Ok(v) = row.try_get::<sqlx::types::BigDecimal, _>(idx) {
        return Ok(Value::String(v.to_plain_string()));
    }
    // BYTEA → base64 (so binary survives the JSON round-trip).
    if let Ok(v) = row.try_get::<Vec<u8>, _>(idx) {
        use base64::Engine as _;
        return Ok(Value::String(
            base64::engine::general_purpose::STANDARD.encode(v),
        ));
    }

    match row.try_get_raw(idx) {
        Ok(raw) if raw.is_null() => Ok(Value::Null),
        Ok(raw) => Err(FaucetError::Source(format!(
            "PostgreSQL column {col_name} has type {} which the source cannot decode; \
             cast it to text in the query",
            raw.type_info().name()
        ))),
        Err(e) => Err(FaucetError::Source(format!(
            "PostgreSQL column {col_name} read failed: {e}"
        ))),
    }
}

/// Await a server read, failing it after `secs` seconds (`0` = no limit), so a
/// peer that vanished without closing the connection cannot hang the run.
async fn bounded_read<T>(
    secs: u64,
    fut: impl std::future::Future<Output = Result<T, sqlx::Error>>,
) -> Result<T, FaucetError> {
    bounded(secs, fut)
        .await?
        .map_err(|e| FaucetError::Source(format!("PostgreSQL query failed: {e}")))
}

/// Like [`bounded_read`], but hands the server's own error back to the caller
/// so it can word it.
async fn bounded<T>(
    secs: u64,
    fut: impl std::future::Future<Output = Result<T, sqlx::Error>>,
) -> Result<Result<T, sqlx::Error>, FaucetError> {
    if secs == 0 {
        return Ok(fut.await);
    }
    tokio::time::timeout(std::time::Duration::from_secs(secs), fut)
        .await
        .map_err(|_| {
            FaucetError::Source(format!(
                "PostgreSQL read timed out after {secs}s waiting for the server (read_timeout_secs)"
            ))
        })
}

/// Build the effective SQL query and ordered context-bind values for a given
/// parent context. Returns the literal query when there is no context.
fn resolve_query(
    config: &PostgresSourceConfig,
    context: &std::collections::HashMap<String, Value>,
) -> (String, Vec<Value>) {
    resolve_query_text(&config.query, config.params.len(), context)
}

fn resolve_query_text(
    query: &str,
    params: usize,
    context: &std::collections::HashMap<String, Value>,
) -> (String, Vec<Value>) {
    if context.is_empty() {
        (query.to_string(), Vec::new())
    } else {
        faucet_core::util::substitute_context_bind_params(query, context, params + 1, |i| {
            format!("${i}")
        })
    }
}

/// Context key the bookmark binds through, so its markers number in order
/// with the context's.
const BOOKMARK_KEY: &str = "__faucet_bookmark";

/// How a cursor bookmark is bound and compared, by the cursor column's type.
/// The stored bookmark spelling is unchanged (R362, R364): `bytea` cursors
/// are base64 text and `json` / `jsonb` cursors the decoded JSON value, so the
/// comparison must decode them rather than cast their text.
#[derive(Debug, Clone, PartialEq)]
enum CursorCast {
    /// `CAST(<bind> AS <type>)`.
    Plain(String),
    /// `decode(<bind>, 'base64')`: the bookmark is the base64 text the read
    /// emitted, which a `CAST(… AS bytea)` would take for escape-format text.
    Bytea,
    /// `CAST(<bind> AS jsonb)` over the bookmark's JSON text, so a string
    /// cursor `"1"` stays a string instead of becoming the number `1`.
    Jsonb,
}

impl CursorCast {
    fn from_type(name: &str) -> Result<Self, FaucetError> {
        Ok(match name.to_ascii_uppercase().as_str() {
            "BYTEA" => Self::Bytea,
            "JSON" | "JSONB" => Self::Jsonb,
            _ => Self::Plain(cast_type(name)?),
        })
    }

    /// The comparison operand for bind placeholder `bind`.
    fn expr(&self, bind: &str) -> String {
        match self {
            Self::Plain(cast) => format!("CAST({bind} AS {cast})"),
            Self::Bytea => format!("decode({bind}, 'base64')"),
            Self::Jsonb => format!("CAST({bind} AS jsonb)"),
        }
    }

    /// The value to bind for the stored bookmark `value`.
    fn bind(&self, value: &Value) -> Value {
        match self {
            Self::Jsonb => Value::String(value.to_string()),
            _ => value.clone(),
        }
    }
}

/// The configured query with its context and `${bookmark}` tokens bound
/// (each token as `CAST($n AS cast)`), and the bind values in marker order.
#[cfg(test)]
fn bind_bookmark(
    config: &PostgresSourceConfig,
    context: &std::collections::HashMap<String, Value>,
    start: &Value,
    cast: &str,
) -> (String, Vec<Value>) {
    bind_bookmark_as(config, context, start, &CursorCast::Plain(cast.to_string()))
}

fn bind_bookmark_as(
    config: &PostgresSourceConfig,
    context: &std::collections::HashMap<String, Value>,
    start: &Value,
    cast: &CursorCast,
) -> (String, Vec<Value>) {
    let mut context = context.clone();
    context.insert(BOOKMARK_KEY.into(), cast.bind(start));
    // Only where the token is code: inside a literal or comment it would
    // consume a bind index for a placeholder the query never uses (R157).
    let (query, _) = faucet_core::util::sql_scan::replace_code_token(
        &config.query,
        BOOKMARK_TOKEN,
        faucet_core::util::sql_scan::Lex::Postgres,
        |_| cast.expr(&format!("{{{BOOKMARK_KEY}}}")),
    );
    resolve_query_text(&query, config.params.len(), &context)
}

/// `inner` filtered to `column >= $index`; the outer relation is `q`, so the
/// text-cast wrapper and [`cursor_order`] address the same native column.
#[cfg(test)]
fn cursor_filter(inner: &str, column: &str, index: usize, cast: &str) -> String {
    cursor_filter_as(inner, column, index, &CursorCast::Plain(cast.to_string()))
}

fn cursor_filter_as(inner: &str, column: &str, index: usize, cast: &CursorCast) -> String {
    format!(
        "SELECT * FROM ({inner}) AS q WHERE q.{c} >= {bound}",
        inner = for_subquery(inner),
        c = quote_ident(column),
        bound = cast.expr(&format!("${index}"))
    )
}

fn cursor_order(query: &str, column: &str) -> String {
    format!("{query} ORDER BY q.{}", quote_ident(column))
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
            "postgres: the incremental cursor column has type {name:?}, which cannot be \
             compared to a bookmark; cast it in the query"
        )))
    }
}

/// The derived state key: `postgres:<host>:<fingerprint of URL and query>`.
fn default_state_key(config: &PostgresSourceConfig) -> String {
    let redacted = faucet_core::redact_uri_credentials(&config.connection_url);
    let host: String = url_host(&config.connection_url)
        .unwrap_or("postgres")
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let fingerprint = faucet_core::shard::shard_hash(&format!("{redacted}\n{}", config.query));
    format!("postgres:{host}:{fingerprint:016x}")
}

/// The host of a `scheme://[user[:pass]@]host[:port]/…` URL.
fn url_host(url: &str) -> Option<&str> {
    let rest = url.split_once("://")?.1;
    let authority = rest.split(['/', '?']).next()?;
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let host = host.split(':').next()?;
    (!host.is_empty()).then_some(host)
}

/// How a numeric bind value should be bound onto a sqlx query.
///
/// Classifying *before* binding keeps the integer/float decision in one pure,
/// unit-testable place and — critically — binds any integer in
/// `[i64::MIN, i64::MAX]` as an exact `i64` rather than an `f64`. Binding an
/// integer above `2^53` as `f64` silently rounds it (audit F38), so a large
/// 64-bit id threaded into `WHERE id = $1` would compare against the *wrong*
/// value and return wrong rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NumberBind {
    /// Exact `i64` — covers every integer in `[i64::MIN, i64::MAX]`.
    I64,
    /// Value above `i64::MAX`; bind the `u64` reinterpreted as `i64` (two's
    /// complement) so the bytes round-trip into an `int8`/`bigint` column.
    U64,
    /// Genuine floating-point value — bind as `f64`.
    F64,
}

/// Classify a JSON number into the bind category to use.
///
/// `is_i64()` losslessly covers `[i64::MIN, i64::MAX]` (including the
/// `(2^53, i64::MAX]` range that `f64` would round); `is_u64()` covers values
/// above `i64::MAX`; everything else is a real float.
fn classify_number(n: &serde_json::Number) -> NumberBind {
    if n.is_i64() {
        NumberBind::I64
    } else if n.is_u64() {
        NumberBind::U64
    } else {
        NumberBind::F64
    }
}

/// Apply configured params followed by context-derived bind values onto a
/// sqlx query.
fn bind_params<'q>(
    mut query: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    config_params: &'q [Value],
    bind_values: &'q [Value],
) -> Result<sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>, FaucetError> {
    // Bind the static config params and the per-context values as native
    // scalar types, in positional order ($1, $2, …). Binding a raw
    // `serde_json::Value` encodes it as `jsonb` (sqlx), which breaks comparisons
    // against typed columns — e.g. `WHERE id = $1` against an integer column
    // fails with "operator does not exist: integer = jsonb". config_params
    // previously bound the raw Value and hit exactly this (audit #146 H12).
    for (i, value) in config_params.iter().chain(bind_values).enumerate() {
        query = match value {
            Value::String(s) => query.bind(s.clone()),
            Value::Number(n) => match classify_number(n) {
                // `unwrap()` is sound: the classifier proves the predicate.
                NumberBind::I64 => query.bind(n.as_i64().unwrap()),
                // Above `i64::MAX`. Postgres has no unsigned integer type, and
                // `as i64` would *wrap* — writing a large id as a large negative
                // number, or (when this binds an incremental bookmark) comparing
                // against a negative bound and re-reading or skipping rows. The
                // original intent here was to avoid an `f64` cast's precision
                // loss, which is right; bit-reinterpretation is not the way to
                // get it. Refuse instead (#462).
                NumberBind::U64 => query.bind(faucet_core::util::u64_to_signed(
                    n.as_u64().unwrap(),
                    &format!("bind parameter ${}", i + 1),
                )?),
                NumberBind::F64 => query.bind(n.as_f64().unwrap_or(0.0)),
            },
            Value::Bool(b) => query.bind(*b),
            Value::Null => query.bind(None::<String>),
            _ => query.bind(value.to_string()),
        };
    }
    Ok(query)
}

/// One flattened `information_schema.columns` row used by [`discover`].
///
/// (schema, table, column, data_type, is_nullable, estimated_rows)
type CatalogRow = (String, String, String, String, bool, Option<i64>);

/// A table mid-accumulation while grouping catalog rows:
/// (schema, table, estimated_rows, columns).
type PendingTable = (String, String, Option<i64>, Vec<(String, Value)>);

/// Group flattened catalog rows (ordered by schema, table, ordinal position)
/// into one [`DatasetDescriptor`] per table. Pure — unit-testable without a
/// live server. `quote` is the dialect's identifier quoter.
fn descriptors_from_catalog(
    rows: Vec<CatalogRow>,
    quote: fn(&str) -> String,
) -> Vec<faucet_core::DatasetDescriptor> {
    let mut out: Vec<faucet_core::DatasetDescriptor> = Vec::new();
    let mut current: Option<PendingTable> = None;

    let flush = |cur: Option<PendingTable>, out: &mut Vec<faucet_core::DatasetDescriptor>| {
        if let Some((schema, table, est, cols)) = cur {
            let query = format!("SELECT * FROM {}.{}", quote(&schema), quote(&table));
            let mut d = faucet_core::DatasetDescriptor::new(
                format!("{schema}.{table}"),
                "table",
                serde_json::json!({ "query": query }),
            )
            .with_schema(faucet_core::columns_to_schema(cols));
            // reltuples is -1 for a never-analyzed table — no estimate.
            if let Some(n) = est
                && n >= 0
            {
                d = d.with_estimated_rows(n as u64);
            }
            out.push(d);
        }
    };

    for (schema, table, column, data_type, is_nullable, est) in rows {
        let same = current
            .as_ref()
            .is_some_and(|(s, t, _, _)| *s == schema && *t == table);
        if !same {
            flush(current.take(), &mut out);
            current = Some((schema, table, est, Vec::new()));
        }
        let mut fragment = faucet_core::sql_type_to_json_schema(&data_type);
        if is_nullable {
            fragment = faucet_core::nullable_type(fragment);
        }
        if let Some((_, _, _, cols)) = current.as_mut() {
            cols.push((column, fragment));
        }
    }
    flush(current, &mut out);
    out
}

/// Convert a single `PgRow` into a JSON object whose keys are the row's
/// column names.
/// How JSON columns are read: the `json_big_numbers` mode and the columns
/// already warned about.
pub(crate) struct JsonContext<'a> {
    pub(crate) mode: faucet_core::JsonBigNumbers,
    pub(crate) warned: &'a Mutex<std::collections::HashSet<String>>,
    pub(crate) decimal: std::collections::HashSet<String>,
    pub(crate) time: std::collections::HashSet<String>,
}

/// The cascade over a whole row: the reference [`DecodePlan`] is checked
/// against.
#[cfg(test)]
pub(crate) fn row_to_json(
    row: &sqlx::postgres::PgRow,
    json: &JsonContext<'_>,
) -> Result<Value, FaucetError> {
    let mut map = serde_json::Map::with_capacity(row.columns().len());
    for (idx, col) in row.columns().iter().enumerate() {
        if row.columns()[..idx].iter().any(|c| c.name() == col.name()) {
            return Err(duplicate_column(col.name()));
        }
    }
    for (idx, col) in row.columns().iter().enumerate() {
        map.insert(
            col.name().to_string(),
            pg_value_to_json(row, idx, col.name(), json)?,
        );
    }
    Ok(Value::Object(map))
}

/// A `time` value read as server text, with six fraction digits; text chrono
/// cannot hold (`24:00:00`) is kept as the server spells it.
pub(crate) fn time_text(text: String) -> Value {
    match sqlx::types::chrono::NaiveTime::parse_from_str(&text, "%H:%M:%S%.f") {
        Ok(t) => faucet_core::fidelity::time(&t, TimePrecision::Micros),
        Err(_) => Value::String(text),
    }
}

/// A result with two columns of the same name is refused, as the sqlite and
/// mssql sources do: a record keeps only one value per field, so the other
/// column would vanish, and a suffixed name could collide with a real column.
pub(crate) fn duplicate_column(name: &str) -> FaucetError {
    FaucetError::Source(format!(
        "PostgreSQL query returns two columns named {name:?}; alias them \
         (`SELECT a.{name} AS a_{name}, b.{name} AS b_{name} …`) so neither is lost"
    ))
}

#[async_trait]
impl faucet_core::Source for PostgresSource {
    async fn fetch_with_context(
        &self,
        context: &std::collections::HashMap<String, serde_json::Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        if !matches!(self.config.replication, PostgresReplication::Full) {
            return Ok(self.collect_incremental(context).await?.0);
        }
        let (query_str, bind_values) = resolve_query(&self.config, context);
        let query_str = self.typed_query(self.shard_wrap(query_str)).await;
        let query = bind_params(sqlx::query(&query_str), &self.config.params, &bind_values)?;

        let rows = self
            .calls
            .call_once(
                "query",
                bounded_read(self.config.read_timeout_secs, query.fetch_all(&self.pool)),
            )
            .await?;

        let json = self.json_context();
        let mut plan = None;
        let mut records = Vec::with_capacity(rows.len());
        for row in &rows {
            records.push(decode_row(&mut plan, row, &json)?);
        }
        tracing::info!(rows = records.len(), query = %self.config.query, "PostgreSQL source fetch complete");
        Ok(records)
    }

    /// Stream rows from the underlying sqlx cursor without buffering the full
    /// result set. Each emitted [`StreamPage`] holds up to
    /// [`PostgresSourceConfig::batch_size`] rows.
    ///
    /// The trait-level `batch_size` argument is ignored in favour of the
    /// config field — the config is the user-facing knob the README
    /// documents, and routing the pipeline-supplied hint through it would
    /// silently override an explicit config value.
    ///
    /// `batch_size = 0` drains the entire cursor into a single page. In
    /// `replication: incremental` mode rows arrive in cursor order and every
    /// page carries the bookmark after its last row (the final page carries
    /// one even when empty); in `full` mode no page carries a bookmark.
    fn stream_pages<'a>(
        &'a self,
        context: &'a std::collections::HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        Box::pin(self.read_pages(context, false).map(|page| match page? {
            ReadPage::Rows(page) => Ok(page),
            #[cfg(feature = "arrow")]
            ReadPage::Batch(_) => unreachable!("row read cannot emit scalar batches"),
        }))
    }

    /// `columnar: true` asks for scalar batches; the pipeline says why it does
    /// not take them when it cannot.
    fn scalar_batches_requested(&self) -> bool {
        self.config.columnar
    }

    #[cfg(feature = "arrow")]
    fn stream_scalar_pages<'a>(
        &'a self,
        context: &'a std::collections::HashMap<String, Value>,
        _batch_size: usize,
    ) -> Option<faucet_core::columnar::ScalarRead<'a>> {
        use faucet_core::columnar::ScalarReadPage;
        use faucet_core::columnar::scalar::{Gate, ScalarGate};

        match ScalarGate::decide(
            self.config.columnar,
            self.config.batch_size,
            !matches!(self.config.replication, PostgresReplication::Full),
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
            Gate::Scalar => Some(Box::pin(self.read_pages(context, true).map(|page| {
                page.map(|page| match page {
                    ReadPage::Rows(page) => ScalarReadPage::Rows(page),
                    ReadPage::Batch(page) => ScalarReadPage::Batch(page),
                })
            })) as faucet_core::columnar::ScalarRead<'a>),
        }
    }

    async fn fetch_with_context_incremental(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        if matches!(self.config.replication, PostgresReplication::Full) {
            return Ok((self.fetch_with_context(context).await?, None));
        }
        self.collect_incremental(context).await
    }

    fn state_key(&self) -> Option<String> {
        match &self.config.replication {
            PostgresReplication::Full => None,
            PostgresReplication::Incremental { .. } => Some(
                self.config
                    .state_key
                    .clone()
                    .unwrap_or_else(|| default_state_key(&self.config)),
            ),
        }
    }

    async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
        CursorBookmark::from_state(bookmark.clone())?;
        *self
            .start_bookmark
            .lock()
            .expect("start_bookmark mutex poisoned") = Some(bookmark);
        Ok(())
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

    fn connector_name(&self) -> &'static str {
        "postgres"
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::to_value(faucet_core::schema_for!(PostgresSourceConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        format!(
            "{}?query={}",
            faucet_core::redact_uri_credentials_identity(&self.config.connection_url),
            self.config.query
        )
    }

    fn capabilities(&self) -> faucet_core::Capabilities {
        faucet_core::Capabilities::of_source(self)
            .to_builder()
            .range_read(true)
            .range_digest(true)
            .declared_columns(true)
            .scalar_columnar(
                cfg!(feature = "arrow")
                    && self.config.columnar
                    && self.config.batch_size != 0
                    && matches!(self.config.replication, PostgresReplication::Full),
            )
            .build()
    }

    /// The query's columns from the describe its read makes anyway (#955); a
    /// `numeric` column read from a table column carries its precision.
    async fn declared_columns(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<Option<faucet_core::DeclaredColumns>, FaucetError> {
        let Ok(cols) = self.describe(&self.declared_statement(context)).await? else {
            return Ok(None);
        };
        let precision = self.numeric_precision(&cols).await?;
        Ok(Some(faucet_core::DeclaredColumns::new(cols.iter().map(
            |c| {
                let p = c.relation.and_then(|r| precision.get(&r).copied());
                faucet_core::DeclaredColumn::new(
                    &c.name,
                    declared_type(&c.type_name, p),
                    c.nullable,
                )
            },
        ))))
    }

    fn supports_discover(&self) -> bool {
        true
    }

    /// Enumerate every base table outside `pg_catalog` / `information_schema`
    /// (a partitioned table once, as its parent — never also its partitions),
    /// with column types from `information_schema.columns` and a row estimate
    /// from `pg_class.reltuples` (catalog metadata only — no data scan).
    async fn discover(&self) -> Result<Vec<faucet_core::DatasetDescriptor>, FaucetError> {
        let sql = r#"
            SELECT c.table_schema, c.table_name, c.column_name, c.data_type,
                   (c.is_nullable = 'YES') AS is_nullable,
                   (SELECT pc.reltuples::bigint
                      FROM pg_class pc
                      JOIN pg_namespace pn ON pn.oid = pc.relnamespace
                     WHERE pn.nspname = c.table_schema
                       AND pc.relname = c.table_name) AS estimated_rows
              FROM information_schema.columns c
              JOIN information_schema.tables t
                ON t.table_schema = c.table_schema AND t.table_name = c.table_name
             WHERE t.table_type = 'BASE TABLE'
               AND c.table_schema NOT IN ('pg_catalog', 'information_schema')
               AND NOT EXISTS (
                     SELECT 1
                       FROM pg_class pc
                       JOIN pg_namespace pn ON pn.oid = pc.relnamespace
                      WHERE pn.nspname = t.table_schema
                        AND pc.relname = t.table_name
                        AND pc.relispartition)
             ORDER BY c.table_schema, c.table_name, c.ordinal_position"#;
        let rows = self
            .read("discover", sqlx::query(sql).fetch_all(&self.pool))
            .await?
            .map_err(|e| FaucetError::Source(format!("postgres: catalog discovery failed: {e}")))?;

        let catalog: Vec<CatalogRow> = rows
            .iter()
            .map(|row| -> Result<CatalogRow, FaucetError> {
                let decode = |col: &str| -> Result<String, FaucetError> {
                    row.try_get::<String, _>(col).map_err(|e| {
                        FaucetError::Source(format!("postgres: catalog decode failed ({col}): {e}"))
                    })
                };
                Ok((
                    decode("table_schema")?,
                    decode("table_name")?,
                    decode("column_name")?,
                    decode("data_type")?,
                    row.try_get::<bool, _>("is_nullable").unwrap_or(true),
                    row.try_get::<i64, _>("estimated_rows").ok(),
                ))
            })
            .collect::<Result<_, _>>()?;

        let keys = self
            .read("discover", primary_keys(&self.pool))
            .await?
            .map_err(key_discovery_error)?;
        Ok(faucet_core::attach_primary_keys(
            descriptors_from_catalog(catalog, quote_ident),
            keys,
        ))
    }

    /// Shardable when a [`ShardConfig`](crate::config::ShardConfig) is set.
    fn is_shardable(&self) -> bool {
        self.config.shard.is_some()
    }

    /// Enumerate contiguous primary-key range shards by computing the `key`
    /// column's `MIN`/`MAX` over the (unsharded) base query and splitting that
    /// range into ~`target` slices. Returns a single whole-dataset shard when no
    /// `shard` config is set or the result set is empty.
    async fn enumerate_shards(&self, target: usize) -> Result<Vec<ShardSpec>, FaucetError> {
        let Some(shard_cfg) = &self.config.shard else {
            return Ok(vec![ShardSpec::whole()]);
        };

        let (base, binds) = match self.incremental_start()? {
            None => (self.config.query.clone(), Vec::new()),
            Some((column, start)) => {
                self.incremental_base(&Default::default(), &column, &start.value, false)
                    .await?
            }
        };
        let bounds_sql =
            pk_bounds_query(&for_subquery(&base), &quote_ident(&shard_cfg.key), "BIGINT");
        let query = bind_params(sqlx::query(&bounds_sql), &self.config.params, &binds)?;
        let row = self
            .read("query", query.fetch_one(&self.pool))
            .await?
            .map_err(|e| {
                FaucetError::Source(format!(
                    "postgres: failed to compute shard bounds for key {:?} \
                     (it must be an integer-typed column): {e}",
                    shard_cfg.key
                ))
            })?;

        let lo: Option<i64> = row.try_get("lo").map_err(|e| {
            FaucetError::Source(format!("postgres: shard bounds decode failed: {e}"))
        })?;
        let hi: Option<i64> = row.try_get("hi").map_err(|e| {
            FaucetError::Source(format!("postgres: shard bounds decode failed: {e}"))
        })?;
        Ok(pk_shards_from_bounds(&shard_cfg.key, lo, hi, target))
    }

    /// Narrow this source to a single PK-range shard. The whole-dataset shard
    /// clears any applied range (streams the full query).
    async fn apply_shard(&self, shard: &ShardSpec) -> Result<(), FaucetError> {
        *self.applied_shard.lock().expect("shard mutex poisoned") =
            parse_pk_shard(shard, "postgres")?;
        Ok(())
    }

    /// Server-side content digest of one key range (#701): `count(*)`, the sum
    /// of a 60-bit prefix of each row's `md5` over its compared columns, and
    /// the key bounds — all inside Postgres, so a matching range ships nothing.
    /// Algorithm [`DIGEST_ALGORITHM`]; comparable only with the same algorithm.
    async fn range_digest(
        &self,
        range: &faucet_core::diff::KeyRange,
        key: &str,
        columns: &[String],
    ) -> Result<Option<faucet_core::diff::ServerDigest>, FaucetError> {
        let bounds = PkShardBounds::from_spec(&range.to_shard(key))
            .ok_or_else(|| FaucetError::Source("postgres: invalid digest range".into()))?;
        let (base, binds) = match &self.config.replication {
            PostgresReplication::Full => (self.config.query.clone(), Vec::new()),
            PostgresReplication::Incremental {
                column,
                initial_value,
            } => {
                self.incremental_base(&Default::default(), column, initial_value, false)
                    .await?
            }
        };
        let inner = bounds.wrap(&for_subquery(&base), quote_ident);
        let sql = digest_query(&inner, key, columns);
        let query = bind_params(sqlx::query(&sql), &self.config.params, &binds)?;
        let row = self
            .read("query", query.fetch_one(&self.pool))
            .await?
            .map_err(|e| FaucetError::Source(format!("postgres: range digest failed: {e}")))?;
        let rows: i64 = row
            .try_get("rows")
            .map_err(|e| FaucetError::Source(format!("postgres: digest decode: {e}")))?;
        let digest: String = row
            .try_get("digest")
            .map_err(|e| FaucetError::Source(format!("postgres: digest decode: {e}")))?;
        let key_min: Option<i64> = row
            .try_get("key_min")
            .map_err(|e| FaucetError::Source(format!("postgres: digest decode: {e}")))?;
        let key_max: Option<i64> = row
            .try_get("key_max")
            .map_err(|e| FaucetError::Source(format!("postgres: digest decode: {e}")))?;
        Ok(Some(faucet_core::diff::ServerDigest {
            algorithm: DIGEST_ALGORITHM.to_string(),
            rows: rows.max(0) as u64,
            digest,
            key_min,
            key_max,
        }))
    }
}

/// The server-side digest algorithm id. Two sides compare only when both
/// report it: each backend hashes its *own* text rendering of a row.
pub const DIGEST_ALGORITHM: &str = "postgres:md5-60-sum:v1";

/// The digest statement over an already range-wrapped `inner` query: one row
/// with `rows`, `digest` (the exact decimal sum, as text — it exceeds a
/// bigint), `key_min` and `key_max`. Every compared column is rendered as text
/// with a control-character sentinel for NULL (so NULL ≠ empty string) and
/// joined with `chr(31)`; the key column leads.
pub fn digest_query(inner: &str, key: &str, columns: &[String]) -> String {
    let mut cols: Vec<&str> = vec![key];
    cols.extend(columns.iter().map(String::as_str).filter(|c| *c != key));
    let rendered: Vec<String> = cols
        .iter()
        .map(|c| format!("coalesce({}::text, chr(1) || 'null')", quote_ident(c)))
        .collect();
    format!(
        "SELECT count(*)::bigint AS rows,          coalesce(sum(('x' || left(md5(concat_ws(chr(31), {cols})), 15))::bit(60)::bigint), 0)::text AS digest,          min({k})::bigint AS key_min, max({k})::bigint AS key_max          FROM ({inner}) AS _faucet_digest",
        inner = for_subquery(inner),
        cols = rendered.join(", "),
        k = quote_ident(key),
    )
}

/// Every primary-key column in the database, `(table, column)` in key order.
async fn primary_keys(
    pool: &sqlx::Pool<sqlx::Postgres>,
) -> Result<Vec<(String, String)>, sqlx::Error> {
    let key_sql = r#"
            SELECT tc.table_schema || '.' || tc.table_name AS name, k.column_name
              FROM information_schema.table_constraints tc
              JOIN information_schema.key_column_usage k
                ON k.constraint_schema = tc.constraint_schema
               AND k.constraint_name = tc.constraint_name
               AND k.table_schema = tc.table_schema
               AND k.table_name = tc.table_name
             WHERE tc.constraint_type = 'PRIMARY KEY'
               AND tc.table_schema NOT IN ('pg_catalog', 'information_schema')
             ORDER BY tc.table_schema, tc.table_name, k.ordinal_position"#;
    sqlx::query_as(key_sql).fetch_all(pool).await
}

fn key_discovery_error(e: sqlx::Error) -> FaucetError {
    FaucetError::Source(format!("postgres: primary-key discovery failed: {e}"))
}

/// Connect options for `url`; under `faucet serve` nothing is taken from the
/// `PG*` environment variables or the password file.
pub(crate) fn connect_options(url: &str) -> Result<sqlx::postgres::PgConnectOptions, FaucetError> {
    faucet_core::libpq::connect_options("postgres", url, |e| {
        FaucetError::Config(format!("PostgreSQL connection failed: {e}"))
    })
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;

    #[test]
    fn connect_options_word_an_unparseable_url() {
        let err = connect_options("postgres://h:x/db")
            .unwrap_err()
            .to_string();
        assert!(err.contains("PostgreSQL connection failed"), "{err}");
    }

    #[test]
    fn real_values_use_their_shortest_form() {
        assert_eq!(faucet_core::fidelity::float32(0.1), serde_json::json!(0.1));
        assert_eq!(
            faucet_core::fidelity::float32(f32::INFINITY),
            serde_json::Value::Null
        );
    }

    #[tokio::test]
    async fn bounded_keeps_the_server_error_and_times_out() {
        let slow = async {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            Ok::<_, sqlx::Error>(())
        };
        let err = bounded(1, slow).await.unwrap_err();
        assert!(err.to_string().contains("read_timeout_secs"), "{err}");
        let inner = bounded(0, async { Err::<i32, _>(sqlx::Error::RowNotFound) })
            .await
            .unwrap();
        assert!(matches!(inner, Err(sqlx::Error::RowNotFound)));
    }

    #[test]
    fn numeric_text_never_uses_exponent_notation() {
        use std::str::FromStr as _;
        let v = sqlx::types::BigDecimal::from_str("0.0000001000").unwrap();
        assert_eq!(v.to_plain_string(), "0.0000001000");
        let big = sqlx::types::BigDecimal::from_str("1E+30").unwrap();
        assert_eq!(big.to_plain_string(), "1000000000000000000000000000000");
    }

    #[tokio::test]
    async fn bounded_read_times_out_and_passes_through() {
        let slow = async {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            Ok::<_, sqlx::Error>(1)
        };
        tokio::time::pause();
        let err = bounded_read(1, slow).await.unwrap_err();
        assert!(err.to_string().contains("read_timeout_secs"), "{err}");
        assert_eq!(
            bounded_read(0, async { Ok::<_, sqlx::Error>(2) })
                .await
                .unwrap(),
            2
        );
        let failed = bounded_read(5, async { Err::<i32, _>(sqlx::Error::RowNotFound) })
            .await
            .unwrap_err();
        assert!(
            failed.to_string().contains("PostgreSQL query failed"),
            "{failed}"
        );
    }

    #[test]
    fn duplicate_column_names_are_refused_with_an_alias_hint() {
        let err = duplicate_column("id").to_string();
        assert!(err.contains("two columns named \"id\""), "{err}");
        assert!(err.contains("AS a_id"), "{err}");
    }

    #[test]
    fn text_cast_query_wraps_only_columns_without_a_native_decode() {
        let cols = |c: &[(&str, &str)]| -> Vec<(String, String)> {
            c.iter()
                .map(|(n, t)| (n.to_string(), t.to_string()))
                .collect()
        };
        assert_eq!(
            text_cast_query("SELECT 1", &cols(&[("id", "INT4"), ("v", "jsonb")])),
            None
        );
        assert_eq!(
            text_cast_query(
                "SELECT * FROM t",
                &cols(&[("id", "INT4"), ("tags", "TEXT[]")])
            )
            .as_deref(),
            Some(
                "SELECT q.\"id\", CASE WHEN q.\"tags\" IS NULL THEN NULL \
                 ELSE format('%s', q.\"tags\") END AS \"tags\" FROM (SELECT * FROM t\n) AS q"
            )
        );
        assert_eq!(
            text_cast_query("SELECT n FROM t; \n", &cols(&[("n", "NUMERIC")])).as_deref(),
            Some(
                "SELECT CASE WHEN q.\"n\" IS NULL THEN NULL ELSE format('%s', q.\"n\") END AS \"n\" \
                 FROM (SELECT n FROM t\n) AS q"
            ),
            "a trailing semicolon is dropped"
        );
        assert!(
            text_cast_query("SELECT n FROM t -- note", &cols(&[("n", "NUMERIC")]))
                .unwrap()
                .contains("FROM t\n) AS q"),
            "a trailing line comment cannot swallow the closing parenthesis"
        );
        for q in [
            "SELECT n FROM t; -- done",
            "SELECT n FROM t /* a; b */ ;",
            "SELECT n FROM t;\n-- trailing\n",
        ] {
            assert!(
                text_cast_query(q, &cols(&[("n", "NUMERIC")]))
                    .unwrap()
                    .contains("FROM (SELECT n FROM t\n) AS q"),
                "{q}"
            );
        }
        for q in [
            "WITH a AS (SELECT * FROM audit WHERE op = 'UPDATE') SELECT n FROM a",
            "WITH a AS (SELECT \"delete\" AS n FROM t) SELECT n FROM a",
            "WITH a AS (SELECT n FROM t -- insert\n) SELECT n FROM a",
            "WITH a AS (SELECT $q$ MERGE $q$ AS s, n FROM t) SELECT n FROM a",
            "WITH a AS (SELECT E'it\\'s ( update' AS s, n FROM t) SELECT n FROM a",
        ] {
            assert!(
                text_cast_query(q, &cols(&[("n", "NUMERIC")])).is_some(),
                "a keyword in a literal, identifier or comment is not DML: {q}"
            );
        }
        for q in [
            "with a as materialized (insert into t values (1) returning n) select n from a",
            "WITH a AS (SELECT 1) UPDATE t SET n = 1 RETURNING n",
            "WITH a AS (SELECT 1), b AS ( /* x */ MERGE INTO t USING a ON true WHEN MATCHED THEN DELETE) SELECT 1",
        ] {
            assert_eq!(text_cast_query(q, &cols(&[("n", "NUMERIC")])), None, "{q}");
        }
        assert_eq!(for_subquery("  ;  "), "\n");
        assert_eq!(for_subquery("SELECT '$1' || $1"), "SELECT '$1' || $1\n");
        assert_eq!(
            text_cast_query(
                "WITH d AS (DELETE FROM t RETURNING n) SELECT n FROM d",
                &cols(&[("n", "NUMERIC")])
            ),
            None,
            "a data-modifying WITH stays at top level"
        );
        assert!(
            text_cast_query(
                "WITH x AS (SELECT n FROM t) SELECT n FROM x",
                &cols(&[("n", "NUMERIC")])
            )
            .is_some()
        );
        assert_eq!(
            text_cast_query("SELECT a, a", &cols(&[("a", "NUMERIC"), ("a", "NUMERIC")])),
            None,
            "duplicate names cannot be addressed from the wrapper"
        );
    }

    #[test]
    fn time_text_renders_six_digits_and_keeps_what_chrono_cannot_hold() {
        use serde_json::json;
        assert_eq!(time_text("12:30:00".into()), json!("12:30:00.000000"));
        assert_eq!(time_text("10:00:00.5".into()), json!("10:00:00.500000"));
        assert_eq!(time_text("24:00:00".into()), json!("24:00:00"));
    }

    #[test]
    fn decimal_types_are_numeric_and_money() {
        let cols = |c: &[(&str, &str)]| -> Vec<(String, String)> {
            c.iter()
                .map(|(n, t)| (n.to_string(), t.to_string()))
                .collect()
        };
        assert!(is_decimal_type("NUMERIC"));
        assert!(is_decimal_type("money"));
        assert!(!is_decimal_type("FLOAT8"));
        assert_eq!(
            text_cast_query("SELECT m FROM t", &cols(&[("m", "MONEY")])).as_deref(),
            Some(
                "SELECT CASE WHEN q.\"m\" IS NULL THEN NULL ELSE format('%s', q.\"m\"::numeric) \
                 END AS \"m\" FROM (SELECT m FROM t\n) AS q"
            )
        );
    }
    use faucet_core::shard::plan_pk_shards;

    #[test]
    fn digest_query_leads_with_the_key_and_marks_nulls() {
        let sql = digest_query("SELECT * FROM t", "id", &["v".into(), "id".into()]);
        assert!(sql.starts_with("SELECT count(*)::bigint AS rows"), "{sql}");
        assert!(
            sql.contains("concat_ws(chr(31), coalesce(\"id\"::text, chr(1) || 'null'), coalesce(\"v\"::text, chr(1) || 'null'))"),
            "key first, deduplicated: {sql}"
        );
        assert!(sql.contains("min(\"id\")::bigint AS key_min"));
        assert!(sql.ends_with("FROM (SELECT * FROM t\n) AS _faucet_digest"));
    }

    /// The shard-bounds type moved to `faucet_core::shard` (#262) so the
    /// PK-range logic is shared across the SQL sources; alias it so the
    /// long-standing tests below keep pinning postgres's behavior unchanged.
    type ShardBounds = PkShardBounds;

    #[tokio::test]
    async fn new_rejects_out_of_range_batch_size() {
        let mut config = PostgresSourceConfig::new("postgres://localhost/test", "SELECT 1");
        config.batch_size = faucet_core::MAX_BATCH_SIZE + 1;
        match PostgresSource::new(config).await {
            Err(faucet_core::FaucetError::Config(m)) => {
                assert!(m.contains("batch_size"), "got: {m}")
            }
            _ => panic!("expected a batch_size Config error"),
        }
    }

    // ── F38: numeric bind classification (precision-safe) ───────────────────

    fn num(v: serde_json::Value) -> serde_json::Number {
        match v {
            serde_json::Value::Number(n) => n,
            _ => panic!("not a number"),
        }
    }

    #[test]
    fn classify_small_int_is_i64() {
        assert_eq!(
            classify_number(&num(serde_json::json!(42))),
            NumberBind::I64
        );
        assert_eq!(
            classify_number(&num(serde_json::json!(-7))),
            NumberBind::I64
        );
        assert_eq!(classify_number(&num(serde_json::json!(0))), NumberBind::I64);
    }

    #[test]
    fn classify_above_2_pow_53_stays_i64_not_f64() {
        // The key precision bug: 2^53 + 1 must NOT be bound as f64 (which would
        // round it). It is a valid i64, so it must classify as I64.
        let v = 9_007_199_254_740_993i64; // 2^53 + 1
        assert_eq!(classify_number(&num(serde_json::json!(v))), NumberBind::I64);
    }

    #[test]
    fn classify_i64_max_is_i64() {
        assert_eq!(
            classify_number(&num(serde_json::json!(i64::MAX))),
            NumberBind::I64
        );
        assert_eq!(
            classify_number(&num(serde_json::json!(i64::MIN))),
            NumberBind::I64
        );
    }

    #[test]
    fn classify_above_i64_max_is_u64() {
        // i64::MAX + 1 has no i64 representation but fits u64.
        let v: u64 = i64::MAX as u64 + 1;
        assert_eq!(classify_number(&num(serde_json::json!(v))), NumberBind::U64);
        assert_eq!(
            classify_number(&num(serde_json::json!(u64::MAX))),
            NumberBind::U64
        );
    }

    #[test]
    fn classify_float_is_f64() {
        assert_eq!(
            classify_number(&num(serde_json::json!(3.5))),
            NumberBind::F64
        );
        assert_eq!(
            classify_number(&num(serde_json::json!(-0.5))),
            NumberBind::F64
        );
    }

    // ── PK-range sharding (pure logic) ──────────────────────────────────────

    #[test]
    fn plan_pk_shards_covers_full_range_without_gaps_or_overlap() {
        let shards = plan_pk_shards("id", 0, 99, 4);
        assert_eq!(shards.len(), 4);
        // Contiguous half-open interior cuts; boundary shards are open-ended.
        let mut expected_lo = 0i64;
        for (i, s) in shards.iter().enumerate() {
            let d = &s.descriptor;
            assert_eq!(d["key"], "id");
            assert_eq!(d["lo"].as_i64().unwrap(), expected_lo);
            let hi = d["hi"].as_i64().unwrap();
            let first = i == 0;
            let last = i == shards.len() - 1;
            assert_eq!(d["lo_unbounded"].as_bool().unwrap(), first);
            assert_eq!(d["hi_unbounded"].as_bool().unwrap(), last);
            expected_lo = hi; // next shard starts where this half-open one ended
        }
    }

    #[test]
    fn plan_pk_shards_never_more_shards_than_values() {
        // Range [5, 7] has 3 values; asking for 10 shards yields at most 3.
        let shards = plan_pk_shards("pk", 5, 7, 10);
        assert!(shards.len() <= 3, "got {} shards", shards.len());
        assert!(
            shards[0].descriptor["lo_unbounded"].as_bool().unwrap(),
            "first shard is unbounded below"
        );
        assert!(
            shards.last().unwrap().descriptor["hi_unbounded"]
                .as_bool()
                .unwrap(),
            "last shard is unbounded above"
        );
    }

    #[test]
    fn plan_pk_shards_single_value_one_shard() {
        let shards = plan_pk_shards("id", 42, 42, 8);
        assert_eq!(shards.len(), 1);
        // A lone shard is open-ended on both sides → the whole dataset.
        assert!(shards[0].descriptor["lo_unbounded"].as_bool().unwrap());
        assert!(shards[0].descriptor["hi_unbounded"].as_bool().unwrap());
    }

    #[test]
    fn plan_pk_shards_target_zero_treated_as_one() {
        let shards = plan_pk_shards("id", 0, 9, 0);
        assert_eq!(shards.len(), 1);
        assert_eq!(shards[0].descriptor["hi"].as_i64().unwrap(), 9);
    }

    #[test]
    fn shard_bounds_wrap_builds_half_open_predicate() {
        // An interior shard (bounded both sides) is half-open `[lo, hi)`.
        let spec = ShardSpec::new(
            "1",
            serde_json::json!({"key": "id", "lo": 100, "hi": 200, "lo_unbounded": false, "hi_unbounded": false}),
        );
        let b = ShardBounds::from_spec(&spec).unwrap();
        let sql = b.wrap("SELECT * FROM t", quote_ident);
        assert!(sql.contains("(SELECT * FROM t) AS _faucet_shard"));
        assert!(sql.contains(r#""id" >= 100"#), "got: {sql}");
        assert!(
            sql.contains(r#""id" < 200"#),
            "half-open upper bound: {sql}"
        );
    }

    #[test]
    fn shard_bounds_wrap_first_shard_has_no_lower_bound() {
        // F54: the first shard omits the `>= lo` floor so keys below the
        // enumerated MIN are still read.
        let spec = ShardSpec::new(
            "0",
            serde_json::json!({"key": "id", "lo": 0, "hi": 100, "lo_unbounded": true, "hi_unbounded": false}),
        );
        let b = ShardBounds::from_spec(&spec).unwrap();
        let sql = b.wrap("SELECT * FROM t", quote_ident);
        assert!(sql.contains(r#""id" < 100"#), "upper bound present: {sql}");
        assert!(!sql.contains(">="), "first shard has no lower floor: {sql}");
    }

    #[test]
    fn shard_bounds_wrap_last_shard_has_no_upper_bound() {
        // F55: the last shard omits the upper bound so keys above the
        // enumerated MAX are still read.
        let spec = ShardSpec::new(
            "2",
            serde_json::json!({"key": "id", "lo": 200, "hi": 300, "lo_unbounded": false, "hi_unbounded": true}),
        );
        let b = ShardBounds::from_spec(&spec).unwrap();
        let sql = b.wrap("SELECT * FROM t", quote_ident);
        assert!(sql.contains(r#""id" >= 200"#), "lower bound present: {sql}");
        assert!(
            !sql.contains(" < ") && !sql.contains("<="),
            "last shard has no upper bound: {sql}"
        );
    }

    #[test]
    fn shard_bounds_quotes_key_against_injection() {
        let spec = ShardSpec::new(
            "0",
            serde_json::json!({"key": "weird\"; DROP", "lo": 0, "hi": 1, "lo_unbounded": false, "hi_unbounded": false}),
        );
        let b = ShardBounds::from_spec(&spec).unwrap();
        let sql = b.wrap("SELECT 1", quote_ident);
        // The doubled quote escaping proves the identifier was quoted, not raw.
        assert!(
            sql.contains(r#""weird""; DROP""#),
            "key must be quoted: {sql}"
        );
    }

    #[test]
    fn shard_bounds_from_spec_rejects_malformed_descriptor() {
        let spec = ShardSpec::new("0", serde_json::json!({"key": "id"})); // no lo/hi
        assert!(ShardBounds::from_spec(&spec).is_none());
        assert!(ShardBounds::from_spec(&ShardSpec::whole()).is_none());
    }

    // ── F37: NULL-key shard coverage ────────────────────────────────────────

    #[test]
    fn exactly_one_shard_includes_null() {
        let shards = plan_pk_shards("id", 0, 99, 5);
        let null_owners: Vec<usize> = shards
            .iter()
            .enumerate()
            .filter(|(_, s)| s.descriptor["include_null"].as_bool().unwrap_or(false))
            .map(|(i, _)| i)
            .collect();
        assert_eq!(
            null_owners,
            vec![shards.len() - 1],
            "exactly the last shard owns NULL keys"
        );
    }

    #[test]
    fn single_shard_plan_still_owns_null() {
        // A single value yields one shard; it must still cover NULL keys.
        let shards = plan_pk_shards("id", 7, 7, 4);
        assert_eq!(shards.len(), 1);
        assert!(shards[0].descriptor["include_null"].as_bool().unwrap());
    }

    #[test]
    fn last_shard_wrap_emits_is_null_clause() {
        let shards = plan_pk_shards("id", 0, 99, 3);
        let last = ShardBounds::from_spec(shards.last().unwrap()).unwrap();
        let sql = last.wrap("SELECT * FROM t", quote_ident);
        assert!(
            sql.contains(r#""id" IS NULL"#),
            "last shard must match NULL keys: {sql}"
        );
        assert!(sql.contains(" OR "), "NULL clause OR'd with range: {sql}");
    }

    #[test]
    fn non_last_shard_wrap_omits_is_null_clause() {
        let shards = plan_pk_shards("id", 0, 99, 3);
        // First shard is not the last → no NULL clause.
        let first = ShardBounds::from_spec(&shards[0]).unwrap();
        let sql = first.wrap("SELECT * FROM t", quote_ident);
        assert!(
            !sql.contains("IS NULL"),
            "non-last shard must not match NULL keys: {sql}"
        );
    }

    /// Property check on the generated predicates: OR-ing every shard's WHERE
    /// predicate must cover (a) every non-NULL key — including values *outside*
    /// the enumerated `[min, max]` (F54/F55) — exactly once and (b) NULL keys
    /// exactly once.
    #[test]
    fn predicate_coverage_complete_and_non_overlapping() {
        let (min, max, target) = (0i64, 19i64, 4usize);
        let bounds: Vec<ShardBounds> = plan_pk_shards("k", min, max, target)
            .iter()
            .map(|s| ShardBounds::from_spec(s).unwrap())
            .collect();

        // The boundary shards model SQL membership: open below for the first
        // shard, open above for the last.
        let matches_key = |b: &ShardBounds, key: i64| -> bool {
            let lower = b.lo_unbounded || key >= b.lo;
            let upper = b.hi_unbounded || key < b.hi;
            lower && upper
        };

        // (a) Every non-NULL key — well below min, in range, and well above max
        // — matches exactly one shard. Keys outside [min, max] model rows
        // inserted/backfilled during the coordinate→execute window.
        for key in (min - 50)..=(max + 50) {
            let matches = bounds.iter().filter(|b| matches_key(b, key)).count();
            assert_eq!(matches, 1, "key {key} matched {matches} shards (want 1)");
        }

        // (b) NULL keys match exactly one shard (the one with include_null).
        let null_matches = bounds.iter().filter(|b| b.include_null).count();
        assert_eq!(null_matches, 1, "NULL keys must match exactly one shard");
    }

    #[test]
    fn single_shard_wrap_selects_whole_dataset_including_null() {
        // A lone open-ended shard must select every row, NULL keys included.
        let shards = plan_pk_shards("id", 7, 7, 1);
        assert_eq!(shards.len(), 1);
        let b = ShardBounds::from_spec(&shards[0]).unwrap();
        let sql = b.wrap("SELECT * FROM t", quote_ident);
        assert!(sql.contains("WHERE 1=1"), "whole-dataset predicate: {sql}");
        assert!(!sql.contains(">="), "no bounds on a lone shard: {sql}");
    }

    // ── discover: pure catalog-row grouping ─────────────────────────────────

    #[test]
    fn descriptors_group_catalog_rows_per_table() {
        let rows = vec![
            (
                "public".to_string(),
                "orders".to_string(),
                "id".to_string(),
                "integer".to_string(),
                false,
                Some(120i64),
            ),
            (
                "public".to_string(),
                "orders".to_string(),
                "note".to_string(),
                "text".to_string(),
                true,
                Some(120i64),
            ),
            (
                "sales".to_string(),
                "orders".to_string(),
                "total".to_string(),
                "numeric".to_string(),
                false,
                None,
            ),
        ];
        let ds = descriptors_from_catalog(rows, quote_ident);
        assert_eq!(ds.len(), 2, "same table name in two schemas = two datasets");

        assert_eq!(ds[0].name, "public.orders");
        assert_eq!(ds[0].kind, "table");
        assert_eq!(ds[0].estimated_rows, Some(120));
        assert_eq!(
            ds[0].config_patch["query"],
            r#"SELECT * FROM "public"."orders""#
        );
        let schema = ds[0].schema.as_ref().unwrap();
        assert_eq!(schema["properties"]["id"]["type"], "integer");
        assert_eq!(
            schema["properties"]["note"]["type"],
            serde_json::json!(["string", "null"])
        );

        assert_eq!(ds[1].name, "sales.orders");
        assert_eq!(ds[1].estimated_rows, None);
        assert_eq!(schema["type"], "object");
    }

    #[test]
    fn descriptors_negative_reltuples_means_no_estimate() {
        let rows = vec![(
            "public".to_string(),
            "fresh".to_string(),
            "id".to_string(),
            "bigint".to_string(),
            false,
            Some(-1i64),
        )];
        let ds = descriptors_from_catalog(rows, quote_ident);
        assert_eq!(ds.len(), 1);
        assert_eq!(ds[0].estimated_rows, None, "-1 = never analyzed");
    }

    #[test]
    fn descriptors_quote_hostile_identifiers() {
        let rows = vec![(
            "public".to_string(),
            "weird\"; DROP".to_string(),
            "id".to_string(),
            "integer".to_string(),
            false,
            None,
        )];
        let ds = descriptors_from_catalog(rows, quote_ident);
        let q = ds[0].config_patch["query"].as_str().unwrap();
        assert!(q.contains(r#""weird""; DROP""#), "quoted identifier: {q}");
    }

    #[test]
    fn descriptors_empty_catalog_is_empty() {
        assert!(descriptors_from_catalog(Vec::new(), quote_ident).is_empty());
    }

    #[tokio::test]
    async fn source_advertises_discover() {
        use faucet_core::Source as _;
        let config = PostgresSourceConfig::new("postgres://u@127.0.0.1:1/db", "SELECT 1");
        let source = lazy_source(config);
        assert!(source.supports_discover());
        // Against an unreachable server the catalog query surfaces the typed
        // discovery error (exercises the error path without Docker).
        let err = source.discover().await.unwrap_err();
        assert!(
            err.to_string().contains("catalog discovery failed"),
            "typed error: {err}"
        );
    }

    // dataset_uri is a pure-config method; the source requires a live DB to
    // construct so we test it via a config-derived assertion instead.
    #[test]
    fn dataset_uri_strips_credentials() {
        // We cannot construct PostgresSource offline, so we verify the
        // credential-stripping logic used by dataset_uri() directly.
        let redacted = faucet_core::redact_uri_credentials("postgres://u:p@h:5432/db");
        let uri = format!("{}?query={}", redacted, "SELECT 1");
        assert_eq!(uri, "postgres://h:5432/db?query=SELECT 1");
    }

    /// Build a source over a lazy pool (no server needed) so the shard glue —
    /// `apply_shard`, `shard_wrap`, and `enumerate_shards`' error path — is
    /// testable without Docker.
    pub(super) fn lazy_source(config: PostgresSourceConfig) -> PostgresSource {
        let pool = PgPoolOptions::new()
            // Fail fast at first checkout — these tests never reach a server.
            .acquire_timeout(std::time::Duration::from_millis(200))
            .connect_lazy(&config.connection_url)
            .expect("lazy pool");
        PostgresSource {
            config,
            pool,
            applied_shard: Mutex::new(None),
            json_warned: Mutex::new(Default::default()),
            decimal_columns: Mutex::new(Default::default()),
            time_columns: Mutex::new(Default::default()),
            described: Mutex::new(None),
            start_bookmark: Mutex::new(None),
            calls: CallSlot::new(CallContext::new().without_timeout()),
            #[cfg(feature = "arrow")]
            demote_after_rows: None,
        }
    }

    #[tokio::test]
    async fn the_described_statement_neutralises_the_bookmark_token() {
        let full = lazy_source(PostgresSourceConfig::new(
            "postgres://u@127.0.0.1:1/db",
            "SELECT * FROM t",
        ));
        let ctx = std::collections::HashMap::new();
        assert!(full.declared_statement(&ctx).contains("SELECT * FROM t"));
        let inc = lazy_source(
            PostgresSourceConfig::new(
                "postgres://u@127.0.0.1:1/db",
                format!("SELECT * FROM t WHERE ts >= {BOOKMARK_TOKEN}"),
            )
            .incremental("ts", serde_json::json!(0)),
        );
        let text = inc.declared_statement(&ctx);
        assert!(text.contains("NULL"), "{text}");
        assert!(!text.contains(BOOKMARK_TOKEN), "{text}");
    }

    #[tokio::test]
    async fn apply_shard_then_shard_wrap_narrows_query() {
        use faucet_core::Source as _;
        let mut config =
            PostgresSourceConfig::new("postgres://u@127.0.0.1:1/db", "SELECT * FROM t");
        config.shard = Some(crate::config::ShardConfig { key: "id".into() });
        let source = lazy_source(config);
        assert!(source.is_shardable());

        // No shard applied / whole shard applied → query passes through.
        assert_eq!(source.shard_wrap("SELECT 1".into()), "SELECT 1");
        source
            .apply_shard(&faucet_core::ShardSpec::whole())
            .await
            .unwrap();
        assert_eq!(source.shard_wrap("SELECT 1".into()), "SELECT 1");

        // A real shard narrows with ANSI double-quote quoting.
        let spec = &plan_pk_shards("id", 0, 99, 2)[0];
        source.apply_shard(spec).await.unwrap();
        let wrapped = source.shard_wrap("SELECT * FROM t".into());
        assert!(wrapped.contains(r#""id""#), "got: {wrapped}");
        assert!(wrapped.contains("_faucet_shard"), "got: {wrapped}");

        // Enumeration against the unreachable server surfaces the bounds-probe
        // error path.
        let err = source.enumerate_shards(4).await.unwrap_err();
        assert!(
            err.to_string().contains("shard bounds"),
            "expected bounds-probe error, got: {err}"
        );
    }
}

#[cfg(test)]
mod bind_overflow_tests {
    use super::tests::lazy_source;
    use super::*;
    use serde_json::json;

    /// #462: above `i64::MAX` Postgres has no type that fits, and `as i64` would
    /// wrap to a negative. Refuse loudly instead — silently binding a negative
    /// bookmark would make `WHERE key > $1` re-read or skip rows.
    #[test]
    fn u64_above_i64_max_is_refused_not_wrapped() {
        let err = match bind_params(sqlx::query("SELECT 1"), &[json!(u64::MAX)], &[]) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("u64::MAX must not bind"),
        };
        assert!(err.contains(&u64::MAX.to_string()), "{err}");
        assert!(
            !err.contains("-9223372036854775808"),
            "must not show the wrap: {err}"
        );
    }

    #[test]
    fn values_a_signed_column_can_hold_still_bind() {
        for v in [json!(0), json!(-1), json!(i64::MAX), json!(i64::MAX as u64)] {
            assert!(
                bind_params(sqlx::query("SELECT 1"), std::slice::from_ref(&v), &[]).is_ok(),
                "{v} must still bind"
            );
        }
    }

    #[test]
    fn key_discovery_errors_name_the_backend() {
        let e = key_discovery_error(sqlx::Error::RowNotFound);
        assert!(
            e.to_string()
                .contains("postgres: primary-key discovery failed"),
            "{e}"
        );
    }

    #[test]
    fn bookmark_tokens_bind_in_marker_order_after_the_context() {
        let mut cfg = PostgresSourceConfig::new(
            "postgres://h/db",
            "SELECT * FROM t WHERE a = {p} AND ts >= ${bookmark} AND b = $1",
        )
        .params(vec![serde_json::json!(7)]);
        cfg.replication = PostgresReplication::Incremental {
            column: "ts".into(),
            initial_value: serde_json::json!(0),
        };
        let ctx = std::collections::HashMap::from([("p".to_string(), serde_json::json!("x"))]);
        let (q, binds) = bind_bookmark(&cfg, &ctx, &serde_json::json!(5), "INT8");
        assert_eq!(
            q,
            "SELECT * FROM t WHERE a = $2 AND ts >= CAST($3 AS INT8) AND b = $1"
        );
        assert_eq!(binds, vec![serde_json::json!("x"), serde_json::json!(5)]);
        assert_eq!(
            cursor_order(&cursor_filter("SELECT 1", "ts", 4, "INT8"), "ts"),
            "SELECT * FROM (SELECT 1\n) AS q WHERE q.\"ts\" >= CAST($4 AS INT8) ORDER BY q.\"ts\""
        );
    }

    #[test]
    fn bytea_and_json_cursors_bind_their_own_form() {
        // R362 / R364
        assert_eq!(CursorCast::from_type("BYTEA").unwrap(), CursorCast::Bytea);
        assert_eq!(CursorCast::from_type("jsonb").unwrap(), CursorCast::Jsonb);
        assert_eq!(CursorCast::from_type("JSON").unwrap(), CursorCast::Jsonb);
        assert_eq!(CursorCast::Bytea.expr("$3"), "decode($3, 'base64')");
        assert_eq!(CursorCast::Jsonb.expr("$3"), "CAST($3 AS jsonb)");
        // a string cursor keeps its quotes; a number stays a number
        assert_eq!(
            CursorCast::Jsonb.bind(&serde_json::json!("1")),
            serde_json::json!("\"1\"")
        );
        assert_eq!(
            CursorCast::Jsonb.bind(&serde_json::json!(1)),
            serde_json::json!("1")
        );
        // base64 text is bound as is
        assert_eq!(
            CursorCast::Bytea.bind(&serde_json::json!("AQID")),
            serde_json::json!("AQID")
        );
        let sql = cursor_filter_as("SELECT 1", "b", 2, &CursorCast::Bytea);
        assert!(sql.contains("q.\"b\" >= decode($2, 'base64')"), "{sql}");
    }

    #[test]
    fn cast_types_are_limited_to_type_names() {
        assert_eq!(cast_type("TIMESTAMPTZ").unwrap(), "TIMESTAMPTZ");
        assert_eq!(cast_type("\"CHAR\"").unwrap(), "\"CHAR\"");
        assert_eq!(cast_type("TEXT[]").unwrap(), "TEXT[]");
        assert!(cast_type("int); DROP TABLE t; --").is_err());
        assert!(cast_type("").is_err());
    }

    #[test]
    fn default_state_key_names_the_host_and_is_valid() {
        let cfg = PostgresSourceConfig::new("postgres://u:secret@db.example:5432/app", "SELECT 1");
        let key = default_state_key(&cfg);
        assert!(key.starts_with("postgres:db.example:"), "{key}");
        assert!(!key.contains("secret"));
        assert_eq!(key, default_state_key(&cfg));
        faucet_core::state::validate_state_key(&key).unwrap();
        let other =
            PostgresSourceConfig::new("postgres://u:secret@db.example:5432/other", "SELECT 1");
        assert_ne!(
            key,
            default_state_key(&other),
            "the database is part of the key"
        );
        assert_eq!(url_host("not a url"), None);
        assert_eq!(url_host("postgres:///db"), None);
        assert_eq!(url_host("postgres://h?x=1"), Some("h"));
        let odd = PostgresSourceConfig::new("postgres://", "SELECT 1");
        assert!(default_state_key(&odd).starts_with("postgres:postgres:"));
    }

    #[tokio::test]
    async fn incremental_state_key_and_start_bookmark() {
        use faucet_core::Source as _;
        let full = lazy_source(PostgresSourceConfig::new(
            "postgres://u@127.0.0.1:1/db",
            "SELECT 1",
        ));
        assert_eq!(full.state_key(), None);
        assert!(full.incremental_start().unwrap().is_none());

        let cfg = PostgresSourceConfig::new("postgres://u@127.0.0.1:1/db", "SELECT 1")
            .incremental("ts", serde_json::json!(3));
        let src = lazy_source(cfg.clone());
        assert!(src.state_key().unwrap().starts_with("postgres:127.0.0.1:"));
        let (_, start) = src.incremental_start().unwrap().unwrap();
        assert_eq!(start, CursorBookmark::initial(serde_json::json!(3)));
        src.apply_start_bookmark(serde_json::json!({"value": 9, "boundary": ["a"]}))
            .await
            .unwrap();
        let (_, start) = src.incremental_start().unwrap().unwrap();
        assert_eq!(start.value, serde_json::json!(9));
        assert!(
            src.apply_start_bookmark(serde_json::json!({"value": 9, "boundary": 1}))
                .await
                .is_err()
        );

        let mut named = cfg;
        named.state_key = Some("orders".into());
        assert_eq!(lazy_source(named).state_key().as_deref(), Some("orders"));
    }

    #[tokio::test]
    async fn incremental_reads_fail_cleanly_without_a_server() {
        use faucet_core::Source as _;
        let mut cfg = PostgresSourceConfig::new("postgres://u@127.0.0.1:1/db", "SELECT 1 AS ts")
            .incremental("ts", serde_json::json!(0));
        cfg.shard = Some(crate::config::ShardConfig { key: "ts".into() });
        let src = lazy_source(cfg);
        let err = src.fetch_all().await.unwrap_err();
        assert!(err.to_string().contains("could not describe"), "{err}");
        assert!(src.fetch_all_incremental().await.is_err());
        assert!(src.enumerate_shards(2).await.is_err());
        let range = faucet_core::diff::KeyRange {
            lo: Some(0),
            hi: Some(10),
        };
        assert!(src.range_digest(&range, "ts", &[]).await.is_err());
    }

    #[test]
    fn numeric_typmods_decode_precision_and_scale() {
        assert_eq!(numeric_typmod(-1), None);
        assert_eq!(numeric_typmod(((12 << 16) | 2) + 4), Some((12, 2)));
        assert_eq!(numeric_typmod((38 << 16) + 4), Some((38, 0)));
        // PG 15+: a negative scale is stored as 11-bit two's complement, and a
        // scale past the precision is allowed; neither is an exact declaration.
        assert_eq!(numeric_typmod(((5 << 16) | (0x800 - 2)) + 4), None);
        assert_eq!(numeric_typmod(((3 << 16) | 5) + 4), None);
        assert_eq!(numeric_typmod(((10 << 16) | 10) + 4), Some((10, 10)));
    }

    #[test]
    fn declared_types_follow_the_rendering() {
        use faucet_core::LogicalType as L;
        assert_eq!(
            declared_type("NUMERIC", Some((12, 2))),
            L::Decimal {
                precision: Some(12),
                scale: Some(2)
            }
        );
        assert_eq!(
            declared_type("NUMERIC", None),
            L::Decimal {
                precision: None,
                scale: None
            }
        );
        assert_eq!(
            declared_type("MONEY", None),
            L::Decimal {
                precision: None,
                scale: None
            }
        );
        assert_eq!(
            declared_type("TIMESTAMPTZ", None),
            L::Timestamp { tz: true }
        );
        assert_eq!(declared_type("TIMESTAMP", None), L::Timestamp { tz: false });
        assert_eq!(declared_type("DATE", None), L::Date);
        assert_eq!(declared_type("TIME", None), L::Time);
        assert_eq!(declared_type("INT4", None), L::Int64);
        assert_eq!(declared_type("FLOAT4", None), L::Float64);
        assert_eq!(declared_type("UUID", None), L::Uuid);
        assert_eq!(declared_type("BYTEA", None), L::Bytes);
        assert_eq!(declared_type("JSONB", None), L::Json);
        assert_eq!(declared_type("BPCHAR", None), L::String);
        assert_eq!(declared_type("INTERVAL", None), L::String);
        assert_eq!(declared_type("TIMETZ", None), L::String);
        assert_eq!(declared_type("_INT4", None), L::String);
    }
}
