//! The MSSQL [`Source`] implementation — connection pool, query execution,
//! streaming, and incremental-replication bookkeeping.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use async_trait::async_trait;
use faucet_core::check::{CheckContext, CheckReport, Probe};
use faucet_core::replication::cursor::{CursorBookmark, CursorTracker};
use faucet_core::shard::{
    PkShardBounds, ShardSpec, parse_pk_shard, pk_bounds_query, pk_shards_from_bounds,
};
use faucet_core::util::sql_scan::{Lex, terminate_for_subquery};
use faucet_core::{FaucetError, Source, StreamPage};
use futures::{Stream, StreamExt, TryStreamExt};
use serde_json::Value;
use tiberius::{QueryItem, ToSql};

use faucet_common_mssql::{
    MssqlPool, build_pool, call_statement, quote_ident_mssql, statement_call_context,
};

use crate::config::{BOOKMARK_TOKEN, MssqlReplication, MssqlSourceConfig};
use crate::convert::row_to_json;
use crate::money;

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
    faucet_core::columnar::scalar::log_fallback_once(calls, "mssql", reason, detail);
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
            "MSSQL columnar read demoted to rows for the rest of the statement"
        );
    }
}

/// Microsoft SQL Server query source.
pub struct MssqlSource {
    config: MssqlSourceConfig,
    pool: MssqlPool,
    /// Bookmark loaded via [`Source::apply_start_bookmark`]; overrides the
    /// configured `initial_value` for incremental runs.
    start_bookmark: Mutex<Option<CursorBookmark>>,
    /// Shard applied by the cluster coordinator (Mode B), if any. `None` (or the
    /// whole-dataset shard) means the full query is streamed. Stored behind a
    /// `Mutex` so `apply_shard(&self, …)` can record it before streaming.
    applied_shard: Mutex<Option<PkShardBounds>>,
    /// Set once the float-MONEY fallback warning has been logged.
    money_warned: AtomicBool,
    /// Backend-call context (#880): the run's deadline, cancel token and
    /// round-trip recorder.
    calls: faucet_core::CallSlot,
}

impl MssqlSource {
    /// Connect, validate the config, and build the connection pool.
    pub async fn new(config: MssqlSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        if config.columnar_unavailable() {
            tracing::warn!(
                "mssql source: `columnar: true` is ignored because this build lacks the `arrow` feature; reading rows"
            );
        }
        let pool = build_pool(&config.connection, config.max_connections).await?;
        let calls =
            faucet_core::CallSlot::new(statement_call_context(config.statement_timeout_secs));
        Ok(Self {
            config,
            pool,
            start_bookmark: Mutex::new(None),
            applied_shard: Mutex::new(None),
            money_warned: AtomicBool::new(false),
            calls,
        })
    }

    /// The configured statement timeout, `None` when disabled.
    fn statement_timeout(&self) -> Option<Duration> {
        match self.config.statement_timeout_secs {
            0 => None,
            secs => Some(Duration::from_secs(secs)),
        }
    }

    /// Run `fut` as one backend call through `ctx` (#880); see
    /// [`call_statement`]. The caller replaces the connection when the call
    /// was cut short.
    async fn bounded<T>(
        &self,
        ctx: &faucet_core::CallContext,
        op: &'static str,
        fut: impl std::future::Future<Output = Result<T, FaucetError>>,
        timed_out: impl FnOnce() -> FaucetError,
    ) -> (Result<T, FaucetError>, bool) {
        call_statement(ctx, op, self.statement_timeout(), fut, timed_out).await
    }

    /// Replace a connection a cut-short statement left desynced, so the pool
    /// never hands it out again.
    async fn recover(&self, conn: &mut faucet_common_mssql::MssqlPooledConnection<'_>) {
        if let Err(e) = faucet_common_mssql::replace_connection_within(
            &self.config.connection,
            conn,
            &self.calls.get(),
        )
        .await
        {
            tracing::warn!(error = %e, "MSSQL: could not replace a desynced connection");
        }
    }

    /// Check a connection out of the pool under the call context.
    async fn checkout(
        &self,
    ) -> Result<faucet_common_mssql::MssqlPooledConnection<'_>, FaucetError> {
        self.calls
            .get()
            .with_roundtrip_metering(false)
            .call_once("checkout", async {
                self.pool
                    .get()
                    .await
                    .map_err(|e| FaucetError::Source(format!("MSSQL pool checkout failed: {e}")))
            })
            .await
    }

    fn current_start(&self) -> Option<CursorBookmark> {
        self.start_bookmark
            .lock()
            .expect("start_bookmark mutex poisoned")
            .clone()
    }

    /// Apply the currently-set shard (if any) to a resolved query string. The
    /// positional `@Pn` bind markers inside the wrapped subquery are unaffected
    /// (they bind by name, not by position in the text).
    fn shard_wrap(&self, query: String) -> String {
        match &*self.applied_shard.lock().expect("shard mutex poisoned") {
            Some(bounds) => bounds.wrap(
                &faucet_core::util::sql_scan::terminate_for_subquery(
                    &query,
                    faucet_core::util::sql_scan::Lex::Mssql,
                ),
                bracket_quote,
            ),
            None => query,
        }
    }

    /// The context [`cursor_wrap`] filters with: `incr`, or for a `real`
    /// cursor column and a non-integer bookmark one comparing with its
    /// single-precision bound (#1114), also written to a user `@bookmark`
    /// (the last of `values`). Only that case describes `inner`.
    async fn bound_cursor(
        &self,
        conn: &mut faucet_common_mssql::MssqlPooledConnection<'_>,
        inner: &str,
        values: &mut [Value],
        incr: Option<&IncrementalCtx>,
    ) -> Result<Option<IncrementalCtx>, FaucetError> {
        let Some(ctx) = incr else {
            return Ok(None);
        };
        let mut wrap = ctx.clone();
        // A bookmark an earlier release stored with a nine-digit fraction is
        // made acceptable to SQL Server (at most seven digits) before it is
        // compared or bound; the new spelling passes through unchanged.
        let accepted =
            faucet_common_mssql::temporal::accept_old_bookmark_spelling(&ctx.start.value);
        if accepted != ctx.start.value {
            if self.config.query.contains(BOOKMARK_TOKEN)
                && let Some(token) = values.last_mut()
            {
                *token = accepted.clone();
            }
            wrap.start.value = accepted;
        }
        let Some(bound) = faucet_core::fidelity::f32_cursor_bound(&wrap.start.value)? else {
            return Ok(Some(wrap));
        };
        if self
            .cursor_is_real(conn, inner, values, &ctx.column)
            .await?
        {
            let bound = faucet_core::fidelity::float64(bound);
            if self.config.query.contains(BOOKMARK_TOKEN)
                && let Some(token) = values.last_mut()
            {
                *token = bound.clone();
            }
            wrap.start.value = bound;
        }
        Ok(Some(wrap))
    }

    /// Whether `column` of `inner` is single precision: from
    /// `sp_describe_first_result_set`, or when SQL Server cannot describe the
    /// query, from the metadata of `SELECT TOP 0`.
    async fn cursor_is_real(
        &self,
        conn: &mut faucet_common_mssql::MssqlPooledConnection<'_>,
        inner: &str,
        values: &[Value],
        column: &str,
    ) -> Result<bool, FaucetError> {
        let decl = money::param_declarations(values);
        let (described, cut) = self
            .bounded(
                &self.calls.get(),
                "describe",
                async { Ok(money::describe(conn, inner, &decl).await) },
                || FaucetError::Source("MSSQL cursor-type probe timed out".into()),
            )
            .await;
        if cut {
            self.recover(conn).await;
        }
        match described? {
            Ok(columns) => {
                let typed = columns
                    .into_iter()
                    .map(|c| {
                        let real = c.type_name.as_deref().is_some_and(is_real_type_name);
                        (c.name.unwrap_or_default(), real)
                    })
                    .collect::<Vec<_>>();
                return single_column(&typed, column);
            }
            Err(e) => {
                tracing::debug!(error = %e, "MSSQL cannot describe the incremental query; probing with TOP 0");
            }
        }
        let probe = format!(
            "SELECT TOP 0 * FROM ({}) AS q",
            terminate_for_subquery(inner, Lex::Mssql)
        );
        let (typed, cut) = {
            let owned: Vec<OwnedParam> = values.iter().map(OwnedParam::from_value).collect();
            let refs: Vec<&dyn ToSql> = owned.iter().map(OwnedParam::as_tosql).collect();
            let run = async {
                let fail = |e: tiberius::error::Error| {
                    FaucetError::Source(format!(
                        "mssql: could not read the type of the incremental cursor column \
                         {column:?}: {e}"
                    ))
                };
                let mut stream = conn.query(&probe, &refs).await.map_err(fail)?;
                let typed = stream
                    .columns()
                    .await
                    .map_err(fail)?
                    .unwrap_or_default()
                    .iter()
                    .map(|c| (c.name().to_string(), may_be_real(c.column_type())))
                    .collect::<Vec<_>>();
                stream.into_results().await.map_err(fail)?;
                Ok(typed)
            };
            self.bounded(&self.calls.get(), "describe", run, || {
                FaucetError::Source("MSSQL cursor-type probe timed out".into())
            })
            .await
        };
        if cut {
            self.recover(conn).await;
        }
        single_column(&typed?, column)
    }
}

/// Whether a `SELECT TOP 0` column may be single precision. TDS reports
/// every nullable float as `Floatn` and tiberius does not expose its width,
/// so `Floatn` counts as `real`: the bound `min(D, F)` is never above the
/// bookmark, so a `float(53)` column re-reads rows in `[F, D)`, never loses
/// one.
fn may_be_real(t: tiberius::ColumnType) -> bool {
    matches!(
        t,
        tiberius::ColumnType::Float4 | tiberius::ColumnType::Floatn
    )
}

/// Whether a `sp_describe_first_result_set` type is single precision:
/// `real`, which `float(1)` to `float(24)` also report.
fn is_real_type_name(name: &str) -> bool {
    let t = name.trim().to_ascii_lowercase();
    t == "real"
        || t.strip_prefix("float(")
            .and_then(|r| r.strip_suffix(')'))
            .and_then(|n| n.trim().parse::<u8>().ok())
            .is_some_and(|n| n <= 24)
}

/// The flag of the one column named `column` (case-insensitive); a missing
/// or repeated name is a config error.
fn single_column(columns: &[(String, bool)], column: &str) -> Result<bool, FaucetError> {
    let mut found = columns
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case(column));
    match (found.next(), found.next()) {
        (Some((_, flag)), None) => Ok(*flag),
        _ => Err(FaucetError::Config(format!(
            "mssql: incremental replication `column` {column:?} must name exactly one column \
             of the query's output"
        ))),
    }
}

/// Infallible bracket quoting for a shard key whose NUL-freeness was already
/// validated (via [`quote_ident_mssql`]) when the shard was applied/enumerated.
/// Interior `]` are doubled per T-SQL rules, preventing identifier injection.
fn bracket_quote(name: &str) -> String {
    format!("[{}]", name.replace(']', "]]"))
}

/// Incremental-replication context resolved for one run.
#[derive(Debug, Clone, PartialEq)]
struct IncrementalCtx {
    column: String,
    start: CursorBookmark,
}

/// Lower-case, trailing-space-insensitive, accent-insensitive text: at least as
/// coarse as the default collations' equality (R156).
fn accent_fold(s: &str) -> String {
    use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};
    // ASCII text is its own NFKD form and holds no combining marks.
    if s.is_ascii() {
        return s.trim_end_matches(' ').to_ascii_lowercase();
    }
    s.trim_end_matches(' ')
        .nfkd()
        .filter(|c| !is_combining_mark(*c))
        .flat_map(char::to_lowercase)
        .collect()
}

impl IncrementalCtx {
    fn tracker(&self) -> CursorTracker {
        CursorTracker::new(self.column.clone(), self.start.clone()).with_accent_fold(accent_fold)
    }
}

/// `inner` filtered to `column >= @P{n}` (the bookmark bound as the next
/// positional parameter), with the bind values extended to match; ordered by
/// the cursor when `ordered`. Full replication passes through unchanged.
fn cursor_wrap(
    inner: String,
    mut values: Vec<Value>,
    incr: Option<&IncrementalCtx>,
    ordered: bool,
) -> (String, Vec<Value>) {
    let Some(ctx) = incr else {
        return (inner, values);
    };
    let c = bracket_quote(&ctx.column);
    values.push(ctx.start.value.clone());
    let inner = terminate_for_subquery(&inner, Lex::Mssql);
    let filtered = format!(
        "SELECT * FROM ({inner}) AS q WHERE q.{c} >= @P{n}",
        n = values.len()
    );
    if ordered {
        (format!("{filtered} ORDER BY q.{c}"), values)
    } else {
        (filtered, values)
    }
}

/// Build the final query string, the ordered bind values, and (for incremental
/// runs) the client-side filter context.
///
/// Pure function (no pool) so it is unit-testable. Param order is:
/// `config.params` → context-substituted values → the incremental bookmark
/// (only when the query contains the `@bookmark` token). The `>=` cursor
/// filter around the query is added by [`cursor_wrap`].
fn build_query_and_params(
    config: &MssqlSourceConfig,
    context: &HashMap<String, Value>,
    start_bookmark: Option<&CursorBookmark>,
) -> (String, Vec<Value>, Option<IncrementalCtx>) {
    // Resolve parent-context placeholders to positional @P markers.
    let (mut query, mut values) = if context.is_empty() {
        (config.query.clone(), config.params.clone())
    } else {
        let (q, ctx_values) = faucet_core::util::substitute_context_bind_params(
            &config.query,
            context,
            config.params.len() + 1,
            |i| format!("@P{i}"),
        );
        let mut v = config.params.clone();
        v.extend(ctx_values);
        (q, v)
    };

    let incremental = match &config.replication {
        MssqlReplication::Full => None,
        MssqlReplication::Incremental {
            column,
            initial_value,
        } => {
            let start = start_bookmark
                .cloned()
                .unwrap_or_else(|| CursorBookmark::initial(initial_value.clone()));
            // Bind the cursor where the user wrote `@bookmark` too (e.g. in
            // a CTE); the outer `>=` filter always applies.
            // Only where it is code (not in a literal, comment or a longer
            // variable such as `@bookmark_old`, R157).
            let idx = values.len() + 1;
            let (bound, n) = faucet_core::util::sql_scan::replace_code_token(
                &query,
                BOOKMARK_TOKEN,
                faucet_core::util::sql_scan::Lex::Mssql,
                |_| format!("@P{idx}"),
            );
            if n > 0 {
                query = bound;
                values.push(start.value.clone());
            }
            Some(IncrementalCtx {
                column: column.clone(),
                start,
            })
        }
    };

    (query, values, incremental)
}

fn more_than_one_result_set() -> FaucetError {
    FaucetError::Source(
        "mssql query returned more than one result set; faucet reads exactly one — merge them \
         with UNION ALL or select the one you need"
            .into(),
    )
}

/// The only result set of a buffered read: a later set is tolerated when it
/// is empty (a procedure's trailing status set) and refused when it holds rows.
fn single_result_set(mut sets: Vec<Vec<tiberius::Row>>) -> Result<Vec<tiberius::Row>, FaucetError> {
    if sets.iter().skip(1).any(|s| !s.is_empty()) {
        return Err(more_than_one_result_set());
    }
    Ok(if sets.is_empty() {
        Vec::new()
    } else {
        sets.swap_remove(0)
    })
}

/// Owned bind parameter, so the borrowed `&dyn ToSql` slice handed to
/// `tiberius` outlives nothing it shouldn't.
enum OwnedParam {
    I64(i64),
    F64(f64),
    Bool(bool),
    Str(String),
    Null(Option<i32>),
}

impl OwnedParam {
    fn from_value(v: &Value) -> Self {
        match v {
            Value::String(s) => OwnedParam::Str(s.clone()),
            Value::Number(n) if n.is_i64() => OwnedParam::I64(n.as_i64().unwrap()),
            // A `u64` above `i64::MAX` cannot be represented as a tiberius `i64`
            // bind value (SQL Server has no unsigned 64-bit type). The previous
            // `as i64` wrapped it to a negative number (e.g. u64::MAX -> -1),
            // silently matching the wrong rows. Bind the exact decimal digits as
            // a string instead — SQL Server implicitly converts it to the
            // column's numeric type for comparison, preserving the value (F41).
            Value::Number(n) if n.is_u64() => OwnedParam::Str(n.as_u64().unwrap().to_string()),
            Value::Number(n) => OwnedParam::F64(n.as_f64().unwrap_or(0.0)),
            Value::Bool(b) => OwnedParam::Bool(*b),
            Value::Null => OwnedParam::Null(None),
            other => OwnedParam::Str(other.to_string()),
        }
    }

    fn as_tosql(&self) -> &dyn ToSql {
        match self {
            OwnedParam::I64(v) => v,
            OwnedParam::F64(v) => v,
            OwnedParam::Bool(v) => v,
            OwnedParam::Str(v) => v,
            OwnedParam::Null(v) => v,
        }
    }
}

/// One flattened `INFORMATION_SCHEMA.COLUMNS` row used by
/// [`Source::discover`]: `(schema, table, column, data_type, is_nullable)`.
type CatalogRow = (String, String, String, String, bool);

/// Group flattened catalog rows (ordered by schema, table, ordinal position)
/// into one [`DatasetDescriptor`](faucet_core::DatasetDescriptor) per table,
/// merging in per-table row estimates keyed by `(schema, table)`. Pure —
/// unit-testable without a live server. `quote` is the dialect's identifier
/// quoter ([`bracket_quote`] for T-SQL).
fn descriptors_from_catalog(
    rows: Vec<CatalogRow>,
    estimates: &HashMap<(String, String), u64>,
    quote: fn(&str) -> String,
) -> Vec<faucet_core::DatasetDescriptor> {
    /// In-progress per-table accumulator: `(schema, table, columns)`.
    type PendingTable = (String, String, Vec<(String, Value)>);

    let mut out: Vec<faucet_core::DatasetDescriptor> = Vec::new();
    let mut current: Option<PendingTable> = None;

    let flush = |cur: Option<PendingTable>, out: &mut Vec<faucet_core::DatasetDescriptor>| {
        if let Some((schema, table, cols)) = cur {
            let est = estimates.get(&(schema.clone(), table.clone())).copied();
            let query = format!("SELECT * FROM {}.{}", quote(&schema), quote(&table));
            let mut d = faucet_core::DatasetDescriptor::new(
                format!("{schema}.{table}"),
                "table",
                serde_json::json!({ "query": query }),
            )
            .with_schema(faucet_core::columns_to_schema(cols));
            if let Some(n) = est {
                d = d.with_estimated_rows(n);
            }
            out.push(d);
        }
    };

    for (schema, table, column, data_type, is_nullable) in rows {
        let same = current
            .as_ref()
            .is_some_and(|(s, t, _)| *s == schema && *t == table);
        if !same {
            flush(current.take(), &mut out);
            current = Some((schema, table, Vec::new()));
        }
        // DECIMAL/NUMERIC/MONEY are emitted as exact decimal strings.
        let exact_decimal = ["decimal", "numeric", "money", "smallmoney"]
            .contains(&data_type.to_ascii_lowercase().as_str());
        let mut fragment = if exact_decimal {
            serde_json::json!({ "type": "string" })
        } else {
            faucet_core::sql_type_to_json_schema(&data_type)
        };
        if is_nullable {
            fragment = faucet_core::nullable_type(fragment);
        }
        if let Some((_, _, cols)) = current.as_mut() {
            cols.push((column, fragment));
        }
    }
    flush(current, &mut out);
    out
}

/// The next item of a row stream, failing when none arrives within `idle`:
/// `statement_timeout_secs` bounds every wait for a row, not only the first.
async fn next_row<S, T, E>(stream: &mut S, idle: Option<Duration>) -> Result<Option<T>, FaucetError>
where
    S: futures::TryStream<Ok = T, Error = E> + Unpin,
    E: std::fmt::Display,
{
    let next = match idle {
        Some(t) => tokio::time::timeout(t, stream.try_next())
            .await
            .map_err(|_| {
                FaucetError::Source(format!(
                    "MSSQL row stream: no row within statement_timeout_secs ({}s)",
                    t.as_secs()
                ))
            })?,
        None => stream.try_next().await,
    };
    next.map_err(|e| FaucetError::Source(format!("MSSQL row stream failed: {e}")))
}

/// Derive a default state-store key from the connection host + a query
/// fingerprint, stable across runs.
fn default_state_key(config: &MssqlSourceConfig) -> String {
    // Fixed FNV-1a: the key is durable and `DefaultHasher` is not stable across Rust releases.
    let fingerprint = faucet_core::shard::shard_hash(&config.query);
    format!(
        "mssql:{}:{fingerprint:016x}",
        config.connection.scope_label()
    )
}

/// The logical type of a column of SQL Server type `ty`, as this source
/// renders it (#955): `MONEY` is read exactly as `DECIMAL(19,4)`.
fn declared_type(ty: &str) -> faucet_core::LogicalType {
    use faucet_core::LogicalType as L;
    let lower = ty.trim().to_ascii_lowercase();
    match lower.as_str() {
        "money" => L::Decimal {
            precision: Some(19),
            scale: Some(4),
        },
        "smallmoney" => L::Decimal {
            precision: Some(10),
            scale: Some(4),
        },
        "timestamp" | "rowversion" => L::Bytes,
        _ if lower.starts_with("time") && !lower.starts_with("timestamp") => L::Time,
        _ => L::from_sql_type(ty, None, None).unwrap_or(L::String),
    }
}

#[async_trait]
impl Source for MssqlSource {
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
        if matches!(self.config.replication, MssqlReplication::Full) {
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

    /// `columnar: true` asks for scalar batches; the pipeline says why it does
    /// not take them when it cannot.
    fn scalar_batches_requested(&self) -> bool {
        self.config.columnar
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
            !matches!(self.config.replication, MssqlReplication::Full),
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

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(MssqlSourceConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "mssql"
    }

    fn dataset_uri(&self) -> String {
        let conn = self
            .config
            .connection
            .connection_url
            .as_deref()
            .or(self.config.connection.connection_string.as_deref())
            .unwrap_or("");
        format!(
            "{}?query={}",
            faucet_core::redact_uri_credentials(conn),
            self.config.query
        )
    }

    fn state_key(&self) -> Option<String> {
        match &self.config.replication {
            MssqlReplication::Full => None,
            MssqlReplication::Incremental { .. } => Some(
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

    async fn check(&self, ctx: &CheckContext) -> Result<CheckReport, FaucetError> {
        let started = std::time::Instant::now();
        let probe = match tokio::time::timeout(ctx.timeout, self.pool.get()).await {
            Ok(Ok(_conn)) => Probe::pass("connect", started.elapsed()),
            Ok(Err(e)) => Probe::fail_hint(
                "connect",
                started.elapsed(),
                e.to_string(),
                "check connection_url / credentials / TLS / that the server is reachable",
            ),
            Err(_) => Probe::fail_hint(
                "connect",
                started.elapsed(),
                "timed out",
                "check connection_url / credentials / TLS / that the server is reachable",
            ),
        };
        Ok(CheckReport::single(probe))
    }

    fn capabilities(&self) -> faucet_core::Capabilities {
        faucet_core::Capabilities::of_source(self)
            .to_builder()
            .range_read(true)
            .declared_columns(true)
            .scalar_columnar(
                cfg!(feature = "arrow")
                    && self.config.columnar
                    && self.config.batch_size != 0
                    && matches!(self.config.replication, MssqlReplication::Full),
            )
            .build()
    }

    /// The query's columns from `sp_describe_first_result_set` (#955); `None`
    /// when SQL Server cannot describe it.
    async fn declared_columns(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Option<faucet_core::DeclaredColumns>, FaucetError> {
        let start = self.current_start();
        let (query, values, _) = build_query_and_params(&self.config, context, start.as_ref());
        let decl = money::param_declarations(&values);
        let mut conn = self.checkout().await?;
        let (out, cut) = self
            .bounded(
                &self.calls.get(),
                "describe",
                async { Ok(money::describe(&mut conn, &query, &decl).await) },
                || FaucetError::Source("MSSQL result-shape probe timed out".into()),
            )
            .await;
        if cut {
            self.recover(&mut conn).await;
        }
        let Ok(columns) = out? else {
            return Ok(None);
        };
        Ok(Some(faucet_core::DeclaredColumns::new(
            columns.into_iter().filter_map(|c| {
                let t = declared_type(c.type_name.as_deref().unwrap_or(""));
                c.name.map(|n| faucet_core::DeclaredColumn::new(n, t, true))
            }),
        )))
    }

    fn supports_discover(&self) -> bool {
        true
    }

    /// Enumerate every base table visible to the connection, with column
    /// types from `INFORMATION_SCHEMA.COLUMNS` and a row estimate from
    /// `sys.partitions` (catalog metadata only — no data scan). The estimate
    /// query degrades gracefully: when the `sys.*` views aren't readable
    /// (permissions), tables are returned without estimates rather than
    /// failing discovery.
    async fn discover(&self) -> Result<Vec<faucet_core::DatasetDescriptor>, FaucetError> {
        const CATALOG_SQL: &str = "SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME, \
                c.DATA_TYPE, c.IS_NULLABLE \
           FROM INFORMATION_SCHEMA.COLUMNS c \
           JOIN INFORMATION_SCHEMA.TABLES t \
             ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME \
          WHERE t.TABLE_TYPE = 'BASE TABLE' \
          ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION";
        // Heap (index_id 0) or clustered-index (index_id 1) partitions carry
        // the table's row count; secondary indexes would double-count.
        const ESTIMATE_SQL: &str = "SELECT s.name AS sch, o.name AS tbl, SUM(p.rows) AS est \
           FROM sys.objects o \
           JOIN sys.schemas s ON s.schema_id = o.schema_id \
           JOIN sys.partitions p ON p.object_id = o.object_id AND p.index_id IN (0, 1) \
          WHERE o.type = 'U' \
          GROUP BY s.name, o.name";

        let map_err = |e: tiberius::error::Error| {
            FaucetError::Source(format!("mssql: catalog discovery failed: {e}"))
        };

        let mut conn = self.checkout().await?;

        let rows = {
            let run = async {
                conn.query(CATALOG_SQL, &[])
                    .await
                    .map_err(map_err)?
                    .into_first_result()
                    .await
                    .map_err(map_err)
            };
            {
                let (out, cut) = self
                    .bounded(&self.calls.get(), "query", run, || {
                        FaucetError::Source("mssql: catalog discovery timed out".into())
                    })
                    .await;
                if cut {
                    self.recover(&mut conn).await;
                }
                out?
            }
        };

        let mut catalog: Vec<CatalogRow> = Vec::with_capacity(rows.len());
        for row in &rows {
            let v = row_to_json(row)?;
            let decode = |col: &str| -> Result<String, FaucetError> {
                v.get(col)
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .ok_or_else(|| {
                        FaucetError::Source(format!("mssql: catalog decode failed ({col})"))
                    })
            };
            catalog.push((
                decode("TABLE_SCHEMA")?,
                decode("TABLE_NAME")?,
                decode("COLUMN_NAME")?,
                decode("DATA_TYPE")?,
                // Absent/odd IS_NULLABLE over-approximates to nullable.
                decode("IS_NULLABLE")
                    .map(|s| s.eq_ignore_ascii_case("YES"))
                    .unwrap_or(true),
            ));
        }

        let mut estimates: HashMap<(String, String), u64> = HashMap::new();
        let est_rows = {
            let run = async {
                conn.query(ESTIMATE_SQL, &[])
                    .await
                    .map_err(map_err)?
                    .into_first_result()
                    .await
                    .map_err(map_err)
            };
            {
                let (out, cut) = self
                    .bounded(&self.calls.get(), "query", run, || {
                        FaucetError::Source("mssql: catalog discovery timed out".into())
                    })
                    .await;
                if cut {
                    self.recover(&mut conn).await;
                }
                out
            }
        };
        match est_rows {
            Ok(rows) => {
                for row in &rows {
                    if let Ok(v) = row_to_json(row)
                        && let (Some(sch), Some(tbl)) = (v["sch"].as_str(), v["tbl"].as_str())
                        && let Some(est) = v["est"].as_i64()
                        && est >= 0
                    {
                        estimates.insert((sch.to_string(), tbl.to_string()), est as u64);
                    }
                }
            }
            // Permissions on sys.* vary by principal — estimates are
            // best-effort metadata, never worth failing discovery over.
            Err(e) => tracing::debug!(
                error = %e,
                "mssql: row-estimate query failed; discovery continues without estimates"
            ),
        }

        const KEY_SQL: &str = "SELECT tc.TABLE_SCHEMA + '.' + tc.TABLE_NAME AS name, \
                  k.COLUMN_NAME AS col \
             FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS tc \
             JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE k \
               ON k.CONSTRAINT_SCHEMA = tc.CONSTRAINT_SCHEMA \
              AND k.CONSTRAINT_NAME = tc.CONSTRAINT_NAME \
            WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY' \
            ORDER BY tc.TABLE_SCHEMA, tc.TABLE_NAME, k.ORDINAL_POSITION";
        let key_rows = {
            let run = async {
                conn.query(KEY_SQL, &[])
                    .await
                    .map_err(map_err)?
                    .into_first_result()
                    .await
                    .map_err(map_err)
            };
            {
                let (out, cut) = self
                    .bounded(&self.calls.get(), "query", run, || {
                        FaucetError::Source("mssql: primary-key discovery timed out".into())
                    })
                    .await;
                if cut {
                    self.recover(&mut conn).await;
                }
                out?
            }
        };
        let mut keys: Vec<(String, String)> = Vec::with_capacity(key_rows.len());
        for row in &key_rows {
            let v = row_to_json(row)?;
            if let (Some(name), Some(col)) = (v["name"].as_str(), v["col"].as_str()) {
                keys.push((name.to_string(), col.to_string()));
            }
        }

        Ok(faucet_core::attach_primary_keys(
            descriptors_from_catalog(catalog, &estimates, bracket_quote),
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
    ///
    /// The base query is resolved through the same query builder as a normal
    /// fetch first, so a `@bookmark` token (incremental replication) is bound
    /// rather than left dangling — bounds are then computed over the
    /// not-yet-synced slice, which is exactly the data the shards will read.
    async fn enumerate_shards(&self, target: usize) -> Result<Vec<ShardSpec>, FaucetError> {
        let Some(shard_cfg) = &self.config.shard else {
            return Ok(vec![ShardSpec::whole()]);
        };

        let start = self.current_start();
        let (inner, mut values, incr) =
            build_query_and_params(&self.config, &HashMap::new(), start.as_ref());
        let mut conn = self.checkout().await?;
        let wrap = self
            .bound_cursor(&mut conn, &inner, &mut values, incr.as_ref())
            .await?;
        let (inner, values) = cursor_wrap(inner, values, wrap.as_ref(), false);
        let key = quote_ident_mssql(&shard_cfg.key)?;
        let bounds_sql = pk_bounds_query(&inner, &key, "BIGINT");

        let rows = {
            let owned: Vec<OwnedParam> = values.iter().map(OwnedParam::from_value).collect();
            let refs: Vec<&dyn ToSql> = owned.iter().map(OwnedParam::as_tosql).collect();
            let run = async {
                conn.query(&bounds_sql, &refs)
                    .await
                    .map_err(|e| {
                        FaucetError::Source(format!(
                            "mssql: failed to compute shard bounds for key {:?} \
                             (it must be an integer-typed column, and the query must \
                             not end in a top-level ORDER BY): {e}",
                            shard_cfg.key
                        ))
                    })?
                    .into_first_result()
                    .await
                    .map_err(|e| {
                        FaucetError::Source(format!(
                            "mssql: failed to compute shard bounds for key {:?} \
                             (it must be an integer-typed column, and the query must \
                             not end in a top-level ORDER BY): {e}",
                            shard_cfg.key
                        ))
                    })
            };
            {
                let (out, cut) = self
                    .bounded(&self.calls.get(), "query", run, || {
                        FaucetError::Source("MSSQL shard-bounds query timed out".into())
                    })
                    .await;
                if cut {
                    self.recover(&mut conn).await;
                }
                out?
            }
        };

        let Some(row) = rows.first() else {
            return Ok(vec![ShardSpec::whole()]);
        };
        let decoded = row_to_json(row)?;
        Ok(pk_shards_from_bounds(
            &shard_cfg.key,
            decoded["lo"].as_i64(),
            decoded["hi"].as_i64(),
            target,
        ))
    }

    /// Narrow this source to a single PK-range shard. The whole-dataset shard
    /// clears any applied range (streams the full query).
    async fn apply_shard(&self, shard: &ShardSpec) -> Result<(), FaucetError> {
        let bounds = parse_pk_shard(shard, "mssql")?;
        if let Some(b) = &bounds {
            // Validate the key now (NUL check) so `bracket_quote` in the hot
            // wrap path stays infallible.
            quote_ident_mssql(&b.key)?;
        }
        *self.applied_shard.lock().expect("shard mutex poisoned") = bounds;
        Ok(())
    }
}

impl MssqlSource {
    fn read_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        scalar_batches: bool,
    ) -> faucet_core::forward::__forward::Pages<'a, ReadPage> {
        let batch_size = self.config.batch_size;
        let chunk = if batch_size == 0 {
            usize::MAX
        } else {
            batch_size
        };
        let cap = if batch_size == 0 { 1024 } else { batch_size };
        let start = self.current_start();
        let (query, values, incr) = build_query_and_params(&self.config, context, start.as_ref());

        Box::pin(async_stream::try_stream! {
            let mut conn = self.checkout().await?;

            let (planned, described) = {
                let (out, cut) = self.bounded(&self.calls.get(), "describe", async { Ok(money::plan(&mut conn, &query, &values).await) }, || FaucetError::Source("MSSQL result-shape probe timed out".into())).await;
                if cut {
                    self.recover(&mut conn).await;
                }
                out?
            };
            let query = self.shard_wrap(money::resolve(query, planned, &self.money_warned));
            #[cfg(not(feature = "arrow"))]
            let _ = (&described, scalar_batches);
            let mut values = values;
            let wrap = self.bound_cursor(&mut conn, &query, &mut values, incr.as_ref()).await?;
            let (query, values) = cursor_wrap(query, values, wrap.as_ref(), true);
            let mut tracker = incr.as_ref().map(IncrementalCtx::tracker);
            #[cfg(feature = "arrow")]
            let mut scalar: Option<faucet_core::columnar::scalar::ScalarPager> = None;
            #[cfg(feature = "arrow")]
            let mut decide_format = scalar_batches && tracker.is_none();
            #[cfg(feature = "arrow")]
            let calls = self.calls.get();

            // Scope the borrowed param slice to the query() call — the
            // QueryStream borrows the connection, not the params.
            let mut buffer: Vec<Value> = Vec::with_capacity(cap);
            let mut total = 0usize;

            // The query and its row stream borrow the connection; a call cut
            // short leaves the block with the error, and the connection is
            // replaced once the borrow has ended.
            let mut cut_short = false;
            let failure: Option<FaucetError> = 'read: {
                let (started, cut) = {
                    let owned: Vec<OwnedParam> = values.iter().map(OwnedParam::from_value).collect();
                    let refs: Vec<&dyn ToSql> = owned.iter().map(OwnedParam::as_tosql).collect();
                    let query_fut = conn.query(&query, &refs);
                    self.bounded(
                        &self.calls.get(),
                        "query",
                        async {
                            query_fut
                                .await
                                .map_err(|e| FaucetError::Source(format!("MSSQL query failed: {e}")))
                        },
                        || FaucetError::Source("MSSQL query timed out".into()),
                    )
                    .await
                };
                let mut stream = match started {
                    Ok(stream) => stream,
                    Err(e) => {
                        cut_short = cut;
                        break 'read Some(e);
                    }
                };

                // `statement_timeout_secs` bounds every wait for a row, not
                // only the first; a row read is not a round trip of its own.
                let steps = self.calls.get().with_roundtrip_metering(false);
                let idle = self.config.statement_timeout_secs;
                // Result sets seen so far; a second one that yields a row is
                // refused (the buffered path refuses it too, R158).
                let mut sets_seen = 0usize;
                loop {
                    let (next, cut) = self
                        .bounded(&steps, "query", next_row(&mut stream, None), || {
                            FaucetError::Source(format!(
                                "MSSQL row stream: no row within statement_timeout_secs ({idle}s)"
                            ))
                        })
                        .await;
                    let item = match next {
                        Ok(Some(item)) => item,
                        Ok(None) => break 'read None,
                        Err(e) => {
                            cut_short = cut;
                            break 'read Some(e);
                        }
                    };
                    let row = match item {
                        QueryItem::Row(row) => row,
                        QueryItem::Metadata(_) => {
                            sets_seen += 1;
                            continue;
                        }
                    };
                    if sets_seen > 1 {
                        Err(more_than_one_result_set())?;
                    }
                    #[cfg(feature = "arrow")]
                    {
                        if decide_format {
                            decide_format = false;
                            match crate::columnar::start(described.as_deref(), &row, batch_size) {
                                crate::columnar::Start::Scalar(pager) => scalar = Some(pager),
                                crate::columnar::Start::Rows(reason) => {
                                    note_fallback(&calls, reason, "the statement has no exact scalar column shape");
                                }
                            }
                        }
                        if let Some(pager) = scalar.as_mut() {
                            let page = if pager.is_scalar() {
                                let demotion = crate::columnar::feed_row(pager, &row)?;
                                note_demotion(&calls, demotion);
                                pager.end_row()?
                            } else {
                                pager.push_record(row_to_json(&row)?)?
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
                    let record = row_to_json(&row)?;
                    if let Some(t) = tracker.as_mut() {
                        t.resolve_column(&record)?;
                    }
                    if tracker.as_mut().is_none_or(|t| t.admit(&record)) {
                        buffer.push(record);
                    }
                    if buffer.len() >= chunk {
                        let page = std::mem::replace(&mut buffer, Vec::with_capacity(cap));
                        total += page.len();
                        let bookmark = tracker.as_ref().map(|t| t.bookmark().to_value());
                        yield ReadPage::Rows(StreamPage { records: page, bookmark });
                    }
                }
            };
            if let Some(e) = failure {
                if cut_short {
                    self.recover(&mut conn).await;
                }
                Err(e)?;
            }

            // The scalar pager's last page (rows read on it are flushed here).
            #[cfg(feature = "arrow")]
            if let Some(pager) = scalar.as_mut() {
                let last = pager.finish()?;
                if let Some(page) = last {
                    total += match &page {
                        faucet_core::columnar::ScalarReadPage::Rows(p) => p.records.len(),
                        faucet_core::columnar::ScalarReadPage::Batch(p) => p.num_rows(),
                    };
                    yield ReadPage::from(page);
                }
            }

            // In incremental mode every page carries the position after its
            // last row (the final page carries one even when empty).
            if !buffer.is_empty() || tracker.is_some() {
                total += buffer.len();
                let bookmark = tracker.as_ref().map(|t| t.bookmark().to_value());
                yield ReadPage::Rows(StreamPage { records: buffer, bookmark });
            }
            if let Some(missing) = tracker.as_ref().map(CursorTracker::missing).filter(|n| *n > 0) {
                tracing::warn!(
                    missing,
                    "MSSQL incremental read: rows without a cursor value were emitted \
                     without moving the bookmark"
                );
            }

            tracing::info!(rows = total, query = %self.config.query, "MSSQL source stream complete");
        })
    }

    /// Every page of an incremental read, and its last bookmark.
    async fn collect_incremental(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        let mut pages = self.stream_pages(context, 0);
        let mut records = Vec::new();
        let mut bookmark = None;
        while let Some(page) = pages.try_next().await? {
            records.extend(page.records);
            bookmark = page.bookmark.or(bookmark);
        }
        Ok((records, bookmark))
    }

    /// Run a full-replication query and return all decoded rows. Used by the
    /// non-streaming convenience methods.
    async fn collect_all(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let (query, values, _) = build_query_and_params(&self.config, context, None);

        let mut conn = self.checkout().await?;

        let (planned, _) = {
            let (out, cut) = self
                .bounded(
                    &self.calls.get(),
                    "describe",
                    async { Ok(money::plan(&mut conn, &query, &values).await) },
                    || FaucetError::Source("MSSQL result-shape probe timed out".into()),
                )
                .await;
            if cut {
                self.recover(&mut conn).await;
            }
            out?
        };
        let query = self.shard_wrap(money::resolve(query, planned, &self.money_warned));

        let rows = {
            let owned: Vec<OwnedParam> = values.iter().map(OwnedParam::from_value).collect();
            let refs: Vec<&dyn ToSql> = owned.iter().map(OwnedParam::as_tosql).collect();
            let run = async {
                conn.query(&query, &refs)
                    .await
                    .map_err(|e| FaucetError::Source(format!("MSSQL query failed: {e}")))?
                    .into_results()
                    .await
                    .map_err(|e| FaucetError::Source(format!("MSSQL result read failed: {e}")))
                    .and_then(single_result_set)
            };
            {
                let (out, cut) = self
                    .bounded(&self.calls.get(), "query", run, || {
                        FaucetError::Source("MSSQL query timed out".into())
                    })
                    .await;
                if cut {
                    self.recover(&mut conn).await;
                }
                out?
            }
        };

        let mut records = Vec::with_capacity(rows.len());
        for row in &rows {
            records.push(row_to_json(row)?);
        }

        Ok(records)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::shard::plan_pk_shards;
    use serde_json::json;

    #[test]
    fn a_bookmark_written_with_the_old_fraction_spelling_resumes_without_loss() {
        use faucet_core::replication::cursor::{CursorBookmark, CursorTracker};
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../conformance/tests/fixtures/state/mssql-temporal-cursor-v1.json");
        let stored: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let start = CursorBookmark::from_state(stored).unwrap();
        assert_eq!(start.value, json!("2024-02-22T02:00:00.123456700"));
        // what `bound_cursor` binds: the seven-digit spelling SQL Server takes
        let accepted = faucet_common_mssql::temporal::accept_old_bookmark_spelling(&start.value);
        assert_eq!(accepted, json!("2024-02-22T02:00:00.1234567"));
        let resumed = CursorBookmark {
            value: accepted,
            boundary: start.boundary.clone(),
        };
        let mut tracker = CursorTracker::new("ts", resumed);
        // the rows at the boundary come back in the new spelling: their fingerprints
        // differ from the stored one, so they are emitted again (a duplicate, never a skip)
        let at = json!({"id": 1, "ts": "2024-02-22T02:00:00.1234567"});
        let after = json!({"id": 2, "ts": "2024-02-22T02:00:00.1234568"});
        assert!(
            tracker.admit(&at),
            "a boundary row must be re-emitted, not lost"
        );
        assert!(tracker.admit(&after));
        assert_eq!(
            tracker.bookmark().value,
            json!("2024-02-22T02:00:00.1234568")
        );
    }

    #[test]
    fn a_lone_empty_result_set_reads_as_no_rows() {
        assert!(single_result_set(vec![Vec::new()]).unwrap().is_empty());
        assert!(single_result_set(Vec::new()).unwrap().is_empty());
        assert!(
            single_result_set(vec![Vec::new(), Vec::new()])
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn single_precision_type_names() {
        for t in ["real", " REAL ", "float(24)", "float(1)", "FLOAT( 7 )"] {
            assert!(is_real_type_name(t), "{t}");
        }
        for t in [
            "float",
            "float(25)",
            "float(53)",
            "decimal(10,2)",
            "float(x)",
            "int",
        ] {
            assert!(!is_real_type_name(t), "{t}");
        }
    }

    #[test]
    fn a_nullable_float_of_unknown_width_may_be_real() {
        use tiberius::ColumnType as T;
        assert!(may_be_real(T::Float4));
        assert!(may_be_real(T::Floatn));
        assert!(!may_be_real(T::Float8));
        assert!(!may_be_real(T::Decimaln));
    }

    #[test]
    fn the_cursor_column_matches_once_ignoring_case() {
        let cols = vec![("id".to_string(), false), ("C".to_string(), true)];
        assert!(single_column(&cols, "c").unwrap());
        assert!(!single_column(&cols, "ID").unwrap());
        assert!(matches!(
            single_column(&cols, "x"),
            Err(FaucetError::Config(_))
        ));
        let twice = vec![("c".to_string(), true), ("C".to_string(), false)];
        assert!(matches!(
            single_column(&twice, "c"),
            Err(FaucetError::Config(_))
        ));
    }

    fn full_cfg() -> MssqlSourceConfig {
        MssqlSourceConfig::new("mssql://sa:pw@db.example.com:1433/sales", "SELECT * FROM t")
    }

    #[test]
    fn owned_param_binds_large_u64_as_exact_string_not_wrapped_i64() {
        // F41: a u64 above i64::MAX must keep its exact value, not wrap to a
        // negative i64 (`u64::MAX as i64 == -1`).
        let big = u64::MAX; // 18446744073709551615 > i64::MAX
        match OwnedParam::from_value(&json!(big)) {
            OwnedParam::Str(s) => assert_eq!(s, big.to_string()),
            OwnedParam::I64(v) => panic!("u64::MAX bound as wrapped i64 {v}"),
            _ => panic!("expected a string-bound param for a large u64"),
        }
        // A u64 that still fits i64 keeps the native integer binding.
        match OwnedParam::from_value(&json!(42u64)) {
            OwnedParam::I64(v) => assert_eq!(v, 42),
            _ => panic!("small u64 should bind as i64"),
        }
        // i64::MAX itself is representable as i64.
        match OwnedParam::from_value(&json!(i64::MAX)) {
            OwnedParam::I64(v) => assert_eq!(v, i64::MAX),
            _ => panic!("i64::MAX should bind as i64"),
        }
    }

    #[test]
    fn build_full_returns_query_and_params_unchanged() {
        let mut cfg = full_cfg();
        cfg.params = vec![json!(1), json!("x")];
        let (q, v, incr) = build_query_and_params(&cfg, &HashMap::new(), None);
        assert_eq!(q, "SELECT * FROM t");
        assert_eq!(v, vec![json!(1), json!("x")]);
        assert!(incr.is_none());
    }

    #[test]
    fn build_incremental_binds_bookmark_token() {
        let cfg = MssqlSourceConfig {
            query: "SELECT * FROM t WHERE updated_at >= @bookmark".into(),
            replication: MssqlReplication::Incremental {
                column: "updated_at".into(),
                initial_value: json!("1970-01-01"),
            },
            ..full_cfg()
        };
        let (q, v, incr) = build_query_and_params(&cfg, &HashMap::new(), None);
        assert_eq!(q, "SELECT * FROM t WHERE updated_at >= @P1");
        assert_eq!(v, vec![json!("1970-01-01")]);
        assert_eq!(
            incr,
            Some(IncrementalCtx {
                column: "updated_at".into(),
                start: CursorBookmark::initial(json!("1970-01-01"))
            })
        );
    }

    #[test]
    fn a_bookmark_token_in_a_literal_or_a_longer_variable_is_not_bound() {
        // R157
        let cfg = MssqlSourceConfig {
            query: "SELECT '@bookmark' AS lit, @bookmark_old AS old FROM t WHERE ts >= @bookmark"
                .into(),
            replication: MssqlReplication::Incremental {
                column: "ts".into(),
                initial_value: json!(1),
            },
            ..full_cfg()
        };
        let (q, v, _) = build_query_and_params(&cfg, &HashMap::new(), None);
        assert!(
            q.contains("'@bookmark'") && q.contains("@bookmark_old"),
            "{q}"
        );
        assert!(q.contains("ts >= @P1"), "{q}");
        assert_eq!(v, vec![json!(1)]);
    }

    #[test]
    fn build_incremental_uses_stored_bookmark_over_initial() {
        let cfg = MssqlSourceConfig {
            query: "SELECT * FROM t WHERE c >= @bookmark".into(),
            params: vec![json!("p0")],
            replication: MssqlReplication::Incremental {
                column: "c".into(),
                initial_value: json!(0),
            },
            ..full_cfg()
        };
        let stored = CursorBookmark::initial(json!(500));
        let (q, v, incr) = build_query_and_params(&cfg, &HashMap::new(), Some(&stored));
        // bookmark bound after the one configured param → @P2
        assert_eq!(q, "SELECT * FROM t WHERE c >= @P2");
        assert_eq!(v, vec![json!("p0"), json!(500)]);
        assert_eq!(incr.unwrap().start.value, json!(500));
    }

    #[test]
    fn build_incremental_without_token_still_returns_filter_ctx() {
        let cfg = MssqlSourceConfig {
            query: "SELECT * FROM t".into(),
            replication: MssqlReplication::Incremental {
                column: "c".into(),
                initial_value: json!(0),
            },
            ..full_cfg()
        };
        let (q, v, incr) = build_query_and_params(&cfg, &HashMap::new(), None);
        assert_eq!(q, "SELECT * FROM t");
        assert!(v.is_empty());
        assert!(incr.is_some(), "the cursor filter must still run");
    }

    #[test]
    fn owned_param_classifies_json() {
        assert!(matches!(
            OwnedParam::from_value(&json!("s")),
            OwnedParam::Str(_)
        ));
        assert!(matches!(
            OwnedParam::from_value(&json!(7)),
            OwnedParam::I64(7)
        ));
        assert!(matches!(
            OwnedParam::from_value(&json!(1.5)),
            OwnedParam::F64(_)
        ));
        assert!(matches!(
            OwnedParam::from_value(&json!(true)),
            OwnedParam::Bool(true)
        ));
        assert!(matches!(
            OwnedParam::from_value(&Value::Null),
            OwnedParam::Null(None)
        ));
        assert!(matches!(
            OwnedParam::from_value(&json!({"a":1})),
            OwnedParam::Str(_)
        ));
    }

    #[test]
    fn cursor_wrap_filters_with_ge_and_orders_by_the_cursor() {
        let ctx = IncrementalCtx {
            column: "up]d".into(),
            start: CursorBookmark::initial(json!(10)),
        };
        let (q, v) = cursor_wrap("SELECT * FROM t".into(), vec![json!("p")], Some(&ctx), true);
        assert_eq!(
            q,
            "SELECT * FROM (SELECT * FROM t\n) AS q WHERE q.[up]]d] >= @P2 ORDER BY q.[up]]d]"
        );
        assert_eq!(v, vec![json!("p"), json!(10)]);
        let (q, _) = cursor_wrap("SELECT 1".into(), vec![], Some(&ctx), false);
        assert!(!q.contains("ORDER BY"), "{q}");
        let (q, v) = cursor_wrap("SELECT 1".into(), vec![json!(1)], None, true);
        assert_eq!((q.as_str(), v), ("SELECT 1", vec![json!(1)]));
    }

    #[test]
    fn cursor_wrap_survives_a_trailing_comment_or_semicolon() {
        let ctx = IncrementalCtx {
            column: "c".into(),
            start: CursorBookmark::initial(json!(1)),
        };
        for q in [
            "SELECT * FROM t -- keep",
            "SELECT * FROM t;",
            "SELECT '--' FROM t /* x */",
        ] {
            let (w, _) = cursor_wrap(q.into(), vec![], Some(&ctx), true);
            assert!(w.contains("\n) AS q WHERE"), "{w}");
            assert!(!w.contains("keep") && !w.contains("/* x"), "{w}");
        }
    }

    #[test]
    fn tracker_keeps_rows_tied_at_the_bookmark() {
        // Run 1 emitted `a` at ts=10; `b` committed later with the same ts.
        // The `>=` read returns both; only `a` is dropped.
        let mut first = IncrementalCtx {
            column: "ts".into(),
            start: CursorBookmark::initial(json!(0)),
        }
        .tracker();
        let a = json!({"id": "a", "ts": 10});
        assert!(first.admit(&a));
        let ctx = IncrementalCtx {
            column: "ts".into(),
            start: CursorBookmark::from_state(first.bookmark().to_value()).unwrap(),
        };
        let mut second = ctx.tracker();
        assert!(!second.admit(&a));
        assert!(second.admit(&json!({"id": "b", "ts": 10})));
        assert!(second.admit(&json!({"id": "c", "ts": 11})));
    }

    #[tokio::test]
    async fn next_row_bounds_every_wait() {
        let mut ready = futures::stream::iter(vec![Ok::<u8, String>(1), Err("boom".into())]);
        assert_eq!(next_row(&mut ready, None).await.unwrap(), Some(1));
        let err = next_row(&mut ready, Some(Duration::from_secs(5)))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("boom"), "{err}");
        assert_eq!(next_row(&mut ready, None).await.unwrap(), None);
        let mut stuck = futures::stream::pending::<Result<u8, String>>();
        let err = next_row(&mut stuck, Some(Duration::from_millis(10)))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no row within"), "{err}");
    }

    #[test]
    fn default_state_key_is_stable_and_valid() {
        let cfg = full_cfg();
        let k1 = default_state_key(&cfg);
        let k2 = default_state_key(&cfg);
        assert_eq!(k1, k2);
        assert!(
            k1.starts_with(&format!("mssql:{}:", cfg.connection.scope_label())),
            "{k1}"
        );
        assert!(k1.contains(&format!("{:x}", faucet_core::shard::shard_hash(&cfg.query))));
        faucet_core::state::validate_state_key(&k1).expect("derived key must be valid");
    }

    #[test]
    fn derived_key_separates_databases_and_servers() {
        let mut a = full_cfg();
        a.connection.connection_url = Some("mssql://sa:pw@db.example.com:1433/a".into());
        let mut b = a.clone();
        b.connection.connection_url = Some("mssql://sa:pw@db.example.com:1433/b".into());
        assert_ne!(default_state_key(&a), default_state_key(&b));
        let fp = format!("{:016x}", faucet_core::shard::shard_hash(&a.query));
        assert_eq!(
            default_state_key(&a),
            format!("mssql:db.example.com_1433_a:{fp}")
        );

        let mut ado = full_cfg();
        ado.connection.connection_url = None;
        ado.connection.connection_string = Some("Server=tcp:h1,1433;Database=x".into());
        let mut ado2 = ado.clone();
        ado2.connection.connection_string = Some("Server=tcp:h2,1433;Database=x".into());
        assert_ne!(default_state_key(&ado), default_state_key(&ado2));
        faucet_core::state::validate_state_key(&default_state_key(&ado)).unwrap();
    }

    // dataset_uri is a pure-config method; the source requires a live SQL Server
    // pool to construct so we verify the logic directly.
    #[test]
    fn dataset_uri_redacts_connection_url() {
        let cfg = full_cfg();
        let conn = cfg
            .connection
            .connection_url
            .as_deref()
            .or(cfg.connection.connection_string.as_deref())
            .unwrap_or("");
        let uri = format!(
            "{}?query={}",
            faucet_core::redact_uri_credentials(conn),
            cfg.query
        );
        assert_eq!(
            uri,
            "mssql://db.example.com:1433/sales?query=SELECT * FROM t"
        );
    }

    // ── PK-range sharding (Mode B, #262) ─────────────────────────────────────

    #[test]
    fn shard_wrap_uses_bracket_quoting() {
        let spec = faucet_core::ShardSpec::new(
            "1",
            json!({"key": "id", "lo": 100, "hi": 200, "lo_unbounded": false, "hi_unbounded": false}),
        );
        let bounds = PkShardBounds::from_spec(&spec).unwrap();
        let sql = bounds.wrap("SELECT * FROM t", bracket_quote);
        assert!(sql.contains("(SELECT * FROM t) AS _faucet_shard"), "{sql}");
        assert!(sql.contains("[id] >= 100"), "bracket-quoted key: {sql}");
        assert!(sql.contains("[id] < 200"), "half-open upper bound: {sql}");
    }

    #[test]
    fn last_shard_wrap_covers_null_keys() {
        let shards = plan_pk_shards("id", 0, 99, 3);
        let last = PkShardBounds::from_spec(shards.last().unwrap()).unwrap();
        let sql = last.wrap("SELECT * FROM t", bracket_quote);
        assert!(
            sql.contains("[id] IS NULL"),
            "last shard must match NULL keys: {sql}"
        );
    }

    #[test]
    fn shard_wrap_preserves_positional_bind_markers() {
        // The @Pn markers of a resolved incremental query survive the wrap —
        // tiberius binds them by name, not by textual position.
        let cfg = MssqlSourceConfig {
            query: "SELECT * FROM t WHERE c >= @bookmark".into(),
            replication: MssqlReplication::Incremental {
                column: "c".into(),
                initial_value: json!(0),
            },
            ..full_cfg()
        };
        let (q, v, _incr) = build_query_and_params(&cfg, &HashMap::new(), None);
        let spec = faucet_core::ShardSpec::new(
            "0",
            json!({"key": "id", "lo": 0, "hi": 10, "lo_unbounded": false, "hi_unbounded": false}),
        );
        let wrapped = PkShardBounds::from_spec(&spec)
            .unwrap()
            .wrap(&q, bracket_quote);
        assert!(wrapped.contains("@P1"), "bind marker survives: {wrapped}");
        assert_eq!(v.len(), 1, "one bound value for the bookmark");
    }

    // ── discover: pure catalog-row grouping (#211) ───────────────────────────

    fn cat_row(s: &str, t: &str, c: &str, dt: &str, nullable: bool) -> CatalogRow {
        (s.into(), t.into(), c.into(), dt.into(), nullable)
    }

    #[test]
    fn descriptors_group_catalog_rows_per_table() {
        let rows = vec![
            cat_row("dbo", "orders", "id", "int", false),
            cat_row("dbo", "orders", "note", "nvarchar", true),
            cat_row("sales", "orders", "total", "decimal", false),
        ];
        let mut estimates = HashMap::new();
        estimates.insert(("dbo".to_string(), "orders".to_string()), 120u64);
        let ds = descriptors_from_catalog(rows, &estimates, bracket_quote);
        assert_eq!(ds.len(), 2, "same table name in two schemas = two datasets");

        assert_eq!(ds[0].name, "dbo.orders");
        assert_eq!(ds[0].kind, "table");
        assert_eq!(ds[0].estimated_rows, Some(120));
        assert_eq!(ds[0].config_patch["query"], "SELECT * FROM [dbo].[orders]");
        let schema = ds[0].schema.as_ref().unwrap();
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["properties"]["id"]["type"], "integer");
        assert_eq!(
            schema["properties"]["note"]["type"],
            json!(["string", "null"]),
            "nullable column"
        );

        // Estimate-merge miss: sales.orders has no sys.partitions entry.
        assert_eq!(ds[1].name, "sales.orders");
        assert_eq!(ds[1].estimated_rows, None, "missing estimate = no field");
        assert_eq!(
            ds[1].schema.as_ref().unwrap()["properties"]["total"]["type"],
            "string",
            "decimal is emitted as exact text"
        );
    }

    #[test]
    fn descriptors_quote_hostile_identifiers() {
        let rows = vec![cat_row("dbo", "wei]rd", "id", "int", false)];
        let ds = descriptors_from_catalog(rows, &HashMap::new(), bracket_quote);
        let q = ds[0].config_patch["query"].as_str().unwrap();
        assert_eq!(
            q, "SELECT * FROM [dbo].[wei]]rd]",
            "interior ] must be doubled"
        );
    }

    #[test]
    fn descriptors_empty_catalog_is_empty() {
        assert!(descriptors_from_catalog(Vec::new(), &HashMap::new(), bracket_quote).is_empty());
    }

    #[test]
    fn declared_types_follow_the_rendering() {
        use faucet_core::LogicalType as L;
        assert_eq!(
            declared_type("money"),
            L::Decimal {
                precision: Some(19),
                scale: Some(4)
            }
        );
        assert_eq!(
            declared_type("decimal(12,2)"),
            L::Decimal {
                precision: Some(12),
                scale: Some(2)
            }
        );
        assert_eq!(declared_type("datetime2(7)"), L::Timestamp { tz: false });
        assert_eq!(
            declared_type("datetimeoffset(7)"),
            L::Timestamp { tz: true }
        );
        assert_eq!(declared_type("time(7)"), L::Time);
        assert_eq!(declared_type("uniqueidentifier"), L::Uuid);
        assert_eq!(declared_type("bit"), L::Bool);
        assert_eq!(declared_type("nvarchar(50)"), L::String);
        assert_eq!(declared_type("xml"), L::String);
        assert_eq!(declared_type("timestamp"), L::Bytes);
    }
}
