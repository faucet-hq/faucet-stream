//! MySQL source implementation.

use crate::config::{BOOKMARK_TOKEN, MysqlReplication, MysqlSourceConfig};
use crate::plan::decode_row;
use async_trait::async_trait;
use faucet_core::io::{CallContext, CallSlot};
use faucet_core::replication::cursor::{CursorBookmark, CursorTracker};
use faucet_core::shard::{
    PkShardBounds, ShardSpec, parse_pk_shard, pk_bounds_query, pk_shards_from_bounds,
};
use faucet_core::{FaucetError, Stream, StreamPage};
use futures::{StreamExt, TryStreamExt};
use serde_json::Value;
use sqlx::mysql::MySqlPoolOptions;
use sqlx::{Column, MySqlPool, Row};
use std::pin::Pin;
use std::sync::Mutex;

/// A source that executes a SQL query against MySQL and returns rows as JSON.
pub struct MysqlSource {
    config: MysqlSourceConfig,
    pool: MySqlPool,
    /// Shard applied by the cluster coordinator (Mode B), if any. `None` (or the
    /// whole-dataset shard) means the full query is streamed. Stored behind a
    /// `Mutex` so `apply_shard(&self, …)` can record it before streaming.
    applied_shard: Mutex<Option<PkShardBounds>>,
    /// Columns already warned about under `json_big_numbers: string`.
    json_warned: Mutex<std::collections::HashSet<String>>,
    /// Bookmark loaded via [`Source::apply_start_bookmark`](faucet_core::Source::apply_start_bookmark).
    start_bookmark: Mutex<Option<Value>>,
    /// Backend-call context (#880): the run's deadline, cancel token and
    /// recorder. `read_timeout_secs` stays the per-read bound.
    calls: CallSlot,
    /// Test seam: demote a scalar read to rows after this many rows (see
    /// [`Self::demote_scalar_read_after_rows`]).
    #[cfg(feature = "arrow")]
    demote_after_rows: Option<usize>,
    /// Test seam: treat the statement's shape as changed after this many rows
    /// (see [`Self::change_scalar_shape_after_rows`]).
    #[cfg(feature = "arrow")]
    shape_change_after_rows: Option<usize>,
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
fn note_fallback(calls: &CallContext, reason: faucet_core::columnar::scalar::Reason, detail: &str) {
    calls.scalar_fallback(reason.as_str());
    faucet_core::columnar::scalar::log_fallback_once(calls, "mysql", reason, detail);
}

/// Count and log the one demotion of a statement's read.
#[cfg(feature = "arrow")]
fn note_demotion(calls: &CallContext, demotion: Option<faucet_core::columnar::scalar::Demotion>) {
    if let Some(d) = demotion {
        calls.scalar_fallback(d.reason.as_str());
        tracing::info!(
            row = d.row,
            column = %d.column,
            reason = d.reason.as_str(),
            "MySQL columnar read demoted to rows for the rest of the statement"
        );
    }
}

/// Whether `columnar: true` is asked of a build that cannot honour it.
#[cfg(not(feature = "arrow"))]
fn columnar_ignored(config: &MysqlSourceConfig) -> bool {
    config.columnar
}

/// Quote a MySQL identifier with backticks (MySQL's default identifier
/// quoting — double quotes require the non-default `ANSI_QUOTES` sql_mode).
/// Embedded backticks are doubled, preventing identifier injection.
fn quote_ident_mysql(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// The per-connection session setup: raise `net_write_timeout` so a slow sink
/// (the pipeline stops reading while it writes a page) does not make the
/// server abort the result stream. `None` keeps the server's setting.
fn session_setup_sql(net_write_timeout_secs: u64) -> Option<String> {
    (net_write_timeout_secs > 0)
        .then(|| format!("SET SESSION net_write_timeout = {net_write_timeout_secs}"))
}

impl MysqlSource {
    /// Create a new MySQL source. Establishes a connection pool.
    pub async fn new(config: MysqlSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;

        let net_write_timeout = config.net_write_timeout_secs;
        faucet_core::ensure_crypto_provider();
        let pool = MySqlPoolOptions::new()
            .max_connections(config.max_connections)
            .after_connect(move |conn, _meta| {
                Box::pin(async move {
                    if let Some(sql) = session_setup_sql(net_write_timeout) {
                        sqlx::Executor::execute(conn, sql.as_str()).await?;
                    }
                    Ok(())
                })
            })
            .connect(&config.connection_url)
            .await
            // Connect-time, so `Config` is deliberate and stays: this runs in
            // `new()` at registry-build time, before any data moves, which is
            // what lets `faucet validate` / `doctor` surface an unreachable or
            // misconfigured destination as a configuration problem. A failure
            // *mid-query* is a different thing entirely and is reported as
            // `FaucetError::Source` (#662) — the config was fine; the database
            // went away.
            .map_err(|e| FaucetError::Config(format!("MySQL connection failed: {e}")))?;

        #[cfg(not(feature = "arrow"))]
        if columnar_ignored(&config) {
            tracing::warn!(
                connector = "mysql",
                "columnar: true is ignored: this build has no `arrow` feature, so the read is on rows"
            );
        }

        Ok(Self {
            config,
            pool,
            applied_shard: Mutex::new(None),
            json_warned: Mutex::new(Default::default()),
            start_bookmark: Mutex::new(None),
            calls: CallSlot::new(CallContext::new().without_timeout()),
            #[cfg(feature = "arrow")]
            demote_after_rows: None,
            #[cfg(feature = "arrow")]
            shape_change_after_rows: None,
        })
    }

    /// Force a `columnar: true` read to demote to rows after `rows` rows of
    /// the statement, exactly as a cell outside its column's scalar kind
    /// does. For tests of the demoted read; never set in production.
    #[doc(hidden)]
    #[cfg(feature = "arrow")]
    #[must_use]
    pub fn demote_scalar_read_after_rows(mut self, rows: usize) -> Self {
        self.demote_after_rows = Some(rows);
        self
    }

    /// Make a `columnar: true` read see the statement's column shape change
    /// after `rows` rows, so the plan no longer matches and the rest is read on
    /// rows (the `Reason::Backend` demotion). For tests; never set in production.
    #[doc(hidden)]
    #[cfg(feature = "arrow")]
    #[must_use]
    pub fn change_scalar_shape_after_rows(mut self, rows: usize) -> Self {
        self.shape_change_after_rows = Some(rows);
        self
    }

    /// The cursor column and starting position of an incremental read.
    fn incremental_start(&self) -> Result<Option<(String, CursorBookmark)>, FaucetError> {
        let MysqlReplication::Incremental {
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
    /// context and `@bookmark` bound, sharded, then filtered to
    /// `column >= start`, with its bind values in marker order. A FLOAT
    /// cursor compares with [`faucet_core::fidelity::f32_cursor_bound`].
    async fn incremental_base(
        &self,
        context: &std::collections::HashMap<String, Value>,
        column: &str,
        start: &Value,
        sharded: bool,
    ) -> Result<(String, Vec<Value>), FaucetError> {
        let (query, probe_binds) = bind_bookmark(&self.config.query, context, start, false);
        let inner = self.shard_wrap_if(query, sharded);
        let bound = self.cursor_bound(&inner, column, start).await?;
        // A binary cursor's bookmark is the base64 text the read emitted; it
        // compares as the decoded bytes (R364), not as that text.
        let binary = self
            .is_binary_cursor(&inner, &probe_binds, column, &bound)
            .await?;
        let (query, mut binds) = bind_bookmark(&self.config.query, context, &bound, binary);
        binds.push(bound);
        Ok((
            cursor_filter(&self.shard_wrap_if(query, sharded), column, binary),
            binds,
        ))
    }

    /// Whether `column` is a real binary column (not a `_bin`-collated text
    /// one): only a string bookmark can be a base64-encoded byte cursor.
    async fn is_binary_cursor(
        &self,
        inner: &str,
        binds: &[Value],
        column: &str,
        bookmark: &Value,
    ) -> Result<bool, FaucetError> {
        use sqlx::{Column as _, Executor as _, TypeInfo as _};
        if !bookmark.is_string() {
            return Ok(false);
        }
        let described =
            self.calls
                .call_once(
                    "describe",
                    self.timed(self.config.read_timeout_secs, async {
                        (&self.pool).describe(inner).await.map_err(|e| {
                            FaucetError::Source(format!("mysql: describe failed: {e}"))
                        })
                    }),
                )
                .await?;
        let flagged = described.columns().iter().any(|c| {
            c.name().eq_ignore_ascii_case(column) && BINARY_FLAGGED.contains(&c.type_info().name())
        });
        if !flagged {
            return Ok(false);
        }
        let text = self.text_columns(inner, binds).await?;
        let binary = !text.iter().any(|t| t.eq_ignore_ascii_case(column));
        if binary
            && let Some(b64) = bookmark.as_str()
            && base64::Engine::decode(&base64::engine::general_purpose::STANDARD, b64).is_err()
        {
            // FROM_BASE64 of non-base64 text is NULL and `col >= NULL` matches
            // nothing: refuse instead of reading an empty result.
            return Err(FaucetError::Config(format!(
                "mysql: the incremental cursor column {column:?} is binary, so its bookmark / \
                 initial_value must be base64 text, and {b64:?} is not"
            )));
        }
        Ok(binary)
    }

    /// The value `column` is compared with: `start`, or for a FLOAT column
    /// and a non-integer bookmark its single-precision bound (#1114). Only
    /// that case describes `inner`; a describe that fails fails the read.
    async fn cursor_bound(
        &self,
        inner: &str,
        column: &str,
        start: &Value,
    ) -> Result<Value, FaucetError> {
        use sqlx::{Column as _, Executor as _};
        let Some(bound) = faucet_core::fidelity::f32_cursor_bound(start)? else {
            return Ok(start.clone());
        };
        let described = self
            .calls
            .call_once(
                "describe",
                self.timed(self.config.read_timeout_secs, async {
                    (&self.pool).describe(inner).await.map_err(|e| {
                        FaucetError::Source(format!(
                            "mysql: could not describe the incremental query to read the type of \
                         cursor column {column:?}: {e}"
                        ))
                    })
                }),
            )
            .await?;
        let mut matches = described
            .columns()
            .iter()
            .filter(|c| c.name().eq_ignore_ascii_case(column));
        let (Some(col), None) = (matches.next(), matches.next()) else {
            return Err(FaucetError::Config(format!(
                "mysql: incremental replication `column` {column:?} must name exactly one \
                 column of the query's output"
            )));
        };
        Ok(if crate::plan::is_single_float(col.type_info()) {
            faucet_core::fidelity::float64(bound)
        } else {
            start.clone()
        })
    }

    /// The final SQL and bind values for a fetch, and the cursor tracker of
    /// an incremental read.
    async fn plan_fetch(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<(String, Vec<Value>, Option<CursorTracker>), FaucetError> {
        Ok(match self.incremental_start()? {
            None => {
                let (query, binds) = resolve_query(&self.config, context);
                (self.shard_wrap(query), binds, None)
            }
            Some((column, start)) => {
                let (base, binds) = self
                    .incremental_base(context, &column, &start.value, true)
                    .await?;
                (
                    cursor_order(&base, &column),
                    binds,
                    Some(CursorTracker::new(column, start).with_accent_fold(accent_fold)),
                )
            }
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

    /// Apply the currently-set shard (if any) to a resolved query string.
    /// The binary-flagged result columns of `query` that are really text — a
    /// `_bin` collation makes MySQL flag a VARCHAR/TEXT column BINARY, and
    /// sqlx then hands its value over as bytes (#789 SQL-13). Found by
    /// describing the query and probing the flagged columns' character sets
    /// over zero rows; empty when the probe cannot run.
    pub(crate) async fn text_columns(
        &self,
        query: &str,
        bind_values: &[Value],
    ) -> Result<std::collections::HashSet<String>, FaucetError> {
        use sqlx::{Executor, TypeInfo};
        let described = self
            .calls
            .call_once(
                "describe",
                self.timed(self.config.read_timeout_secs, async {
                    (&self.pool)
                        .describe(query)
                        .await
                        .map_err(|e| FaucetError::Source(e.to_string()))
                }),
            )
            .await;
        let described = match described {
            Ok(d) => d,
            // A timeout or cancel must fail the read: swallowing it would render
            // binary-collation text as base64 for this run only.
            Err(e) if is_hard_failure(&e) => return Err(e),
            Err(_) => return Ok(Default::default()),
        };
        let flagged: Vec<String> = described
            .columns()
            .iter()
            .filter(|c| BINARY_FLAGGED.contains(&c.type_info().name()))
            .map(|c| c.name().to_string())
            .collect();
        if flagged.is_empty() {
            return Ok(Default::default());
        }
        let all: Vec<String> = described
            .columns()
            .iter()
            .map(|c| c.name().to_string())
            .collect();
        let Some(probe) = charset_probe_query(query, &all) else {
            return Ok(Default::default());
        };
        let probed = self
            .calls
            .call_once(
                "describe",
                self.timed(self.config.read_timeout_secs, async {
                    bind_params(sqlx::query(&probe), bind_values)
                        .fetch_one(&self.pool)
                        .await
                        .map_err(|e| FaucetError::Source(e.to_string()))
                }),
            )
            .await;
        let row = match probed {
            Ok(row) => row,
            // The probe itself fails for a BLOB column (`MAX(blob)` is not
            // allowed), so a failed probe cannot be a read error: those
            // columns stay base64. Say so, with the cast that avoids it (R366).
            Err(e) if is_hard_failure(&e) => return Err(e),
            Err(e) => {
                let fixes = flagged
                    .iter()
                    .map(|c| format!("CAST(`{c}` AS CHAR CHARACTER SET utf8mb4) AS `{c}`"))
                    .collect::<Vec<_>>()
                    .join(", ");
                tracing::warn!(
                    error = %e,
                    "mysql: could not read the character set of binary-flagged column(s) {flagged:?}; \
                     they are emitted as base64. For text, cast it: {fixes}"
                );
                return Ok(Default::default());
            }
        };
        Ok(all
            .iter()
            .enumerate()
            .filter(|(i, name)| {
                flagged.contains(name)
                    && row
                        .try_get::<Option<String>, _>(*i)
                        .ok()
                        .flatten()
                        .is_some_and(|cs| !cs.eq_ignore_ascii_case("binary"))
            })
            .map(|(_, name)| name.clone())
            .collect())
    }

    pub(crate) fn json_context(&self) -> JsonContext<'_> {
        JsonContext {
            mode: self.config.json_big_numbers,
            warned: &self.json_warned,
        }
    }

    fn shard_wrap_if(&self, query: String, sharded: bool) -> String {
        if sharded {
            self.shard_wrap(query)
        } else {
            query
        }
    }

    fn shard_wrap(&self, query: String) -> String {
        match &*self.applied_shard.lock().expect("shard mutex poisoned") {
            Some(bounds) => bounds.wrap(
                &faucet_core::util::sql_scan::terminate_for_subquery(
                    &query,
                    faucet_core::util::sql_scan::Lex::Mysql,
                ),
                quote_ident_mysql,
            ),
            None => query,
        }
    }
}

/// A JSON column read exactly: every number is checked on the column's
/// text, and one a JSON value cannot hold exactly is refused or kept as an
/// exact string per `json_big_numbers` (#789 SQL-49).
pub(crate) fn json_text_to_value(
    text: &str,
    column: &str,
    json: &JsonContext<'_>,
) -> Result<Value, FaucetError> {
    use faucet_core::json_numbers::JsonNumberError;
    match faucet_core::parse_json_exact(text, json.mode) {
        Ok((value, inexact)) => {
            if !inexact.is_empty()
                && json
                    .warned
                    .lock()
                    .expect("json warning mutex poisoned")
                    .insert(column.to_string())
            {
                tracing::warn!(
                    column,
                    "MySQL column holds JSON numbers a 64-bit float cannot represent \
                     exactly; emitting them as strings (json_big_numbers: string)"
                );
            }
            Ok(value)
        }
        Err(JsonNumberError::Inexact(found)) => Err(FaucetError::Source(format!(
            "MySQL column {column} holds a JSON number a 64-bit float cannot represent \
             exactly ({}); set `json_big_numbers: string` to emit such numbers as exact \
             strings, or cast the column in the query",
            found[0].preview()
        ))),
        Err(JsonNumberError::Invalid(e)) => Err(FaucetError::Source(format!(
            "MySQL column {column} holds invalid JSON: {e}"
        ))),
    }
}

/// How JSON columns are read: the `json_big_numbers` mode and the columns
/// already warned about.
pub(crate) struct JsonContext<'a> {
    pub(crate) mode: faucet_core::JsonBigNumbers,
    pub(crate) warned: &'a Mutex<std::collections::HashSet<String>>,
}

/// The text of a `JSON` cell (`None` for other types or NULL).
fn mysql_json_text(raw: sqlx::mysql::MySqlValueRef<'_>) -> Option<String> {
    use sqlx::{TypeInfo as _, ValueRef as _};
    if raw.is_null() || !raw.type_info().name().eq_ignore_ascii_case("JSON") {
        return None;
    }
    <String as sqlx::Decode<sqlx::MySql>>::decode(raw).ok()
}

/// Convert a MySQL row column value to a `serde_json::Value`.
///
/// Attempts common types in order of likelihood. Falls back to `Value::Null`
/// for unsupported or null columns.
pub(crate) fn mysql_value_to_json(
    row: &sqlx::mysql::MySqlRow,
    col_name: &str,
    text_columns: &std::collections::HashSet<String>,
    json: &JsonContext<'_>,
) -> Result<Value, FaucetError> {
    if let Ok(raw) = row.try_get_raw(col_name)
        && let Some(text) = mysql_json_text(raw)
    {
        return json_text_to_value(&text, col_name, json);
    }
    mysql_scalar_to_json(row, col_name, text_columns)
}

pub(crate) fn mysql_scalar_to_json(
    row: &sqlx::mysql::MySqlRow,
    col_name: &str,
    text_columns: &std::collections::HashSet<String>,
) -> Result<Value, FaucetError> {
    // sqlx reports a zero date as NULL; only an absent value is SQL NULL.
    if row
        .try_get_raw(col_name)
        .is_ok_and(|raw| sqlx::ValueRef::is_null(&raw))
    {
        return Ok(row
            .try_get_unchecked::<Vec<u8>, _>(col_name)
            .ok()
            .and_then(|bytes| mysql_invalid_date_text(&column_type(row, col_name), &bytes))
            .map_or(Value::Null, Value::String));
    }
    mysql_decoded(row, col_name, text_columns)
}

/// A non-NULL cell as JSON, or an error naming the column when no decoder
/// accepts it; `null` is only SQL NULL.
pub(crate) fn mysql_decoded(
    row: &sqlx::mysql::MySqlRow,
    col_name: &str,
    text_columns: &std::collections::HashSet<String>,
) -> Result<Value, FaucetError> {
    let value = mysql_scalar(row, col_name, text_columns);
    if let Some(v) = value {
        return Ok(v);
    }
    let ty = column_type(row, col_name);
    if let Ok(bytes) = row.try_get_unchecked::<Vec<u8>, _>(col_name)
        && let Some(text) = mysql_invalid_date_text(&ty, &bytes)
    {
        return Ok(Value::String(text));
    }
    Err(FaucetError::Source(format!(
        "MySQL column {col_name} has type {ty} which the source cannot decode; convert it in \
         the query (e.g. ST_AsText({col_name}) or CAST({col_name} AS CHAR))"
    )))
}

fn column_type(row: &sqlx::mysql::MySqlRow, col_name: &str) -> String {
    row.try_column(col_name)
        .map(|c| sqlx::TypeInfo::name(c.type_info()).to_string())
        .unwrap_or_default()
}

/// MySQL's own text for a `DATE` / `DATETIME` / `TIMESTAMP` value chrono
/// cannot hold (a zero or invalid date), spelled as `mysql-cdc` spells it:
/// `YYYY-MM-DD`, or `YYYY-MM-DD HH:MM:SS[.fff|.ffffff]`. `bytes` is the raw
/// cell: the binary protocol's fields behind a length byte (0, 4, 7 or 11),
/// or the text protocol's text, whose first byte is a digit. `None` for any
/// other type or shape.
fn mysql_invalid_date_text(ty: &str, bytes: &[u8]) -> Option<String> {
    let binary = *bytes.first()? <= 11;
    let date_only = ty.eq_ignore_ascii_case("DATE");
    if !date_only && !ty.eq_ignore_ascii_case("DATETIME") && !ty.eq_ignore_ascii_case("TIMESTAMP") {
        return None;
    }
    if !binary {
        return std::str::from_utf8(bytes).ok().map(str::to_string);
    }
    let (&len, rest) = bytes.split_first()?;
    let field = |i: usize| rest.get(i).copied().unwrap_or(0);
    let (year, month, day) = if len >= 4 {
        (u16::from_le_bytes([field(0), field(1)]), field(2), field(3))
    } else {
        (0, 0, 0)
    };
    if date_only {
        return Some(format!("{year:04}-{month:02}-{day:02}"));
    }
    let (h, m, sec) = if len >= 7 {
        (field(4), field(5), field(6))
    } else {
        (0, 0, 0)
    };
    let micros = if len >= 11 {
        u32::from_le_bytes([field(7), field(8), field(9), field(10)])
    } else {
        0
    };
    let fraction = match micros {
        0 => String::new(),
        us if us.is_multiple_of(1000) => format!(".{:03}", us / 1000),
        us => format!(".{us:06}"),
    };
    Some(format!(
        "{year:04}-{month:02}-{day:02} {h:02}:{m:02}:{sec:02}{fraction}"
    ))
}

/// The decoders in order; `None` when none accepts the cell.
fn mysql_scalar(
    row: &sqlx::mysql::MySqlRow,
    col_name: &str,
    text_columns: &std::collections::HashSet<String>,
) -> Option<Value> {
    // Try common scalar types
    if let Ok(v) = row.try_get::<String, _>(col_name) {
        return Some(Value::String(v));
    }
    if let Ok(v) = row.try_get::<i64, _>(col_name) {
        return Some(Value::Number(v.into()));
    }
    if let Ok(v) = row.try_get::<i32, _>(col_name) {
        return Some(Value::Number(v.into()));
    }
    if let Ok(v) = row.try_get::<i16, _>(col_name) {
        return Some(Value::Number(v.into()));
    }
    // UNSIGNED integer columns (#264). sqlx-mysql treats UNSIGNED as a
    // distinct type from the signed decoders above, so without these arms
    // UNSIGNED columns fall through to the `bool` probe (TINYINT UNSIGNED ->
    // bool) or to the `Null` fall-through (larger UNSIGNED -> null), silently
    // corrupting every unsigned column including UNSIGNED primary keys.
    //
    // These are placed *after* the signed probes so a signed column always
    // matches a signed arm first, and *before* `bool`/`f64`/`f32` so a
    // `TINYINT UNSIGNED` decodes as a number rather than a bool (MySQL's
    // boolean is `TINYINT(1)`). `u64` fits `serde_json::Number` exactly, so
    // BIGINT UNSIGNED values above `i64::MAX` round-trip losslessly.
    if let Ok(v) = row.try_get::<u64, _>(col_name) {
        return Some(Value::Number(v.into()));
    }
    if let Ok(v) = row.try_get::<u32, _>(col_name) {
        return Some(Value::Number(v.into()));
    }
    if let Ok(v) = row.try_get::<u16, _>(col_name) {
        return Some(Value::Number(v.into()));
    }
    if let Ok(v) = row.try_get::<u8, _>(col_name) {
        return Some(Value::Number(v.into()));
    }
    // A FLOAT through `f32` (sqlx's `f64` also accepts FLOAT, widening it);
    // only a FLOAT — sqlx's `f32` also accepts DOUBLE, narrowing `1e300`
    // to infinity (#885).
    let is_float = row
        .try_column(col_name)
        .is_ok_and(|c| sqlx::TypeInfo::name(c.type_info()).eq_ignore_ascii_case("FLOAT"));
    if is_float && let Ok(v) = row.try_get::<f32, _>(col_name) {
        return Some(faucet_core::fidelity::float32(v));
    }
    if let Ok(v) = row.try_get::<f64, _>(col_name) {
        return Some(faucet_core::fidelity::float64(v));
    }
    if let Ok(v) = row.try_get::<bool, _>(col_name) {
        return Some(Value::Bool(v));
    }

    // Richer types that would otherwise silently decode to Null (#78/#43).
    if let Ok(v) =
        row.try_get::<sqlx::types::chrono::DateTime<sqlx::types::chrono::Utc>, _>(col_name)
    {
        return Some(Value::String(v.to_rfc3339()));
    }
    if let Ok(v) = row.try_get::<sqlx::types::chrono::NaiveDateTime, _>(col_name) {
        return Some(Value::String(v.to_string()));
    }
    if let Ok(v) = row.try_get::<sqlx::types::chrono::NaiveDate, _>(col_name) {
        return Some(Value::String(v.to_string()));
    }
    // TIME is a duration (-838:59:59 … 838:59:59), not a time of day.
    if let Ok(v) = row.try_get::<sqlx::mysql::types::MySqlTime, _>(col_name) {
        return Some(Value::String(time_text(&v)));
    }
    // DECIMAL → string, preserving exact precision, never in exponent form.
    if let Ok(v) = row.try_get::<sqlx::types::BigDecimal, _>(col_name) {
        return Some(Value::String(v.to_plain_string()));
    }
    // BLOB / BINARY → base64; a text column with a binary collation arrives
    // as bytes too, but is text (#789 SQL-13).
    if let Ok(v) = row.try_get::<Vec<u8>, _>(col_name) {
        return Some(bytes_to_json(v, text_columns.contains(col_name)));
    }

    None
}

/// A `TIME` as `[-]HH:MM:SS[.fff|.ffffff]`, keeping its sign and hours of 24
/// and more.
pub(crate) fn time_text(t: &sqlx::mysql::types::MySqlTime) -> String {
    // `MySqlTime::is_negative` is inverted in sqlx 0.8; ask the sign itself.
    let sign = if t.sign().is_negative() { "-" } else { "" };
    let mut out = format!(
        "{sign}{:02}:{:02}:{:02}",
        t.hours(),
        t.minutes(),
        t.seconds()
    );
    match t.microseconds() {
        0 => {}
        us if us.is_multiple_of(1000) => out.push_str(&format!(".{:03}", us / 1000)),
        us => out.push_str(&format!(".{us:06}")),
    }
    out
}

/// A byte-valued cell: text (when the column is text with a binary collation
/// and the bytes are UTF-8) or base64 (#789 SQL-13).
pub(crate) fn bytes_to_json(bytes: Vec<u8>, is_text: bool) -> Value {
    use base64::Engine as _;
    let bytes = if is_text {
        match String::from_utf8(bytes) {
            Ok(s) => return Value::String(s),
            Err(e) => e.into_bytes(),
        }
    } else {
        bytes
    };
    Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
}

/// A describe failure that must fail the read (the server did not answer in time,
/// or the run was cancelled), as opposed to "this statement cannot be described".
fn is_hard_failure(e: &FaucetError) -> bool {
    matches!(
        e,
        FaucetError::Timeout { .. } | FaucetError::Cancelled { .. }
    )
}

impl MysqlSource {
    fn read_pages<'a>(
        &'a self,
        context: &'a std::collections::HashMap<String, Value>,
        scalar_batches: bool,
    ) -> faucet_core::forward::__forward::Pages<'a, ReadPage> {
        let batch_size = self.config.batch_size;

        Box::pin(async_stream::try_stream! {
            let (query_str, bind_values, mut tracker) = self.plan_fetch(context).await?;
            let text_columns = self.text_columns(&query_str, &bind_values).await?;
            let query = bind_params(sqlx::query(&query_str), &bind_values);

            let calls = self.calls.get();
            calls.record("query");
            let steps = calls.clone().with_roundtrip_metering(false);
            let mut rows = query.fetch(&self.pool);
            let chunk = if batch_size == 0 { usize::MAX } else { batch_size };
            let initial_capacity = if batch_size == 0 { 1024 } else { batch_size };
            let mut buffer: Vec<Value> = Vec::with_capacity(initial_capacity);
            let mut total = 0usize;
            let mut checked = false;
            let json = self.json_context();
            let mut plan = None;
            #[cfg(feature = "arrow")]
            let mut scalar: Option<(faucet_core::columnar::scalar::ScalarPager, crate::plan::DecodePlan)> = None;
            #[cfg(feature = "arrow")]
            let mut fed_rows = 0usize;
            #[cfg(feature = "arrow")]
            let mut decide_format = scalar_batches && tracker.is_none();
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
                if !checked {
                    check_unique_columns(&row)?;
                    checked = true;
                }
                #[cfg(feature = "arrow")]
                {
                    if decide_format {
                        decide_format = false;
                        let candidate = crate::plan::DecodePlan::for_row(&row, &text_columns);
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
                        let shape_changed = self.shape_change_after_rows.is_some_and(|n| fed_rows >= n);
                        fed_rows += 1;
                        if pager.is_scalar() && (shape_changed || !scalar_plan.matches(&row)) {
                            // The statement's columns changed under the plan:
                            // read the rest as rows, as the row path re-plans.
                            let demotion = pager.demote_at_row_boundary(
                                faucet_core::columnar::scalar::Reason::Backend,
                            )?;
                            note_demotion(&calls, demotion);
                        }
                        let page = if pager.is_scalar() {
                            let demotion = crate::columnar::feed_row(
                                pager, scalar_plan, &row, &text_columns, &json,
                            )?;
                            note_demotion(&calls, demotion);
                            pager.end_row()?
                        } else {
                            let record = decode_row(&mut plan, &row, &text_columns, &json)?;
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
                let record = decode_row(&mut plan, &row, &text_columns, &json)?;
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
                    "MySQL incremental read: rows without a cursor value were emitted \
                     without moving the bookmark"
                );
            }

            tracing::info!(
                rows = total,
                batch_size,
                query = %self.config.query,
                "MySQL source stream complete",
            );
        })
    }

    /// Bound a metadata or planning round trip (describe, charset probe,
    /// catalog, shard bounds, digest) by `secs` seconds (`0` = no limit): the
    /// row-read timeout never covered them, so a server that stopped answering
    /// hung the run before its first row (R154).
    async fn timed<T>(
        &self,
        secs: u64,
        fut: impl std::future::Future<Output = Result<T, FaucetError>>,
    ) -> Result<T, FaucetError> {
        if secs == 0 {
            return fut.await;
        }
        tokio::time::timeout(std::time::Duration::from_secs(secs), fut)
            .await
            .unwrap_or_else(|_| {
                Err(FaucetError::Timeout {
                    operation: "mysql metadata query (read_timeout_secs / metadata_timeout_secs)"
                        .into(),
                    after: std::time::Duration::from_secs(secs),
                })
            })
    }
}

/// Await a server read, failing it after `secs` seconds (`0` = no limit), so a
/// peer that vanished without closing the connection cannot hang the run.
async fn bounded_read<T>(
    secs: u64,
    fut: impl std::future::Future<Output = Result<T, sqlx::Error>>,
) -> Result<T, FaucetError> {
    let result = if secs == 0 {
        fut.await
    } else {
        match tokio::time::timeout(std::time::Duration::from_secs(secs), fut).await {
            Ok(result) => result,
            Err(_) => {
                return Err(FaucetError::Source(format!(
                    "MySQL read timed out after {secs}s waiting for the server (read_timeout_secs)"
                )));
            }
        }
    };
    result.map_err(|e| FaucetError::Source(format!("MySQL query failed: {e}")))
}

/// Build the effective SQL query and ordered context-bind values for a given
/// parent context. Returns the literal query when there is no context.
fn resolve_query(
    config: &MysqlSourceConfig,
    context: &std::collections::HashMap<String, Value>,
) -> (String, Vec<Value>) {
    if context.is_empty() {
        (config.query.clone(), Vec::new())
    } else {
        faucet_core::util::substitute_context_bind_params(&config.query, context, 1, |_| {
            "?".to_string()
        })
    }
}

/// Context key the bookmark binds through, so its `?` markers order with the
/// context's.
const BOOKMARK_KEY: &str = "__faucet_bookmark";

/// `query` with its context and `@bookmark` tokens bound as `?` markers, and
/// the bind values in marker order.
fn bind_bookmark(
    query: &str,
    context: &std::collections::HashMap<String, Value>,
    start: &Value,
    binary: bool,
) -> (String, Vec<Value>) {
    let mut context = context.clone();
    context.insert(BOOKMARK_KEY.into(), start.clone());
    let marker = format!("{{{BOOKMARK_KEY}}}");
    let with = if binary {
        format!("FROM_BASE64({marker})")
    } else {
        marker
    };
    let query = replace_bookmark_token(query, &with);
    faucet_core::util::substitute_context_bind_params(&query, &context, 1, |_| "?".to_string())
}

/// `query` with every `@bookmark` token replaced by `with` — only where the
/// token is code: not part of a longer identifier (`@bookmark_2`) and not inside
/// a string, quoted identifier or comment (consistent with validation).
fn replace_bookmark_token(query: &str, with: &str) -> String {
    faucet_core::util::sql_scan::replace_code_token(
        query,
        BOOKMARK_TOKEN,
        faucet_core::util::sql_scan::Lex::Mysql,
        |_| with.to_string(),
    )
    .0
}

/// `q` ready to sit before the `)` of a derived table: a trailing `;` or
/// `-- comment` is dropped, and the closing parenthesis starts a new line.
fn subquery_inner(q: &str) -> String {
    faucet_core::util::sql_scan::terminate_for_subquery(q, faucet_core::util::sql_scan::Lex::Mysql)
}

/// `inner` filtered to `column >= ?`.
fn cursor_filter(inner: &str, column: &str, binary: bool) -> String {
    let inner = subquery_inner(inner);
    let bound = if binary { "FROM_BASE64(?)" } else { "?" };
    format!(
        "SELECT * FROM ({inner}) AS q WHERE q.{c} >= {bound}",
        c = quote_ident_mysql(column)
    )
}

fn cursor_order(query: &str, column: &str) -> String {
    format!("{query} ORDER BY q.{}", quote_ident_mysql(column))
}

/// The derived state key: `mysql:<host>:<fingerprint of URL and query>`.
fn default_state_key(config: &MysqlSourceConfig) -> String {
    let redacted = faucet_core::redact_uri_credentials(&config.connection_url);
    let host: String = url_host(&config.connection_url)
        .unwrap_or("mysql")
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
    format!("mysql:{host}:{fingerprint:016x}")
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
/// 64-bit id threaded into `WHERE id = ?` would compare against the *wrong*
/// value and return wrong rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NumberBind {
    /// Exact `i64` — covers every integer in `[i64::MIN, i64::MAX]`.
    I64,
    /// Value above `i64::MAX`; bind as `u64` (MySQL has native UNSIGNED).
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

/// Apply context-derived bind values onto a sqlx query.
fn bind_params<'q>(
    mut query: sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments>,
    bind_values: &'q [Value],
) -> sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments> {
    for value in bind_values {
        query = match value {
            Value::String(s) => query.bind(s.clone()),
            Value::Number(n) => match classify_number(n) {
                // `unwrap()` is sound: the classifier proves the predicate.
                NumberBind::I64 => query.bind(n.as_i64().unwrap()),
                // MySQL has a native UNSIGNED BIGINT type, so bind the `u64`
                // directly — values above `i64::MAX` round-trip losslessly.
                NumberBind::U64 => query.bind(n.as_u64().unwrap()),
                NumberBind::F64 => query.bind(n.as_f64().unwrap_or(0.0)),
            },
            Value::Bool(b) => query.bind(*b),
            Value::Null => query.bind(None::<String>),
            _ => query.bind(value.to_string()),
        };
    }
    query
}

/// One flattened `information_schema.columns` row used by [`discover`].
///
/// (table, column, data_type, is_nullable, estimated_rows)
type CatalogRow = (String, String, String, bool, Option<u64>);

/// In-progress per-table accumulator while grouping catalog rows:
/// `(table, estimated_rows, columns)`.
type PendingTable = Option<(String, Option<u64>, Vec<(String, Value)>)>;

/// Group flattened catalog rows (ordered by table name, ordinal position)
/// into one [`DatasetDescriptor`] per table. Pure — unit-testable without a
/// live server.
///
/// The dataset name is the bare table name: a MySQL connection is scoped to a
/// single database (named in the connection URL), so the generated `SELECT`
/// needs no database qualifier.
fn descriptors_from_catalog(rows: Vec<CatalogRow>) -> Vec<faucet_core::DatasetDescriptor> {
    let mut out: Vec<faucet_core::DatasetDescriptor> = Vec::new();
    let mut current: PendingTable = None;

    let flush = |cur: PendingTable, out: &mut Vec<faucet_core::DatasetDescriptor>| {
        if let Some((table, est, cols)) = cur {
            let query = format!("SELECT * FROM {}", quote_ident_mysql(&table));
            let mut d = faucet_core::DatasetDescriptor::new(
                table,
                "table",
                serde_json::json!({ "query": query }),
            )
            .with_schema(faucet_core::columns_to_schema(cols));
            // NULL table_rows (e.g. a view snuck through, or stats missing)
            // means no estimate.
            if let Some(n) = est {
                d = d.with_estimated_rows(n);
            }
            out.push(d);
        }
    };

    for (table, column, data_type, is_nullable, est) in rows {
        let same = current.as_ref().is_some_and(|(t, _, _)| *t == table);
        if !same {
            flush(current.take(), &mut out);
            current = Some((table, est, Vec::new()));
        }
        let mut fragment = faucet_core::sql_type_to_json_schema(&data_type);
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

/// Convert a single `MySqlRow` into a JSON object whose keys are the row's
/// column names.
/// A result whose columns repeat a name is refused: `row_to_json` reads each
/// column by name, so the later one would silently repeat the earlier value.
fn check_unique_columns(row: &sqlx::mysql::MySqlRow) -> Result<(), FaucetError> {
    faucet_core::util::check_unique_columns("MySQL", row.columns().iter().map(|c| c.name()))
}

#[cfg(test)]
pub(crate) fn row_to_json(
    row: &sqlx::mysql::MySqlRow,
    text_columns: &std::collections::HashSet<String>,
    json: &JsonContext<'_>,
) -> Result<Value, FaucetError> {
    let mut map = serde_json::Map::new();
    for col in row.columns() {
        let name = col.name().to_string();
        let value = mysql_value_to_json(row, &name, text_columns, json)?;
        map.insert(name, value);
    }
    Ok(Value::Object(map))
}

/// The logical type of a column of sqlx type `name`, as this source renders
/// it (#955): `BOOLEAN` (`TINYINT(1)`) reads as a number, `TIME` is a
/// duration (text), `DATETIME` decodes as a UTC instant like `TIMESTAMP`, and
/// an unknown type is text.
fn declared_type(name: &str) -> faucet_core::LogicalType {
    use faucet_core::LogicalType as L;
    match name.to_ascii_uppercase().as_str() {
        "BOOLEAN" | "YEAR" => L::Int64,
        "TIME" | "BIT" => L::String,
        "TIMESTAMP" | "DATETIME" => L::Timestamp { tz: true },
        _ => L::from_sql_type(name, None, None).unwrap_or(L::String),
    }
}

/// sqlx type names of columns MySQL flags BINARY: real binary types, but also
/// text with a `_bin` collation.
const BINARY_FLAGGED: &[&str] = &[
    "BINARY",
    "VARBINARY",
    "TINYBLOB",
    "BLOB",
    "MEDIUMBLOB",
    "LONGBLOB",
];

/// A query reporting each named column's character set over zero rows of
/// `query`: `CHARSET(MAX(col))` is `binary` only for a real binary column.
/// `None` when the names are not unique (the derived table could not address
/// them).
fn charset_probe_query(query: &str, columns: &[String]) -> Option<String> {
    let mut seen = std::collections::HashSet::new();
    if columns.is_empty() || !columns.iter().all(|c| seen.insert(c.as_str())) {
        return None;
    }
    let probes: Vec<String> = columns
        .iter()
        .map(|c| format!("CAST(CHARSET(MAX(q.{0})) AS CHAR)", quote_ident_mysql(c)))
        .collect();
    // A trailing `-- comment` or `;` would swallow the closing parentheses
    // (R366).
    let query = faucet_core::util::sql_scan::terminate_for_subquery(
        query,
        faucet_core::util::sql_scan::Lex::Mysql,
    );
    Some(format!(
        "SELECT {} FROM (SELECT * FROM ({query}) AS q0 LIMIT 0) AS q",
        probes.join(", ")
    ))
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

#[async_trait]
impl faucet_core::Source for MysqlSource {
    async fn fetch_with_context(
        &self,
        context: &std::collections::HashMap<String, serde_json::Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        if !matches!(self.config.replication, MysqlReplication::Full) {
            return Ok(self.collect_incremental(context).await?.0);
        }
        let (query_str, bind_values) = resolve_query(&self.config, context);
        let query_str = self.shard_wrap(query_str);
        let text_columns = self.text_columns(&query_str, &bind_values).await?;
        let query = bind_params(sqlx::query(&query_str), &bind_values);

        let rows = self
            .calls
            .call_once(
                "query",
                bounded_read(self.config.read_timeout_secs, query.fetch_all(&self.pool)),
            )
            .await?;

        if let Some(first) = rows.first() {
            check_unique_columns(first)?;
        }
        let json = self.json_context();
        let mut plan = None;
        let mut records = Vec::with_capacity(rows.len());
        for row in &rows {
            records.push(decode_row(&mut plan, row, &text_columns, &json)?);
        }
        tracing::info!(rows = records.len(), query = %self.config.query, "MySQL source fetch complete");
        Ok(records)
    }

    /// Stream rows from the underlying sqlx cursor without buffering the full
    /// result set. Each emitted [`StreamPage`] holds up to
    /// [`MysqlSourceConfig::batch_size`] rows.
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
            !matches!(self.config.replication, MysqlReplication::Full),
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
        if matches!(self.config.replication, MysqlReplication::Full) {
            return Ok((self.fetch_with_context(context).await?, None));
        }
        self.collect_incremental(context).await
    }

    fn state_key(&self) -> Option<String> {
        match &self.config.replication {
            MysqlReplication::Full => None,
            MysqlReplication::Incremental { .. } => Some(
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
        "mysql"
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::to_value(faucet_core::schema_for!(MysqlSourceConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        format!(
            "{}?query={}",
            faucet_core::redact_uri_credentials(&self.config.connection_url),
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
                    && matches!(self.config.replication, MysqlReplication::Full),
            )
            .build()
    }

    /// The query's columns from a describe of the statement the read runs
    /// (#955). MySQL reports no decimal precision, so a `DECIMAL` is declared
    /// unbounded.
    async fn declared_columns(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<Option<faucet_core::DeclaredColumns>, FaucetError> {
        use sqlx::{Executor, TypeInfo};
        let (query, binds, _) = self.plan_fetch(context).await?;
        let described = self
            .calls
            .call_once(
                "describe",
                self.timed(self.config.read_timeout_secs, async {
                    (&self.pool)
                        .describe(query.as_str())
                        .await
                        .map_err(|e| FaucetError::Source(e.to_string()))
                }),
            )
            .await;
        let described = match described {
            Ok(d) => d,
            Err(e) if is_hard_failure(&e) => return Err(e),
            Err(_) => return Ok(None),
        };
        let flagged = described
            .columns()
            .iter()
            .any(|c| BINARY_FLAGGED.contains(&c.type_info().name()));
        let text = if flagged {
            self.text_columns(&query, &binds).await?
        } else {
            Default::default()
        };
        Ok(Some(faucet_core::DeclaredColumns::new(
            described.columns().iter().enumerate().map(|(i, c)| {
                let name = c.name();
                let t = if text.contains(name) {
                    faucet_core::LogicalType::String
                } else {
                    declared_type(c.type_info().name())
                };
                faucet_core::DeclaredColumn::new(name, t, described.nullable(i) != Some(false))
            }),
        )))
    }

    fn supports_discover(&self) -> bool {
        true
    }

    /// Enumerate every base table in the connection's current database, with
    /// column types from `information_schema.columns` and a row estimate from
    /// `information_schema.tables.table_rows` (catalog metadata only — no
    /// data scan).
    async fn discover(&self) -> Result<Vec<faucet_core::DatasetDescriptor>, FaucetError> {
        // The lowercase aliases matter: MySQL 8 returns information_schema
        // result columns as UPPERCASE (`TABLE_NAME`, …) without them. The
        // CAST(… AS CHAR) wrappers matter too: MySQL 8 reports several
        // information_schema string columns with a binary collation, which
        // sqlx surfaces as VARBINARY and refuses to decode as String.
        let sql = "\
            SELECT CAST(c.table_name AS CHAR) AS table_name, \
                   CAST(c.column_name AS CHAR) AS column_name, \
                   CAST(c.data_type AS CHAR) AS data_type, \
                   CAST(c.is_nullable AS CHAR) AS is_nullable, \
                   t.table_rows AS estimated_rows \
              FROM information_schema.columns c \
              JOIN information_schema.tables t \
                ON t.table_schema = c.table_schema AND t.table_name = c.table_name \
             WHERE t.table_type = 'BASE TABLE' \
               AND c.table_schema = DATABASE() \
             ORDER BY c.table_name, c.ordinal_position";
        let rows = self
            .calls
            .call_once(
                "discover",
                self.timed(self.config.metadata_timeout_secs, async {
                    sqlx::query(sql).fetch_all(&self.pool).await.map_err(|e| {
                        FaucetError::Source(format!("mysql: catalog discovery failed: {e}"))
                    })
                }),
            )
            .await?;

        let catalog: Vec<CatalogRow> = rows
            .iter()
            .map(|row| -> Result<CatalogRow, FaucetError> {
                let decode = |col: &str| -> Result<String, FaucetError> {
                    row.try_get::<String, _>(col).map_err(|e| {
                        FaucetError::Source(format!("mysql: catalog decode failed ({col}): {e}"))
                    })
                };
                Ok((
                    decode("table_name")?,
                    decode("column_name")?,
                    decode("data_type")?,
                    decode("is_nullable")?.eq_ignore_ascii_case("yes"),
                    // NULL (or an unexpected type) → no estimate.
                    row.try_get::<u64, _>("estimated_rows").ok(),
                ))
            })
            .collect::<Result<_, _>>()?;

        let keys = self
            .calls
            .call_once(
                "discover",
                self.timed(self.config.metadata_timeout_secs, primary_keys(&self.pool)),
            )
            .await?;
        Ok(faucet_core::attach_primary_keys(
            descriptors_from_catalog(catalog),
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
        let bounds_sql = pk_bounds_query(
            &subquery_inner(&base),
            &quote_ident_mysql(&shard_cfg.key),
            "SIGNED",
        );
        let row = self
            .calls
            .call_once(
                "query",
                self.timed(self.config.metadata_timeout_secs, async {
                    bind_params(sqlx::query(&bounds_sql), &binds)
                        .fetch_one(&self.pool)
                        .await
                        .map_err(|e| {
                            FaucetError::Source(format!(
                                "mysql: failed to compute shard bounds for key {:?} \
                     (it must be an integer-typed column): {e}",
                                shard_cfg.key
                            ))
                        })
                }),
            )
            .await?;

        let lo: Option<i64> = row
            .try_get("lo")
            .map_err(|e| FaucetError::Source(format!("mysql: shard bounds decode failed: {e}")))?;
        let hi: Option<i64> = row
            .try_get("hi")
            .map_err(|e| FaucetError::Source(format!("mysql: shard bounds decode failed: {e}")))?;
        Ok(pk_shards_from_bounds(&shard_cfg.key, lo, hi, target))
    }

    /// Narrow this source to a single PK-range shard. The whole-dataset shard
    /// clears any applied range (streams the full query).
    async fn apply_shard(&self, shard: &ShardSpec) -> Result<(), FaucetError> {
        *self.applied_shard.lock().expect("shard mutex poisoned") = parse_pk_shard(shard, "mysql")?;
        Ok(())
    }

    /// Server-side content digest of one key range (#701): `count(*)`, the
    /// exact sum of a 60-bit prefix of each row's `MD5` over its compared
    /// columns, and the key bounds — inside MySQL, so a matching range ships
    /// nothing. Algorithm [`DIGEST_ALGORITHM`].
    async fn range_digest(
        &self,
        range: &faucet_core::diff::KeyRange,
        key: &str,
        columns: &[String],
    ) -> Result<Option<faucet_core::diff::ServerDigest>, FaucetError> {
        let bounds = PkShardBounds::from_spec(&range.to_shard(key))
            .ok_or_else(|| FaucetError::Source("mysql: invalid digest range".into()))?;
        let (base, binds) = match &self.config.replication {
            MysqlReplication::Full => (self.config.query.clone(), Vec::new()),
            MysqlReplication::Incremental {
                column,
                initial_value,
            } => {
                self.incremental_base(&Default::default(), column, initial_value, false)
                    .await?
            }
        };
        let inner = bounds.wrap(&subquery_inner(&base), quote_ident_mysql);
        let sql = digest_query(&inner, key, columns);
        let row = self
            .calls
            .call_once(
                "query",
                self.timed(self.config.metadata_timeout_secs, async {
                    bind_params(sqlx::query(&sql), &binds)
                        .fetch_one(&self.pool)
                        .await
                        .map_err(|e| {
                            FaucetError::Source(format!("mysql: range digest failed: {e}"))
                        })
                }),
            )
            .await?;
        let rows: i64 = row
            .try_get("rows")
            .map_err(|e| FaucetError::Source(format!("mysql: digest decode: {e}")))?;
        let digest: String = row
            .try_get("digest")
            .map_err(|e| FaucetError::Source(format!("mysql: digest decode: {e}")))?;
        let key_min: Option<i64> = row
            .try_get("key_min")
            .map_err(|e| FaucetError::Source(format!("mysql: digest decode: {e}")))?;
        let key_max: Option<i64> = row
            .try_get("key_max")
            .map_err(|e| FaucetError::Source(format!("mysql: digest decode: {e}")))?;
        Ok(Some(faucet_core::diff::ServerDigest {
            algorithm: DIGEST_ALGORITHM.to_string(),
            rows: rows.max(0) as u64,
            digest,
            key_min,
            key_max,
        }))
    }
}

/// The server-side digest algorithm id (see the postgres source for the
/// comparability rule).
pub const DIGEST_ALGORITHM: &str = "mysql:md5-60-sum:v1";

/// The digest statement over an already range-wrapped `inner` query. `CONV`
/// turns the 15-hex-char prefix into a decimal string; `CAST … AS UNSIGNED`
/// makes `SUM` exact (DECIMAL) rather than a lossy double; the result is
/// cast to CHAR so it decodes as text whatever its magnitude.
pub fn digest_query(inner: &str, key: &str, columns: &[String]) -> String {
    let mut cols: Vec<&str> = vec![key];
    cols.extend(columns.iter().map(String::as_str).filter(|c| *c != key));
    let rendered: Vec<String> = cols
        .iter()
        .map(|c| {
            format!(
                "COALESCE(CAST({} AS CHAR), CONCAT(CHAR(1), 'null'))",
                quote_ident_mysql(c)
            )
        })
        .collect();
    format!(
        "SELECT CAST(COUNT(*) AS SIGNED) AS `rows`,          CAST(COALESCE(SUM(CAST(CONV(LEFT(MD5(CONCAT_WS(CHAR(31), {cols})), 15), 16, 10) AS UNSIGNED)), 0) AS CHAR) AS digest,          CAST(MIN({k}) AS SIGNED) AS key_min, CAST(MAX({k}) AS SIGNED) AS key_max          FROM ({inner}) AS _faucet_digest",
        cols = rendered.join(", "),
        k = quote_ident_mysql(key),
    )
}

/// Every primary-key column in the database, `(table, column)` in key order.
async fn primary_keys(
    pool: &sqlx::Pool<sqlx::MySql>,
) -> Result<Vec<(String, String)>, FaucetError> {
    let key_sql = "\
            SELECT CAST(table_name AS CHAR) AS table_name, \
                   CAST(column_name AS CHAR) AS column_name \
              FROM information_schema.key_column_usage \
             WHERE table_schema = DATABASE() AND constraint_name = 'PRIMARY' \
             ORDER BY table_name, ordinal_position";
    sqlx::query_as(key_sql)
        .fetch_all(pool)
        .await
        .map_err(key_discovery_error)
}

fn key_discovery_error(e: sqlx::Error) -> FaucetError {
    FaucetError::Source(format!("mysql: primary-key discovery failed: {e}"))
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    #[cfg(not(feature = "arrow"))]
    #[test]
    fn columnar_without_the_arrow_feature_is_reported_as_ignored() {
        let mut config = super::MysqlSourceConfig::new("mysql://root@127.0.0.1:1/db", "SELECT 1");
        assert!(!super::columnar_ignored(&config));
        config.columnar = true;
        assert!(super::columnar_ignored(&config));
    }

    use super::*;

    #[test]
    fn invalid_dates_render_as_mysql_text_in_both_protocols() {
        let t = |ty, _binary: bool, bytes: &[u8]| mysql_invalid_date_text(ty, bytes);
        assert_eq!(t("DATE", true, &[0]).as_deref(), Some("0000-00-00"));
        assert_eq!(
            t("DATETIME", true, &[0]).as_deref(),
            Some("0000-00-00 00:00:00")
        );
        assert_eq!(
            t("TIMESTAMP", true, &[4, 0xe8, 0x07, 2, 30]).as_deref(),
            Some("2024-02-30 00:00:00")
        );
        assert_eq!(
            t("DATETIME", true, &[7, 0xe8, 0x07, 0, 0, 10, 20, 30]).as_deref(),
            Some("2024-00-00 10:20:30")
        );
        let us = 500_000u32.to_le_bytes();
        let mut b = vec![11, 0, 0, 0, 0, 1, 2, 3];
        b.extend_from_slice(&us);
        assert_eq!(
            t("DATETIME", true, &b).as_deref(),
            Some("0000-00-00 01:02:03.500")
        );
        let us = 123_456u32.to_le_bytes();
        let mut b = vec![11, 0, 0, 0, 0, 1, 2, 3];
        b.extend_from_slice(&us);
        assert_eq!(
            t("DATETIME", true, &b).as_deref(),
            Some("0000-00-00 01:02:03.123456")
        );
        assert_eq!(
            t("DATETIME", false, b"0000-00-00 00:00:00").as_deref(),
            Some("0000-00-00 00:00:00")
        );
        assert_eq!(t("GEOMETRY", true, &[0]), None);
        assert_eq!(t("DATE", true, &[]), None);
    }

    #[test]
    fn the_bookmark_token_is_replaced_only_as_a_whole_unquoted_word() {
        assert_eq!(
            replace_bookmark_token(
                "SELECT * FROM t WHERE a >= @bookmark AND b = @bookmark_2 AND c = '@bookmark' \
                 AND `@bookmark` = 1 AND d = 'it\\'s @bookmark' AND e <= @bookmark",
                "{B}"
            ),
            "SELECT * FROM t WHERE a >= {B} AND b = @bookmark_2 AND c = '@bookmark' \
             AND `@bookmark` = 1 AND d = 'it\\'s @bookmark' AND e <= {B}"
        );
        assert_eq!(replace_bookmark_token("x=@bookmark", "?"), "x=?");
        assert_eq!(
            replace_bookmark_token("é @bookmark$x", "?"),
            "é @bookmark$x"
        );
    }

    #[test]
    fn time_keeps_sign_and_long_hours() {
        use sqlx::mysql::types::{MySqlTime, MySqlTimeSign};
        let t = MySqlTime::new(MySqlTimeSign::Negative, 1, 30, 0, 0).unwrap();
        assert_eq!(time_text(&t), "-01:30:00");
        let t = MySqlTime::new(MySqlTimeSign::Positive, 837, 59, 59, 500_000).unwrap();
        assert_eq!(time_text(&t), "837:59:59.500");
        let t = MySqlTime::new(MySqlTimeSign::Positive, 30, 0, 0, 123_456).unwrap();
        assert_eq!(time_text(&t), "30:00:00.123456");
        assert_eq!(
            session_setup_sql(120).as_deref(),
            Some("SET SESSION net_write_timeout = 120")
        );
        assert_eq!(session_setup_sql(0), None);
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
            failed.to_string().contains("MySQL query failed"),
            "{failed}"
        );
    }

    #[test]
    fn byte_cells_decode_as_text_only_for_utf8_text_columns() {
        assert_eq!(
            bytes_to_json(b"slug".to_vec(), true),
            serde_json::json!("slug")
        );
        assert_eq!(
            bytes_to_json(vec![0xff, 0x00], true),
            serde_json::json!("/wA=")
        );
        assert_eq!(
            bytes_to_json(b"slug".to_vec(), false),
            serde_json::json!("c2x1Zw==")
        );
    }

    #[test]
    fn charset_probe_query_reads_every_column_over_zero_rows() {
        assert_eq!(
            charset_probe_query("SELECT a, b FROM t", &["a".into(), "b".into()]).as_deref(),
            Some(
                "SELECT CAST(CHARSET(MAX(q.`a`)) AS CHAR), CAST(CHARSET(MAX(q.`b`)) AS CHAR) \
                 FROM (SELECT * FROM (SELECT a, b FROM t\n) AS q0 LIMIT 0) AS q"
            )
        );
        assert_eq!(
            charset_probe_query("SELECT a, a", &["a".into(), "a".into()]),
            None
        );
        assert_eq!(charset_probe_query("SELECT 1", &[]), None);
    }

    #[test]
    fn charset_probe_query_survives_a_trailing_comment_or_semicolon() {
        // R366: a trailing `-- comment` used to swallow the closing parentheses.
        for query in [
            "SELECT a FROM t -- note",
            "SELECT a FROM t;",
            "SELECT a FROM t # c",
        ] {
            let sql = charset_probe_query(query, &["a".into()]).unwrap();
            assert!(sql.contains("(SELECT a FROM t\n) AS q0"), "{sql}");
        }
    }

    #[test]
    fn digest_query_leads_with_the_key_and_marks_nulls() {
        let sql = digest_query("SELECT * FROM t", "id", &["v".into()]);
        assert!(sql.contains("CONCAT_WS(CHAR(31), COALESCE(CAST(`id` AS CHAR), CONCAT(CHAR(1), 'null')), COALESCE(CAST(`v` AS CHAR), CONCAT(CHAR(1), 'null')))"), "{sql}");
        assert!(sql.contains("CAST(MIN(`id`) AS SIGNED) AS key_min"));
        assert!(sql.ends_with("FROM (SELECT * FROM t) AS _faucet_digest"));
    }
    use faucet_core::shard::plan_pk_shards;

    #[tokio::test]
    async fn new_rejects_out_of_range_batch_size() {
        let mut config = MysqlSourceConfig::new("mysql://localhost/test", "SELECT 1");
        config.batch_size = faucet_core::MAX_BATCH_SIZE + 1;
        match MysqlSource::new(config).await {
            Err(faucet_core::FaucetError::Config(m)) => {
                assert!(m.contains("batch_size"), "got: {m}")
            }
            _ => panic!("expected a batch_size Config error"),
        }
    }

    // dataset_uri is a pure-config method; the source requires a live DB to
    // construct so we verify the credential-stripping logic directly.
    #[test]
    fn dataset_uri_strips_credentials() {
        let redacted = faucet_core::redact_uri_credentials("mysql://u:p@h:3306/db");
        let uri = format!("{}?query={}", redacted, "SELECT 1");
        assert_eq!(uri, "mysql://h:3306/db?query=SELECT 1");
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
        // 2^53 + 1 must NOT be bound as f64 (which would round it). It is a
        // valid i64, so it must classify as I64.
        let v = 9_007_199_254_740_993i64; // 2^53 + 1
        assert_eq!(classify_number(&num(serde_json::json!(v))), NumberBind::I64);
    }

    #[test]
    fn classify_i64_boundaries_are_i64() {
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
    }

    // ── PK-range sharding (Mode B, #262) ─────────────────────────────────────

    #[test]
    fn quote_ident_mysql_backticks_and_escapes() {
        assert_eq!(quote_ident_mysql("id"), "`id`");
        // Embedded backticks are doubled — identifier injection is inert.
        assert_eq!(quote_ident_mysql("we`ird"), "`we``ird`");
    }

    #[test]
    fn shard_wrap_uses_backtick_quoting() {
        let spec = faucet_core::shard::ShardSpec::new(
            "1",
            serde_json::json!({"key": "id", "lo": 100, "hi": 200, "lo_unbounded": false, "hi_unbounded": false}),
        );
        let bounds = PkShardBounds::from_spec(&spec).unwrap();
        let sql = bounds.wrap("SELECT * FROM t", quote_ident_mysql);
        assert!(sql.contains("(SELECT * FROM t) AS _faucet_shard"), "{sql}");
        assert!(sql.contains("`id` >= 100"), "backtick-quoted key: {sql}");
        assert!(sql.contains("`id` < 200"), "half-open upper bound: {sql}");
    }

    #[test]
    fn last_shard_wrap_covers_null_keys() {
        let shards = plan_pk_shards("id", 0, 99, 3);
        let last = PkShardBounds::from_spec(shards.last().unwrap()).unwrap();
        let sql = last.wrap("SELECT * FROM t", quote_ident_mysql);
        assert!(
            sql.contains("`id` IS NULL"),
            "last shard must match NULL keys: {sql}"
        );
    }

    /// Build a source over a lazy pool (no server needed) so the shard glue —
    /// `apply_shard`, `shard_wrap`, and `enumerate_shards`' non-I/O branches —
    /// is testable without Docker.
    fn lazy_source(config: MysqlSourceConfig) -> MysqlSource {
        let pool = MySqlPoolOptions::new()
            // Fail fast at first checkout — these tests never reach a server.
            .acquire_timeout(std::time::Duration::from_millis(200))
            .connect_lazy(&config.connection_url)
            .expect("lazy pool");
        MysqlSource {
            config,
            pool,
            applied_shard: Mutex::new(None),
            json_warned: Mutex::new(Default::default()),
            start_bookmark: Mutex::new(None),
            calls: CallSlot::new(CallContext::new().without_timeout()),
            #[cfg(feature = "arrow")]
            demote_after_rows: None,
            #[cfg(feature = "arrow")]
            shape_change_after_rows: None,
        }
    }

    #[tokio::test]
    async fn apply_shard_then_shard_wrap_narrows_query() {
        use faucet_core::Source as _;
        let mut config = MysqlSourceConfig::new("mysql://root@127.0.0.1:1/db", "SELECT * FROM t");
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

        // A real shard narrows with backtick quoting.
        let spec = &plan_pk_shards("id", 0, 99, 2)[0];
        source.apply_shard(spec).await.unwrap();
        let wrapped = source.shard_wrap("SELECT * FROM t".into());
        assert!(wrapped.contains("`id`"), "got: {wrapped}");
        assert!(wrapped.contains("_faucet_shard"), "got: {wrapped}");

        // Malformed descriptor is rejected.
        let bad = faucet_core::ShardSpec::new("0", serde_json::json!({ "key": "id" }));
        assert!(source.apply_shard(&bad).await.is_err());
    }

    // ── discover: pure catalog-row grouping (#211) ───────────────────────────

    #[test]
    fn descriptors_group_catalog_rows_per_table() {
        let rows: Vec<CatalogRow> = vec![
            (
                "orders".to_string(),
                "id".to_string(),
                "bigint".to_string(),
                false,
                Some(120u64),
            ),
            (
                "orders".to_string(),
                "note".to_string(),
                "varchar".to_string(),
                true,
                Some(120u64),
            ),
            (
                "users".to_string(),
                "total".to_string(),
                "decimal".to_string(),
                false,
                None,
            ),
        ];
        let ds = descriptors_from_catalog(rows);
        assert_eq!(ds.len(), 2, "rows group into one descriptor per table");

        assert_eq!(ds[0].name, "orders", "bare table name — no db qualifier");
        assert_eq!(ds[0].kind, "table");
        assert_eq!(ds[0].estimated_rows, Some(120));
        assert_eq!(ds[0].config_patch["query"], "SELECT * FROM `orders`");
        let schema = ds[0].schema.as_ref().unwrap();
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["properties"]["id"]["type"], "integer");
        assert_eq!(
            schema["properties"]["note"]["type"],
            serde_json::json!(["string", "null"]),
            "nullable column"
        );

        assert_eq!(ds[1].name, "users");
        assert_eq!(ds[1].estimated_rows, None, "NULL table_rows = no estimate");
        assert_eq!(
            ds[1].schema.as_ref().unwrap()["properties"]["total"]["type"],
            "number"
        );
    }

    #[test]
    fn descriptors_quote_hostile_identifiers() {
        let rows: Vec<CatalogRow> = vec![(
            "we`ird".to_string(),
            "id".to_string(),
            "int".to_string(),
            false,
            None,
        )];
        let ds = descriptors_from_catalog(rows);
        assert_eq!(
            ds[0].config_patch["query"], "SELECT * FROM `we``ird`",
            "embedded backticks are doubled"
        );
    }

    #[test]
    fn descriptors_empty_catalog_is_empty() {
        assert!(descriptors_from_catalog(Vec::new()).is_empty());
    }

    #[tokio::test]
    async fn source_advertises_discover() {
        use faucet_core::Source as _;
        let source = lazy_source(MysqlSourceConfig::new(
            "mysql://root@127.0.0.1:1/db",
            "SELECT 1",
        ));
        assert!(source.supports_discover());
        // Against an unreachable server the catalog query surfaces the typed
        // discovery error (exercises the error path without Docker).
        let err = source.discover().await.unwrap_err();
        assert!(
            err.to_string().contains("catalog discovery failed"),
            "typed error: {err}"
        );
    }

    #[tokio::test]
    async fn enumerate_shards_without_config_is_whole_and_with_config_needs_db() {
        use faucet_core::Source as _;
        // No `shard` config → single whole shard, no I/O.
        let plain = lazy_source(MysqlSourceConfig::new(
            "mysql://root@127.0.0.1:1/db",
            "SELECT 1",
        ));
        assert!(!plain.is_shardable());
        let shards = plain.enumerate_shards(4).await.unwrap();
        assert_eq!(shards.len(), 1);
        assert!(shards[0].is_whole());

        // With config, enumeration must reach the (unreachable) server → the
        // bounds-probe error path surfaces as FaucetError::Source.
        let mut config = MysqlSourceConfig::new("mysql://root@127.0.0.1:1/db", "SELECT 1");
        config.shard = Some(crate::config::ShardConfig { key: "id".into() });
        let sharded = lazy_source(config);
        let err = sharded.enumerate_shards(4).await.unwrap_err();
        assert!(
            err.to_string().contains("shard bounds"),
            "expected bounds-probe error, got: {err}"
        );
    }

    #[test]
    fn key_discovery_errors_name_the_backend() {
        let e = key_discovery_error(sqlx::Error::RowNotFound);
        assert!(
            e.to_string()
                .contains("mysql: primary-key discovery failed"),
            "{e}"
        );
    }

    #[test]
    fn only_timeouts_and_cancels_fail_a_describe() {
        assert!(is_hard_failure(&FaucetError::Timeout {
            operation: "x".into(),
            after: std::time::Duration::from_secs(1)
        }));
        assert!(is_hard_failure(&FaucetError::Cancelled {
            operation: "x".into()
        }));
        assert!(!is_hard_failure(&FaucetError::Source(
            "cannot describe".into()
        )));
    }

    #[test]
    fn a_bookmark_token_in_a_comment_is_not_bound() {
        let ctx = std::collections::HashMap::new();
        let (q, binds) = bind_bookmark(
            "SELECT * /* @bookmark */ FROM t -- @bookmark\nWHERE ts >= @bookmark",
            &ctx,
            &serde_json::json!(5),
            false,
        );
        assert_eq!(binds, vec![serde_json::json!(5)], "{q}");
        assert!(q.contains("/* @bookmark */") && q.ends_with(">= ?"), "{q}");
    }

    #[test]
    fn bookmark_tokens_bind_in_marker_order() {
        let ctx = std::collections::HashMap::from([("p".to_string(), serde_json::json!("x"))]);
        let (q, binds) = bind_bookmark(
            "SELECT * FROM t WHERE ts >= @bookmark AND a = {p}",
            &ctx,
            &serde_json::json!(5),
            false,
        );
        assert_eq!(q, "SELECT * FROM t WHERE ts >= ? AND a = ?");
        let (q, _) = bind_bookmark(
            "SELECT * FROM t WHERE k >= @bookmark",
            &ctx,
            &serde_json::json!("AQI="),
            true,
        );
        assert_eq!(q, "SELECT * FROM t WHERE k >= FROM_BASE64(?)");
        assert_eq!(binds, vec![serde_json::json!(5), serde_json::json!("x")]);
        assert_eq!(
            cursor_order(&cursor_filter("SELECT 1", "ts", false), "ts"),
            "SELECT * FROM (SELECT 1\n) AS q WHERE q.`ts` >= ? ORDER BY q.`ts`"
        );
    }

    #[test]
    fn cursor_filter_survives_a_trailing_comment_or_semicolon() {
        for q in [
            "SELECT 1 -- keep",
            "SELECT 1;",
            "SELECT 1 # keep",
            "SELECT '#' /* x */",
        ] {
            let w = cursor_filter(q, "ts", false);
            assert!(w.contains("\n) AS q WHERE"), "{w}");
            assert!(!w.contains("keep") && !w.contains("/* x"), "{w}");
        }
    }

    #[test]
    fn default_state_key_names_the_host_and_is_valid() {
        let cfg = MysqlSourceConfig::new("mysql://u:secret@db.example:3306/app", "SELECT 1");
        let key = default_state_key(&cfg);
        assert!(key.starts_with("mysql:db.example:"), "{key}");
        assert!(!key.contains("secret"));
        faucet_core::state::validate_state_key(&key).unwrap();
        assert_eq!(url_host("nope"), None);
        let odd = MysqlSourceConfig::new("mysql://", "SELECT 1");
        assert!(default_state_key(&odd).starts_with("mysql:mysql:"));
    }

    #[tokio::test]
    async fn incremental_state_key_and_start_bookmark() {
        use faucet_core::Source as _;
        let full = lazy_source(MysqlSourceConfig::new(
            "mysql://root@127.0.0.1:1/db",
            "SELECT 1",
        ));
        assert_eq!(full.state_key(), None);
        assert!(
            full.plan_fetch(&Default::default())
                .await
                .unwrap()
                .2
                .is_none()
        );

        let cfg = MysqlSourceConfig::new("mysql://root@127.0.0.1:1/db", "SELECT 1")
            .incremental("ts", serde_json::json!(3));
        let src = lazy_source(cfg.clone());
        assert!(src.state_key().unwrap().starts_with("mysql:127.0.0.1:"));
        let (q, binds, tracker) = src.plan_fetch(&Default::default()).await.unwrap();
        assert!(q.ends_with("ORDER BY q.`ts`"), "{q}");
        assert_eq!(binds, vec![serde_json::json!(3)]);
        assert!(tracker.is_some());
        src.apply_start_bookmark(serde_json::json!({"value": 9, "boundary": []}))
            .await
            .unwrap();
        let (_, binds, _) = src.plan_fetch(&Default::default()).await.unwrap();
        assert_eq!(binds, vec![serde_json::json!(9)]);
        assert!(
            src.apply_start_bookmark(serde_json::json!({"value": null}))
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
        let mut cfg = MysqlSourceConfig::new("mysql://root@127.0.0.1:1/db", "SELECT 1 AS ts")
            .incremental("ts", serde_json::json!(0));
        cfg.shard = Some(crate::config::ShardConfig { key: "ts".into() });
        let src = lazy_source(cfg);
        assert!(src.fetch_all().await.is_err());
        assert!(src.fetch_all_incremental().await.is_err());
        assert!(src.enumerate_shards(2).await.is_err());
        let range = faucet_core::diff::KeyRange {
            lo: Some(0),
            hi: Some(10),
        };
        assert!(src.range_digest(&range, "ts", &[]).await.is_err());
    }

    #[tokio::test]
    async fn metadata_describe_failures_name_the_step() {
        let cfg = MysqlSourceConfig::new("mysql://root@127.0.0.1:1/db", "SELECT 1 AS ts")
            .incremental("ts", serde_json::json!(0));
        let src = lazy_source(cfg);
        // A single-precision bound describes the query first.
        let err = src
            .incremental_base(&Default::default(), "ts", &serde_json::json!(1.5), false)
            .await
            .unwrap_err();
        assert!(!err.to_string().is_empty());
        // A string bookmark asks whether the cursor is binary.
        let err = src
            .incremental_base(&Default::default(), "ts", &serde_json::json!("abc"), false)
            .await
            .unwrap_err();
        assert!(!err.to_string().is_empty());
    }

    #[tokio::test]
    async fn timed_passes_through_without_a_limit_and_times_out_with_one() {
        let src = lazy_source(MysqlSourceConfig::new(
            "mysql://root@127.0.0.1:1/db",
            "SELECT 1",
        ));
        assert_eq!(
            src.timed(0, async { Ok::<_, FaucetError>(7) })
                .await
                .unwrap(),
            7
        );
        tokio::time::pause();
        let err = src
            .timed(1, async {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                Ok::<_, FaucetError>(1)
            })
            .await
            .unwrap_err();
        assert!(matches!(err, FaucetError::Timeout { .. }), "{err}");
    }

    #[test]
    fn declared_types_follow_the_rendering() {
        use faucet_core::LogicalType as L;
        assert_eq!(declared_type("BOOLEAN"), L::Int64);
        assert_eq!(declared_type("TIME"), L::String);
        assert_eq!(declared_type("BIT"), L::String);
        assert_eq!(declared_type("TIMESTAMP"), L::Timestamp { tz: true });
        assert_eq!(declared_type("DATETIME"), L::Timestamp { tz: true });
        assert_eq!(
            declared_type("DECIMAL"),
            L::Decimal {
                precision: None,
                scale: None
            }
        );
        assert_eq!(
            declared_type("BIGINT UNSIGNED"),
            L::Decimal {
                precision: Some(20),
                scale: Some(0)
            }
        );
        assert_eq!(declared_type("INT"), L::Int64);
        assert_eq!(declared_type("DATE"), L::Date);
        assert_eq!(declared_type("JSON"), L::Json);
        assert_eq!(declared_type("VARBINARY"), L::Bytes);
        assert_eq!(declared_type("GEOMETRY"), L::String);
    }
}
