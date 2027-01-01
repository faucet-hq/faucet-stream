//! The ClickHouse [`Sink`] implementation — HTTP client and batched
//! `INSERT … FORMAT JSONEachRow` writes.

use async_trait::async_trait;
use faucet_common_clickhouse::{apply_auth, build_json_each_row, query_params};
use faucet_common_sql::dialects::ClickHouse;
use faucet_common_sql::{SqlDialect, TableTarget};
use faucet_core::check::{CheckContext, CheckReport, Probe};
use faucet_core::driver::{DriverSink, PageWrite, RowPolicy, SinkDriver};
use faucet_core::util::{DEFAULT_ERROR_BODY_MAX_LEN, check_http_response};
use faucet_core::{CallSlot, FaucetError, Sink};
use serde_json::Value;

use crate::config::ClickHouseSinkConfig;

/// ClickHouse sink (HTTP interface, `INSERT … FORMAT JSONEachRow`).
///
/// Built on the family-neutral sink driver (RFC 0014): `ClickHouseDriver`
/// holds the insert paths and [`DriverSink`] serves the plain, reported and
/// per-row writes from them.
pub struct ClickHouseSink {
    inner: DriverSink<ClickHouseDriver>,
}

/// The ClickHouse I/O primitives the sink runs on.
pub(crate) struct ClickHouseDriver {
    /// Whether the target has been confirmed present for this sink instance
    /// (#580). One check per run, not per page.
    pub(crate) table_ready: std::sync::atomic::AtomicBool,
    /// The source's declared columns (#955).
    declared: faucet_core::DeclaredSlot,
    /// Records accumulated across `write_batch` calls (#617).
    ///
    /// ClickHouse creates one MergeTree part per insert, so an insert per
    /// small page is not merely slow — it trips "too many parts", a hard
    /// failure. Merging pages is the fix the engine actually wants.
    pub(crate) pending: tokio::sync::Mutex<faucet_core::PageAccumulator>,
    /// The target's columns (name → type), loaded once; `Some(None)` when
    /// the table could not be described.
    /// Set once a statement's outcome is unknown (see `commit_or_restore`).
    poisoned: std::sync::OnceLock<String>,
    known_columns: tokio::sync::Mutex<Option<Option<ColumnTypes>>>,
    /// Columns the server computes (`MATERIALIZED` / `ALIAS`): an `INSERT` that
    /// names one is refused as an unknown field, so their values are dropped.
    /// Read with the column types.
    computed_columns: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Computed columns already warned about (once each).
    computed_warned: std::sync::Mutex<std::collections::HashSet<String>>,
    pub(crate) config: ClickHouseSinkConfig,
    pub(crate) client: faucet_core::http::Client,
    /// Resolved once in [`ClickHouseSink::new`] so the hot path never re-parses.
    pub(crate) base_url: String,
    /// Per-sink run id for staged-object keys (avoids cross-run collisions).
    #[cfg(feature = "staging")]
    stage_run_id: String,
    /// Monotonic part counter for staged objects within this sink.
    #[cfg(feature = "staging")]
    stage_seq: std::sync::atomic::AtomicUsize,
}

/// Quote a (possibly schema-qualified) table name. Each `.`-separated segment
/// is quoted with the dialect's backslash-escaping identifier quoting, so
/// `db.table` becomes `"db"."table"` — safe against identifier injection while
/// preserving the database/table split.
fn quote_table(table: &str) -> String {
    faucet_common_sql::dialects::clickhouse::quote_table(table)
}

/// The engine target of `table`.
fn target(table: &str) -> TableTarget {
    TableTarget::new(table, quote_table(table))
}

/// `CREATE TABLE IF NOT EXISTS … ENGINE = MergeTree ORDER BY tuple()` (#580).
///
/// Every column is `Nullable(…)` (ClickHouse rejects a null into a
/// non-nullable column); `ORDER BY tuple()` is the neutral sort key — faucet
/// has no basis to pick one, and guessing wrong bakes a bad primary index into
/// the table. An operator who cares defines the table and sets
/// `create_table: false`.
fn build_create_table_sql(table: &str, columns: &[faucet_core::PlannedColumn]) -> String {
    ClickHouse
        .create_table_sql(&target(table), columns, &[])
        .expect("clickhouse CREATE TABLE")
}

/// Build the `INSERT … FORMAT JSONEachRow` statement (carried in the `query`
/// URL parameter; the row data travels in the request body).
fn insert_statement(table: &str) -> String {
    format!("INSERT INTO {} FORMAT JSONEachRow", quote_table(table))
}

/// Parse RFC 3339 / ISO-8601 timestamps (`T`, `Z`, offsets, fractions) into
/// `DateTime` columns; the default `basic` parser rejects them.
pub(crate) const DATE_TIME_INPUT: (&str, &str) = ("date_time_input_format", "best_effort");

/// Build the ordered query parameters for an insert request: the `database`,
/// any async-insert settings, and the `query` statement. Pure and
/// unit-testable.
fn insert_params(
    database: &str,
    statement: &str,
    async_insert: bool,
    wait_for_async_insert: bool,
) -> Vec<(String, String)> {
    let mut settings: Vec<(&str, &str)> = vec![DATE_TIME_INPUT];
    if async_insert {
        settings.push(("async_insert", "1"));
        settings.push((
            "wait_for_async_insert",
            if wait_for_async_insert { "1" } else { "0" },
        ));
    }
    // A field with no column is an error, never silently dropped (newer
    // servers default this setting to 1).
    settings.push(("input_format_skip_unknown_fields", "0"));
    settings.push(("query", statement));
    query_params(database, &settings)
}

/// The request for a staged `INSERT … SELECT FROM s3()/gcs()`: the statement
/// in the body (no `query` URL parameter, so credentials in it never reach a
/// URL), plus the best-effort timestamp parser for the staged rows.
#[cfg(feature = "staging")]
pub(crate) fn staged_request(
    client: &reqwest::Client,
    base_url: &str,
    connection: &faucet_common_clickhouse::ClickHouseConnection,
    statement: &str,
) -> reqwest::RequestBuilder {
    let params = query_params(&connection.database, &[DATE_TIME_INPUT]);
    let req = client
        .post(base_url)
        .query(&params)
        .body(statement.to_string());
    apply_auth(req, connection)
}

/// Column name → ClickHouse type name.
type ColumnTypes = std::collections::HashMap<String, String>;

/// `SELECT name, type FROM system.columns` for `table` (`db.table` or a bare
/// name in the session database), one `{"name": …, "type": …}` per line.
fn columns_query(table: &str) -> String {
    let (db, name) = match table.split_once('.') {
        Some((db, name)) => (
            faucet_common_clickhouse::sql_literal(&Value::String(db.to_string())),
            name,
        ),
        None => ("currentDatabase()".to_string(), table),
    };
    format!(
        "SELECT name, type, default_kind FROM system.columns WHERE database = {db} AND table = {} FORMAT JSONEachRow",
        faucet_common_clickhouse::sql_literal(&Value::String(name.to_string()))
    )
}

/// Parse a [`columns_query`] response.
fn parse_columns(body: &str) -> ColumnTypes {
    body.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|v| {
            let name = v.get("name").and_then(Value::as_str)?.to_owned();
            let ty = v
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            Some((name, ty))
        })
        .collect()
}

/// The columns of a [`columns_query`] response the server computes
/// (`default_kind` `MATERIALIZED` or `ALIAS`): never written, so a value for
/// one cannot be inserted (`EPHEMERAL` and `DEFAULT` columns can).
fn parse_computed(body: &str) -> std::collections::HashSet<String> {
    body.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| {
            matches!(
                v.get("default_kind").and_then(Value::as_str),
                Some("MATERIALIZED" | "ALIAS")
            )
        })
        .filter_map(|v| v.get("name").and_then(Value::as_str).map(str::to_owned))
        .collect()
}

/// `records` without the values of computed columns, borrowed when none carries
/// one. A record that carried only computed columns would insert a row of pure
/// defaults, so it is refused instead. Each computed column is warned about
/// once through `warn`.
fn without_computed<'a>(
    records: &'a [Value],
    computed: &std::collections::HashSet<String>,
    mut warn: impl FnMut(&str),
) -> Result<std::borrow::Cow<'a, [Value]>, FaucetError> {
    if computed.is_empty() {
        return Ok(std::borrow::Cow::Borrowed(records));
    }
    let carries = |o: &serde_json::Map<String, Value>| o.keys().any(|k| computed.contains(k));
    if !records.iter().filter_map(Value::as_object).any(carries) {
        return Ok(std::borrow::Cow::Borrowed(records));
    }
    let mut out = Vec::with_capacity(records.len());
    for (i, r) in records.iter().enumerate() {
        match r.as_object() {
            Some(o) if carries(o) => {
                let kept: serde_json::Map<String, Value> = o
                    .iter()
                    .filter(|(k, _)| !computed.contains(k.as_str()))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                for k in o.keys().filter(|k| computed.contains(k.as_str())) {
                    warn(k);
                }
                if kept.is_empty() {
                    return Err(FaucetError::Sink(format!(
                        "clickhouse: record {i} carries only columns the table computes \
                         (MATERIALIZED / ALIAS), so nothing of it can be inserted"
                    )));
                }
                out.push(Value::Object(kept));
            }
            _ => out.push(r.clone()),
        }
    }
    Ok(std::borrow::Cow::Owned(out))
}

/// Positions of the records that carry only columns the table computes: such a
/// record has nothing to insert, so the per-row path fails exactly that row
/// (DLQ-routable) instead of the whole page.
fn generated_only_rows(
    records: &[Value],
    computed: &std::collections::HashSet<String>,
) -> Vec<usize> {
    if computed.is_empty() {
        return Vec::new();
    }
    records
        .iter()
        .enumerate()
        .filter(|(_, r)| {
            r.as_object()
                .is_some_and(|o| !o.is_empty() && o.keys().all(|k| computed.contains(k.as_str())))
        })
        .map(|(i, _)| i)
        .collect()
}

/// Whether a ClickHouse column type stores text (`String` / `FixedString`,
/// possibly under `Nullable` / `LowCardinality`).
fn is_text_type(ty: &str) -> bool {
    let mut t = ty.trim();
    loop {
        let inner = ["Nullable(", "LowCardinality("]
            .iter()
            .find_map(|w| t.strip_prefix(w).and_then(|r| r.strip_suffix(')')));
        match inner {
            Some(i) => t = i.trim(),
            None => break,
        }
    }
    t == "String" || t.starts_with("FixedString(")
}

/// Records whose object/array values bound for a text column are replaced by
/// their JSON text; `None` when no record needs it. `JSONEachRow` reads such a
/// value into a `String` column only as a quoted string.
fn nested_as_text(records: &[Value], columns: &ColumnTypes) -> Option<Vec<Value>> {
    let needs = |o: &serde_json::Map<String, Value>| {
        o.iter().any(|(k, v)| {
            (v.is_object() || v.is_array()) && columns.get(k).is_some_and(|t| is_text_type(t))
        })
    };
    if !records.iter().filter_map(Value::as_object).any(needs) {
        return None;
    }
    Some(
        records
            .iter()
            .map(|r| match r.as_object() {
                Some(o) if needs(o) => Value::Object(
                    o.iter()
                        .map(|(k, v)| {
                            let text = (v.is_object() || v.is_array())
                                && columns.get(k).is_some_and(|t| is_text_type(t));
                            let v = if text {
                                Value::String(v.to_string())
                            } else {
                                v.clone()
                            };
                            (k.clone(), v)
                        })
                        .collect(),
                ),
                _ => r.clone(),
            })
            .collect(),
    )
}

/// Record fields (first-seen order) that are not in `known`.
fn missing_fields(records: &[Value], known: &ColumnTypes) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for key in records
        .iter()
        .filter_map(Value::as_object)
        .flat_map(|o| o.keys())
    {
        if !known.contains_key(key) && !out.contains(key) {
            out.push(key.clone());
        }
    }
    out
}

/// `ALTER TABLE … ADD COLUMN IF NOT EXISTS` for a field first seen after the
/// table existed, typed like an auto-created column.
fn add_column_sql(table: &str, column: &faucet_core::PlannedColumn) -> String {
    ClickHouse
        .add_column_sql(&target(table), &column.name, column.base_type)
        .expect("clickhouse ADD COLUMN")
}

/// Lengths of the consecutive chunks of `rows` whose estimated serialized
/// size stays within `max_bytes`; a row larger than the budget ships alone.
fn chunk_lens_by_bytes(rows: &[Value], max_bytes: usize) -> Vec<usize> {
    let mut lens = Vec::new();
    let (mut count, mut bytes) = (0usize, 0usize);
    for row in rows {
        let size = faucet_core::usage::estimate_json_bytes(row) as usize;
        if count > 0 && bytes + size > max_bytes {
            lens.push(count);
            count = 0;
            bytes = 0;
        }
        count += 1;
        bytes += size;
    }
    if count > 0 {
        lens.push(count);
    }
    lens
}

impl ClickHouseDriver {
    /// Insert one accumulated group, split by estimated bytes
    /// (`max_insert_bytes`) so a single HTTP request stays a reasonable size
    /// without undoing the accumulator (#617). The per-page paths use
    /// [`Self::commit_page`].
    async fn commit_group(
        &self,
        calls: &CallSlot,
        rows: &[Value],
    ) -> Result<(), (usize, FaucetError)> {
        self.send_chunks(
            calls,
            rows,
            chunk_lens_by_bytes(rows, self.config.max_insert_bytes),
        )
        .await
    }

    /// Insert one page, split at `batch_size` rows (`0` = one request).
    async fn commit_page(
        &self,
        calls: &CallSlot,
        rows: &[Value],
    ) -> Result<(), (usize, FaucetError)> {
        let chunk_len = if self.config.batch_size == 0 {
            rows.len().max(1)
        } else {
            self.config.batch_size
        };
        let lens: Vec<usize> = rows.chunks(chunk_len).map(<[Value]>::len).collect();
        self.send_chunks(calls, rows, lens).await
    }

    async fn send_chunks(
        &self,
        calls: &CallSlot,
        rows: &[Value],
        lens: Vec<usize>,
    ) -> Result<(), (usize, FaucetError)> {
        let mut done = 0;
        for len in lens {
            let chunk = &rows[done..done + len];
            self.send_insert(calls, chunk)
                .await
                .map_err(|e| (done, e))?;
            done += len;
            tracing::debug!(records = len, "ClickHouse insert chunk written");
        }
        Ok(())
    }

    /// Record that an earlier statement's outcome is unknown (once per sink).
    fn poison(&self, e: &FaucetError) {
        if self.poisoned.set(e.to_string()).is_ok() {
            tracing::warn!(error = %e, "clickhouse: a statement's outcome is unknown; its rows were not retried so they cannot be duplicated");
            faucet_core::io::record_unknown_outcome("clickhouse");
        }
    }

    /// Fail fast after an unknown outcome (the accumulator path only).
    fn check_poison(&self) -> Result<(), FaucetError> {
        match self.poisoned.get() {
            Some(e) => Err(FaucetError::Sink(format!(
                "clickhouse: an earlier statement's outcome is unknown ({e}); its rows were not \
                 retried so they cannot be duplicated; check the destination"
            ))),
            None => Ok(()),
        }
    }

    /// Commit a group the accumulator handed out; on failure put back the
    /// uncommitted rows of earlier pages (`rows[..keep_end]`), so a retried
    /// write or `flush` commits them instead of dropping them.
    async fn commit_or_restore(
        &self,
        calls: &CallSlot,
        rows: Vec<Value>,
        keep_end: usize,
    ) -> Result<(), FaucetError> {
        if let Err((done, e)) = self.commit_group(calls, &rows).await {
            // A failure that may have been applied must not put its rows back:
            // the unwind flush would commit them a second time. They are left
            // to the next run (the bookmark never advanced) and the sink
            // refuses further accumulator writes.
            if clickhouse_fate(&e) == faucet_core::io::OutcomeFate::Unknown {
                self.poison(&e);
                return Err(outcome_unknown(&e));
            }
            if done < keep_end {
                let mut rows = rows;
                rows.truncate(keep_end);
                rows.drain(..done);
                self.pending.lock().await.restore(rows);
            }
            return Err(e);
        }
        Ok(())
    }

    /// Make sure the target table exists before the first write (#580).
    async fn ensure_table_ready(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<(), FaucetError> {
        use std::sync::atomic::Ordering;
        if self.table_ready.load(Ordering::Relaxed) {
            return Ok(());
        }
        if !self.config.create_table {
            // Nothing to probe against cheaply that `EXISTS TABLE` doesn't
            // already answer; a missing table then surfaces from the INSERT
            // itself. What this branch guarantees is that faucet does not
            // create one behind the operator's back.
            self.table_ready.store(true, Ordering::Relaxed);
            return Ok(());
        }
        // A page with nothing inferable leaves the table uncreated so the next
        // page can try, rather than emitting a zero-column CREATE.
        let declared = self.declared.get();
        let fits = |t: &faucet_core::LogicalType, v: &Value| ClickHouse.declared_fits(t, v);
        let Some(columns) =
            faucet_core::plan_columns_declared_with(records, declared.as_ref(), &fits)
        else {
            return Ok(());
        };
        let sql = build_create_table_sql(&self.config.table, &columns);
        self.execute_statement(calls, &sql).await?;
        // The cached column list (possibly "none") predates this table.
        *self.known_columns.lock().await = None;
        self.table_ready.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// The destination's column types for a staged load, read fresh (a table
    /// created or altered since the cache was filled is seen). A table that
    /// cannot be described fails the load before anything is uploaded: the
    /// staged statement needs the types to type the file.
    #[cfg(feature = "staging")]
    pub(crate) async fn destination_column_types(
        &self,
        calls: &CallSlot,
    ) -> Result<ColumnTypes, FaucetError> {
        let body = self
            .query_text(calls, &columns_query(&self.config.table))
            .await?;
        let cols = parse_columns(&body);
        self.set_computed(parse_computed(&body));
        let mut known = self.known_columns.lock().await;
        *known = Some((!cols.is_empty()).then(|| cols.clone()));
        if cols.is_empty() {
            return Err(FaucetError::Sink(format!(
                "clickhouse: could not describe table {}; the staged load needs its column types",
                self.config.table
            )));
        }
        Ok(cols)
    }

    /// Make every field of `records` a column before the page is buffered:
    /// with `create_table` a missing one is added (typed from the page),
    /// without it the write fails naming the fields.
    async fn ensure_columns(&self, calls: &CallSlot, records: &[Value]) -> Result<(), FaucetError> {
        let mut known = self.known_columns.lock().await;
        // A table that described as having no columns is read again: it may
        // have been created (or altered) since, and caching "no columns" would
        // leave every later field unchecked.
        if !matches!(*known, Some(Some(_))) {
            let body = self
                .query_text(calls, &columns_query(&self.config.table))
                .await?;
            let cols = parse_columns(&body);
            self.set_computed(parse_computed(&body));
            *known = Some((!cols.is_empty()).then_some(cols));
        }
        let Some(Some(cols)) = known.as_mut() else {
            return Ok(());
        };
        let missing = missing_fields(records, cols);
        if missing.is_empty() {
            return Ok(());
        }
        if !self.config.create_table {
            return Err(FaucetError::Sink(format!(
                "clickhouse: table {} has no column for field(s) {}; add them, drop the \
                 fields with a transform, or set `create_table: true`",
                self.config.table,
                missing.join(", ")
            )));
        }
        let planned = faucet_core::plan_columns(records).unwrap_or_default();
        for column in planned.iter().filter(|c| missing.contains(&c.name)) {
            self.execute_statement(calls, &add_column_sql(&self.config.table, column))
                .await?;
            cols.insert(
                column.name.clone(),
                ClickHouse.type_name(column.base_type).to_string(),
            );
        }
        Ok(())
    }

    fn set_computed(&self, computed: std::collections::HashSet<String>) {
        *self
            .computed_columns
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = computed;
    }

    /// `records` ready to insert: values of computed columns dropped (a
    /// `MATERIALIZED` / `ALIAS` column is refused by an `INSERT`, and the
    /// column still counts as known, so no `ADD COLUMN` is attempted for it)
    /// and nested values for text columns rendered as JSON text (after
    /// [`Self::ensure_columns`] loaded the column types).
    async fn encode_nested<'a>(
        &self,
        records: &'a [Value],
    ) -> Result<std::borrow::Cow<'a, [Value]>, FaucetError> {
        let computed = self
            .computed_columns
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let stripped = without_computed(records, &computed, |column| {
            let first = self
                .computed_warned
                .lock()
                .map(|mut w| w.insert(column.to_string()))
                .unwrap_or(false);
            if first {
                tracing::warn!(
                    table = %self.config.table,
                    column,
                    "clickhouse: the column is computed by the table (MATERIALIZED / ALIAS); \
                     its values are dropped (warned once per column)"
                );
            }
        })?;
        let known = self.known_columns.lock().await;
        Ok(match known.as_ref().and_then(Option::as_ref) {
            Some(cols) => match nested_as_text(&stripped, cols) {
                Some(owned) => std::borrow::Cow::Owned(owned),
                None => stripped,
            },
            None => stripped,
        })
    }

    /// Run one statement and return the response body.
    ///
    /// The statement rides the **body**, not the `query` param: a POST with
    /// no body has neither `Content-Length` nor chunked encoding, which
    /// ClickHouse rejects with HTTP 411. Sending the SQL as the body is also
    /// the shape that avoids URL-length limits on a long statement.
    async fn query_text(&self, calls: &CallSlot, sql: &str) -> Result<String, FaucetError> {
        let params: Vec<(String, String)> =
            vec![("database".into(), self.config.connection.database.clone())];
        let req = self
            .client
            .post(&self.base_url)
            .query(&params)
            .body(sql.to_string());
        let req = apply_auth(req, &self.config.connection);
        let resp = self.client.call(&calls.get(), "query", req).await?;
        let resp = check_http_response(resp, DEFAULT_ERROR_BODY_MAX_LEN).await?;
        self.client.text(resp).await
    }

    /// Run one DDL/DML statement through the HTTP interface.
    async fn execute_statement(&self, calls: &CallSlot, sql: &str) -> Result<(), FaucetError> {
        self.query_text(calls, sql).await.map(|_| ())
    }

    /// Validate the config and build the reusable HTTP client.
    fn new(config: ClickHouseSinkConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let base_url = config.connection.base_url()?;
        let client = faucet_common_clickhouse::http_client(&config.connection)?;
        Ok(Self {
            table_ready: std::sync::atomic::AtomicBool::new(false),
            declared: faucet_core::DeclaredSlot::new(),
            poisoned: std::sync::OnceLock::new(),
            known_columns: tokio::sync::Mutex::new(None),
            computed_columns: std::sync::Mutex::new(std::collections::HashSet::new()),
            computed_warned: std::sync::Mutex::new(std::collections::HashSet::new()),
            pending: tokio::sync::Mutex::new(faucet_core::PageAccumulator::bounded(
                config.commit_rows,
                config.commit_bytes,
            )),
            config,
            client,
            base_url,
            #[cfg(feature = "staging")]
            stage_run_id: crate::staged::new_stage_run_id(),
            #[cfg(feature = "staging")]
            stage_seq: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    /// Stage the page to `uploader`'s store and build the `INSERT … SELECT FROM
    /// s3()/gcs()` statement. Split out from `write_batch_staged` so it
    /// can be tested against an in-memory object store (the network execution is
    /// the only untested part).
    #[cfg(feature = "staging")]
    pub(crate) async fn stage_and_build_sql(
        &self,
        uploader: &faucet_core::staging::StageUploader,
        records: &[Value],
        staging: &crate::config::ClickHouseStagingConfig,
        types: &ColumnTypes,
    ) -> Result<(faucet_core::staging::StagedFile, String), FaucetError> {
        use crate::staged::{clickhouse_stage_insert_sql_typed, staged_https_url};
        use std::sync::atomic::Ordering;

        // The columns of the file, in its order, each with the destination's
        // type. A page column the table lacks fails before anything is uploaded.
        let columns = faucet_core::staging::page_columns(records)?
            .into_iter()
            .map(|name| match types.get(&name) {
                Some(ty) => Ok((name, ty.clone())),
                None => Err(FaucetError::Sink(format!(
                    "clickhouse: table {} has no column `{name}` for a staged load",
                    self.config.table
                ))),
            })
            .collect::<Result<Vec<_>, _>>()?;

        let loc = uploader.location().clone();
        let seq = self.stage_seq.fetch_add(1, Ordering::Relaxed);
        let staged = uploader
            .stage_page(
                &staging.spec,
                &self.config.table,
                &self.stage_run_id,
                seq,
                records,
                None,
            )
            .await?;

        let url = staged_https_url(
            loc.scheme,
            &loc.bucket,
            &staged.key,
            staging.region.as_deref(),
            staging.endpoint.as_deref(),
        )?;
        let creds = staging
            .access_key
            .as_deref()
            .zip(staging.secret_key.as_deref());
        let sql = clickhouse_stage_insert_sql_typed(
            &quote_table(&self.config.table),
            loc.scheme,
            &url,
            creds,
            staging.spec.format,
            &columns,
        )?;
        Ok((staged, sql))
    }

    /// Send one `INSERT … FORMAT JSONEachRow` request for a slice of records.
    async fn send_insert(&self, calls: &CallSlot, records: &[Value]) -> Result<(), FaucetError> {
        let body = build_json_each_row(records)?;
        let statement = insert_statement(&self.config.table);
        let params = insert_params(
            &self.config.connection.database,
            &statement,
            self.config.async_insert,
            self.config.wait_for_async_insert,
        );
        let req = self.client.post(&self.base_url).query(&params).body(body);
        let req = apply_auth(req, &self.config.connection);
        let resp = self.client.call(&calls.get(), "insert", req).await?;
        check_http_response(resp, DEFAULT_ERROR_BODY_MAX_LEN).await?;
        Ok(())
    }
}

impl ClickHouseSink {
    /// Validate the config and build the reusable HTTP client.
    pub fn new(config: ClickHouseSinkConfig) -> Result<Self, FaucetError> {
        Ok(Self {
            inner: DriverSink::new(ClickHouseDriver::new(config)?),
        })
    }

    #[cfg(all(test, feature = "staging"))]
    pub(crate) async fn stage_and_build_sql(
        &self,
        uploader: &faucet_core::staging::StageUploader,
        records: &[Value],
        staging: &crate::config::ClickHouseStagingConfig,
        types: &ColumnTypes,
    ) -> Result<(faucet_core::staging::StagedFile, String), FaucetError> {
        self.inner
            .driver()
            .stage_and_build_sql(uploader, records, staging, types)
            .await
    }
}

#[async_trait]
impl Sink for ClickHouseSink {
    faucet_core::forward_sink!(inner);
}

impl ClickHouseDriver {
    /// Commit whatever the cross-page accumulator holds (#617).
    ///
    /// The pipeline calls `flush` at every bookmark-carrying page and once at
    /// the end, so a buffered group is always committed before the bookmark
    /// advances — records left in the accumulator after a "successful" run
    /// would be data loss with a green exit code.
    async fn flush_pending(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.check_poison()?;
        let group = {
            let mut open = self.pending.lock().await;
            open.finish()
        };
        if let Some(rows) = group {
            let len = rows.len();
            self.commit_or_restore(calls, rows, len).await?;
        }
        Ok(())
    }

    /// The DLQ path commits per page (#789 SQL-21): earlier buffered rows are
    /// committed first, then this page alone, so a failed commit can name
    /// exactly the rows of *this* page that did not land.
    async fn write_partial(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        self.flush_pending(calls).await?;
        self.ensure_table_ready(calls, records).await?;
        self.ensure_columns(calls, records).await?;
        let computed = self
            .computed_columns
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let bad = generated_only_rows(records, &computed);
        if bad.is_empty() {
            return self.partial_encoded(calls, records).await;
        }
        // A record carrying only computed columns fails its own row; the rest
        // of the page is written.
        let kept: Vec<Value> = records
            .iter()
            .enumerate()
            .filter(|(i, _)| !bad.contains(i))
            .map(|(_, r)| r.clone())
            .collect();
        let mut inner = if kept.is_empty() {
            Vec::new().into_iter()
        } else {
            self.partial_encoded(calls, &kept).await?.into_iter()
        };
        Ok((0..records.len())
            .map(|i| {
                if bad.contains(&i) {
                    Err(FaucetError::Sink(format!(
                        "clickhouse: record {i} carries only columns the table computes \
                         (MATERIALIZED / ALIAS), so nothing of it can be inserted"
                    )))
                } else {
                    inner.next().unwrap_or_else(|| {
                        Err(FaucetError::Sink(
                            "clickhouse: a row had no outcome".to_string(),
                        ))
                    })
                }
            })
            .collect())
    }

    /// The per-row write of `records` with no generated-only record in them.
    async fn partial_encoded(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
        let encoded = self.encode_nested(records).await?;
        let records: &[Value] = &encoded;
        if self.config.staging.is_some() {
            self.write_page(calls, records).await?;
            return Ok(records.iter().map(|_| Ok(())).collect());
        }
        match self.commit_page(calls, records).await {
            Ok(()) => Ok(records.iter().map(|_| Ok(())).collect()),
            Err((_, e)) if clickhouse_fate(&e) == faucet_core::io::OutcomeFate::Unknown => {
                // The INSERT may have been applied (a read timeout or a reset
                // after the body was sent): the page fails whole and typed, so
                // nothing is dead-lettered or resent and the bookmark stays.
                // Groups an earlier INSERT confirmed are not reported as
                // per-row `Ok`s with the unknown rows as per-row errors: the
                // pipeline dead-letters per-row errors of any type, which would
                // put rows of unknown fate in the DLQ. The page replays whole.
                self.poison(&e);
                Err(outcome_unknown(&e))
            }
            Err((0, e)) => Err(e),
            Err((done, e)) => {
                let message = e.to_string();
                Ok((0..records.len())
                    .map(|i| {
                        if i < done {
                            Ok(())
                        } else {
                            Err(FaucetError::Sink(format!(
                                "clickhouse: insert failed: {message}"
                            )))
                        }
                    })
                    .collect())
            }
        }
    }

    /// Insert records via `INSERT … FORMAT JSONEachRow`.
    ///
    /// When `batch_size > 0` and the page is larger, it is split into
    /// `batch_size`-row chunks, each sent as its own request. `batch_size = 0`
    /// forwards the whole page as a single request.
    async fn write_page(&self, calls: &CallSlot, records: &[Value]) -> Result<usize, FaucetError> {
        if records.is_empty() {
            return Ok(0);
        }
        self.check_poison()?;
        self.ensure_table_ready(calls, records).await?;
        self.ensure_columns(calls, records).await?;
        let encoded = self.encode_nested(records).await?;
        let records: &[Value] = &encoded;

        // Staged bulk load (#528): stage the whole page and let the server pull
        // it — no row body, no `batch_size` re-chunking.
        #[cfg(feature = "staging")]
        if let Some(staging) = &self.config.staging {
            return self.write_batch_staged(calls, records, staging).await;
        }
        #[cfg(not(feature = "staging"))]
        if self.config.staging.is_some() {
            return Err(FaucetError::Config(
                "clickhouse: `staging:` is configured but this build lacks the `staging` \
                 feature — rebuild with `--features staging` (CLI: `sink-clickhouse-staging`)"
                    .into(),
            ));
        }

        // Accumulate across calls and insert once per threshold (#617): one
        // insert per small page creates one MergeTree part per page, which
        // ClickHouse rejects outright once they pile up.
        let group = {
            let mut pending = self.pending.lock().await;
            pending.push_page(records)
        };
        if let Some(rows) = group {
            let keep_end = rows.len() - records.len();
            self.commit_or_restore(calls, rows, keep_end).await?;
        }
        Ok(records.len())
    }
}

#[async_trait]
impl SinkDriver for ClickHouseDriver {
    fn capabilities(&self, derived: faucet_core::Capabilities) -> faucet_core::Capabilities {
        derived
            .to_builder()
            .declared_types(self.config.create_table)
            .build()
    }

    fn set_declared_columns(&self, columns: faucet_core::DeclaredColumns) {
        self.declared.set(columns);
    }

    /// A run that wrote nothing creates the declared table (#955).
    async fn complete_run(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        if self.config.create_table
            && !self.table_ready.load(std::sync::atomic::Ordering::Relaxed)
            && self.declared.for_empty_run().is_some()
        {
            self.ensure_table_ready(calls, &[]).await?;
        }
        Ok(())
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    fn call_context(&self) -> faucet_core::CallContext {
        faucet_core::CallContext::new()
            .without_timeout()
            .without_retry()
    }

    async fn flush(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.flush_pending(calls).await
    }

    async fn write(
        &self,
        calls: &CallSlot,
        rows: &[Value],
        policy: RowPolicy,
    ) -> Result<PageWrite, FaucetError> {
        match policy {
            RowPolicy::PerRow => Ok(PageWrite::from_outcomes(
                self.write_partial(calls, rows).await?,
            )),
            _ => Ok(PageWrite::accepted(self.write_page(calls, rows).await?)),
        }
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(ClickHouseSinkConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "clickhouse"
    }

    /// Staged bulk load is active only when a `staging:` block is configured
    /// and the `staging` feature is compiled in.
    fn staged_load(&self) -> bool {
        cfg!(feature = "staging") && self.config.staging.is_some()
    }

    fn dataset_uri(&self) -> String {
        format!(
            "{}/{}",
            faucet_core::redact_uri_credentials(&self.base_url),
            self.config.table
        )
    }

    /// Non-mutating preflight probe (`connect`): runs `SELECT 1` over the HTTP
    /// interface. Deliberately does **not** touch the target table (no inserts,
    /// no residual rows).
    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &CheckContext,
    ) -> Result<CheckReport, FaucetError> {
        let started = std::time::Instant::now();
        let hint = "check url / host / database / credentials / that the server is reachable";
        let params = query_params(&self.config.connection.database, &[]);
        let req = self
            .client
            .post(&self.base_url)
            .query(&params)
            .body("SELECT 1");
        let req = apply_auth(req, &self.config.connection);
        let calls = calls.get();
        let probe =
            match tokio::time::timeout(ctx.timeout, self.client.call(&calls, "query", req)).await {
                Ok(Ok(resp)) => match check_http_response(resp, DEFAULT_ERROR_BODY_MAX_LEN).await {
                    Ok(_) => Probe::pass("connect", started.elapsed()),
                    Err(e) => Probe::fail_hint("connect", started.elapsed(), e.to_string(), hint),
                },
                Ok(Err(e)) => Probe::fail_hint("connect", started.elapsed(), e.to_string(), hint),
                Err(_) => Probe::fail_hint("connect", started.elapsed(), "timed out", hint),
            };
        Ok(CheckReport::single(probe))
    }
}

#[cfg(all(test, feature = "staging"))]
mod staging_tests {
    use super::*;
    use crate::config::ClickHouseStagingConfig;
    use faucet_core::staging::{StageUploader, StagingLocation};
    use serde_json::json;
    use std::sync::Arc;

    fn staging(location: &str) -> ClickHouseStagingConfig {
        ClickHouseStagingConfig {
            spec: serde_json::from_value(json!({
                "location": location,
                "format": "jsonl",
            }))
            .unwrap(),
            region: Some("us-east-1".into()),
            endpoint: None,
            access_key: Some("AKIA".into()),
            secret_key: Some("secret".into()),
        }
    }

    // Covers the staged upload + URL derivation + INSERT…SELECT FROM s3() build
    // against an in-memory object store (only the network send stays untested).
    #[tokio::test]
    async fn stage_and_build_sql_uploads_and_builds_s3_insert() {
        let sink = ClickHouseSink::new(ClickHouseSinkConfig::new(
            "http://db.example.com:8123",
            "db.events",
        ))
        .unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let loc = StagingLocation::parse("s3://bucket/stage").unwrap();
        let uploader = StageUploader::new(store, loc);
        let cfg = staging("s3://bucket/stage");

        let records = vec![json!({"id": 1}), json!({"id": 2})];
        let types: ColumnTypes = [("id".to_string(), "Int64".to_string())].into();
        let (staged, sql) = sink
            .stage_and_build_sql(&uploader, &records, &cfg, &types)
            .await
            .unwrap();

        assert_eq!(staged.rows, 2);
        // Columns are named on both sides and typed by the destination: no
        // positional `SELECT *`, no inference from the file (R72).
        assert!(sql.starts_with("INSERT INTO \"db\".\"events\" ("), "{sql}");
        assert!(!sql.contains("SELECT *"), "{sql}");
        assert!(sql.contains("Int64"), "{sql}");

        // A page column the table lacks fails before anything is uploaded.
        let e = sink
            .stage_and_build_sql(&uploader, &[json!({"nope": 1})], &cfg, &types)
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("no column `nope`"), "{e}");
        assert!(sql.contains("s3.us-east-1.amazonaws.com"));
        assert!(sql.contains("'AKIA', 'secret'"));
        assert!(sql.contains("'JSONEachRow'"));
    }

    #[test]
    fn supports_staged_load_reflects_config() {
        let mut c = ClickHouseSinkConfig::new("http://h:8123", "t");
        assert!(
            !ClickHouseSink::new(c.clone())
                .unwrap()
                .supports_staged_load()
        );
        c.staging = Some(staging("s3://b/p"));
        assert!(ClickHouseSink::new(c).unwrap().supports_staged_load());
    }
}

/// The typed failure for an insert that may have landed.
pub(crate) fn outcome_unknown(e: &FaucetError) -> FaucetError {
    FaucetError::OutcomeUnknown {
        operation: "clickhouse insert".into(),
        message: e.to_string(),
    }
}

/// Whether a failed ClickHouse request may have been applied: a 4xx refusal is
/// definitive; a lost answer, timeout, 5xx or cancel is not. Pure.
pub(crate) fn clickhouse_fate(e: &FaucetError) -> faucet_core::io::OutcomeFate {
    faucet_core::io::fate_of_http(e)
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;
    use serde_json::json;

    fn sink() -> ClickHouseSink {
        ClickHouseSink::new(ClickHouseSinkConfig::new(
            "http://db.example.com:8123",
            "events",
        ))
        .unwrap()
    }

    #[test]
    fn an_unknown_outcome_poisons_the_accumulator_path() {
        let sink = sink();
        let s = sink.inner.driver();
        assert!(s.check_poison().is_ok());
        s.poison(&FaucetError::Sink("boom".into()));
        // Recorded once: a second report does not replace the first.
        s.poison(&FaucetError::Sink("again".into()));
        let e = s.check_poison().unwrap_err().to_string();
        assert!(e.contains("boom") && !e.contains("again"), "{e}");
        assert!(e.contains("outcome is unknown"), "{e}");
    }

    #[test]
    fn quote_table_quotes_each_segment() {
        assert_eq!(quote_table("events"), "\"events\"");
        assert_eq!(quote_table("analytics.events"), "\"analytics\".\"events\"");
    }

    #[test]
    fn quote_table_escapes_hostile_identifier() {
        let q = quote_table("we\"ird");
        assert_eq!(q, "\"we\\\"ird\"");
        let q = quote_table("x\\\" Int64, y String) ENGINE=Log --");
        assert_eq!(q, "\"x\\\\\\\" Int64, y String) ENGINE=Log --\"");
    }

    #[test]
    fn insert_statement_uses_json_each_row() {
        assert_eq!(
            insert_statement("events"),
            "INSERT INTO \"events\" FORMAT JSONEachRow"
        );
    }

    #[test]
    fn insert_params_without_async_insert() {
        let params = insert_params("analytics", "INSERT INTO x FORMAT JSONEachRow", false, true);
        assert_eq!(params[0], ("database".to_string(), "analytics".to_string()));
        // database, the timestamp parser, the unknown-field guard and the
        // query when async insert is off.
        assert_eq!(params.len(), 4);
        assert_eq!(
            params[1],
            (
                "date_time_input_format".to_string(),
                "best_effort".to_string()
            )
        );
        assert_eq!(
            params[2],
            (
                "input_format_skip_unknown_fields".to_string(),
                "0".to_string()
            )
        );
        assert_eq!(
            params[3],
            (
                "query".to_string(),
                "INSERT INTO x FORMAT JSONEachRow".to_string()
            )
        );
        assert!(!params.iter().any(|(k, _)| k == "async_insert"));
    }

    #[cfg(feature = "staging")]
    #[test]
    fn staged_request_sends_statement_in_body_not_url() {
        let conn = faucet_common_clickhouse::ClickHouseConnection::from_url("http://h:8123");
        let stmt = "INSERT INTO \"t\" SELECT * FROM s3('u', 'AKIA', 'SECRET', 'JSONEachRow')";
        let req = staged_request(&reqwest::Client::new(), "http://h:8123", &conn, stmt)
            .build()
            .unwrap();
        let url = req.url().as_str();
        assert!(!url.contains("SECRET") && !url.contains("query="), "{url}");
        assert!(url.contains("date_time_input_format=best_effort"), "{url}");
        let body = req.body().and_then(|b| b.as_bytes()).unwrap();
        assert_eq!(body, stmt.as_bytes());
    }

    #[test]
    fn nested_values_for_text_columns_become_json_text() {
        assert!(is_text_type("String"));
        assert!(is_text_type("Nullable(String)"));
        assert!(is_text_type("LowCardinality(Nullable(String))"));
        assert!(is_text_type("FixedString(16)"));
        assert!(!is_text_type("Array(String)"));
        assert!(!is_text_type("Nullable(Int64)"));
        let cols: ColumnTypes = [
            ("s".to_string(), "Nullable(String)".to_string()),
            ("a".to_string(), "Array(Int64)".to_string()),
            ("n".to_string(), "Int64".to_string()),
        ]
        .into();
        let recs = vec![
            json!({"s": [], "a": [1, 2], "n": 1}),
            json!({"s": {"k": [1, "x"]}, "n": 2}),
            json!({"s": "plain", "n": 3}),
        ];
        let out = nested_as_text(&recs, &cols).unwrap();
        assert_eq!(out[0], json!({"s": "[]", "a": [1, 2], "n": 1}));
        assert_eq!(out[1], json!({"s": "{\"k\":[1,\"x\"]}", "n": 2}));
        assert_eq!(out[2], recs[2]);
        assert!(nested_as_text(&recs[2..], &cols).is_none());
        assert!(nested_as_text(&[json!({"a": [1]})], &cols).is_none());
    }

    /// C5: a record with only computed columns is found by position, so the
    /// per-row path can fail that row alone.
    #[test]
    fn generated_only_rows_are_found_by_position() {
        let computed: std::collections::HashSet<String> = ["total".to_string()].into();
        let records = vec![
            json!({"id": 1, "total": 2}),
            json!({"total": 5}),
            json!({"id": 3}),
            json!({}),
        ];
        assert_eq!(generated_only_rows(&records, &computed), vec![1]);
        assert!(generated_only_rows(&records, &Default::default()).is_empty());
    }

    /// Decision 22: computed (`MATERIALIZED` / `ALIAS`) columns are found from
    /// `default_kind`, their values are dropped with one warning each, a record
    /// with only such columns is refused, and the column stays a known column.
    #[test]
    fn computed_columns_are_never_written() {
        let body = "{\"name\":\"id\",\"type\":\"Int64\",\"default_kind\":\"\"}\n\
                    {\"name\":\"total\",\"type\":\"Int64\",\"default_kind\":\"MATERIALIZED\"}\n\
                    {\"name\":\"shown\",\"type\":\"String\",\"default_kind\":\"ALIAS\"}\n\
                    {\"name\":\"d\",\"type\":\"String\",\"default_kind\":\"DEFAULT\"}\n\
                    {\"name\":\"e\",\"type\":\"String\",\"default_kind\":\"EPHEMERAL\"}\n";
        let computed = parse_computed(body);
        assert_eq!(
            computed,
            ["total".to_string(), "shown".to_string()].into(),
            "DEFAULT and EPHEMERAL columns can be inserted"
        );
        assert_eq!(
            parse_columns(body).len(),
            5,
            "a computed column is still a known column"
        );
        let records = vec![
            json!({"id": 1, "total": 9, "shown": "x"}),
            json!({"id": 2, "d": "y"}),
        ];
        let mut warned = Vec::new();
        let out = without_computed(&records, &computed, |c| warned.push(c.to_string())).unwrap();
        assert_eq!(out[0], json!({"id": 1}));
        assert_eq!(out[1], json!({"id": 2, "d": "y"}));
        warned.sort();
        assert_eq!(warned, ["shown", "total"]);
        // Nothing computed in the page: borrowed, untouched.
        let plain = vec![json!({"id": 1})];
        assert!(matches!(
            without_computed(&plain, &computed, |_| {}).unwrap(),
            std::borrow::Cow::Borrowed(_)
        ));
        let only = vec![json!({"id": 1}), json!({"total": 5})];
        let err = without_computed(&only, &computed, |_| {})
            .unwrap_err()
            .to_string();
        assert!(err.contains("record 1"), "{err}");
    }

    #[test]
    fn column_helpers() {
        assert_eq!(
            columns_query("db.t"),
            "SELECT name, type, default_kind FROM system.columns WHERE database = 'db' AND table = 't' FORMAT JSONEachRow"
        );
        assert!(columns_query("t").contains("database = currentDatabase() AND table = 't'"));
        let cols = parse_columns("{\"name\":\"id\",\"type\":\"Int64\"}\nnot json\n{\"x\":1}\n");
        assert_eq!(cols, [("id".to_string(), "Int64".to_string())].into());
        let recs = vec![json!({"id": 1, "b": true}), json!({"b": false}), json!(1)];
        assert_eq!(missing_fields(&recs, &cols), vec!["b"]);
        let planned = faucet_core::plan_columns(&recs[..1]).unwrap();
        let b = planned.iter().find(|c| c.name == "b").unwrap();
        assert_eq!(
            add_column_sql("db.t", b),
            "ALTER TABLE \"db\".\"t\" ADD COLUMN IF NOT EXISTS \"b\" Nullable(Bool)"
        );
    }

    #[test]
    fn insert_params_with_async_insert_and_wait() {
        let params = insert_params("db", "INSERT INTO x FORMAT JSONEachRow", true, true);
        assert!(params.contains(&("async_insert".to_string(), "1".to_string())));
        assert!(params.contains(&("wait_for_async_insert".to_string(), "1".to_string())));
    }

    #[test]
    fn insert_params_async_insert_no_wait() {
        let params = insert_params("db", "INSERT INTO x FORMAT JSONEachRow", true, false);
        assert!(params.contains(&("wait_for_async_insert".to_string(), "0".to_string())));
    }

    #[test]
    fn build_body_produces_ndjson() {
        // The body builder is shared with the source's decoder; assert the
        // exact wire bytes the sink would POST.
        let page = vec![json!({"id": 1}), json!({"id": 2})];
        assert_eq!(
            build_json_each_row(&page).unwrap(),
            "{\"id\":1}\n{\"id\":2}\n"
        );
    }

    #[test]
    fn dataset_uri_combines_base_url_and_table() {
        assert_eq!(sink().dataset_uri(), "http://db.example.com:8123/events");
    }

    #[test]
    fn connector_name_is_clickhouse() {
        assert_eq!(sink().connector_name(), "clickhouse");
    }

    #[tokio::test]
    async fn an_oversized_response_body_is_a_typed_error() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_string("x".repeat(4096)))
            .mount(&server)
            .await;
        let mut driver =
            ClickHouseDriver::new(ClickHouseSinkConfig::new(server.uri(), "events")).unwrap();
        driver.client = faucet_core::http::Client::builder()
            .max_response_bytes(Some(1024))
            .build()
            .unwrap();
        let calls = CallSlot::new(faucet_core::CallContext::new());
        let err = driver.query_text(&calls, "SELECT 1").await.unwrap_err();
        let FaucetError::Custom(inner) = &err else {
            panic!("{err:?}");
        };
        assert!(
            inner
                .downcast_ref::<faucet_core::http::ResponseTooLarge>()
                .is_some()
        );
    }

    #[test]
    fn config_schema_is_object() {
        assert_eq!(sink().config_schema()["type"], "object");
    }

    #[test]
    fn append_is_the_only_write_mode() {
        // ClickHouse upsert is engine-dependent (ReplacingMergeTree) and is not
        // emulated by the sink — see the crate README.
        assert_eq!(
            sink().supported_write_modes(),
            &[faucet_core::WriteMode::Append]
        );
    }

    #[test]
    fn new_rejects_invalid_config() {
        assert!(ClickHouseSink::new(ClickHouseSinkConfig::new("http://h:8123", "")).is_err());
    }

    #[tokio::test]
    async fn write_batch_empty_is_noop() {
        assert_eq!(sink().write_batch(&[]).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn check_fails_against_unreachable_server() {
        let sink =
            ClickHouseSink::new(ClickHouseSinkConfig::new("http://127.0.0.1:1", "t")).unwrap();
        let ctx = CheckContext {
            timeout: std::time::Duration::from_secs(2),
        };
        let report = sink.check(&ctx).await.unwrap();
        assert!(matches!(
            report.probes[0].status,
            faucet_core::check::ProbeStatus::Fail { .. }
        ));
    }

    #[test]
    fn create_table_sql_makes_every_column_nullable() {
        // ClickHouse rejects a null into a non-nullable column, so a type
        // inferred from a page that happened to have no nulls would fail the
        // first page that omits a field (#580).
        let cols = faucet_core::plan_columns(&[serde_json::json!({
            "id": 1, "name": "a", "amount": 1.5, "ok": true, "meta": {"k": 1}
        })])
        .expect("a plan");
        let sql = build_create_table_sql("analytics.events", &cols);
        assert!(sql.contains(r#""id" Nullable(Int64)"#), "{sql}");
        assert!(sql.contains(r#""name" Nullable(String)"#), "{sql}");
        assert!(sql.contains(r#""amount" Nullable(Float64)"#), "{sql}");
        assert!(sql.contains(r#""ok" Nullable(Bool)"#), "{sql}");
        assert!(sql.contains(r#""meta" Nullable(String)"#), "{sql}");
        assert!(sql.contains("IF NOT EXISTS"), "{sql}");
        // Each dotted segment is quoted separately, like every other
        // statement this sink builds.
        assert!(sql.contains(r#""analytics"."events""#), "{sql}");
    }

    #[test]
    fn create_table_sql_uses_a_neutral_sort_key() {
        // faucet has no basis to pick a sort key, and guessing wrong bakes a
        // bad primary index into the table an operator then has to migrate.
        let cols = faucet_core::plan_columns(&[serde_json::json!({ "id": 1 })]).expect("plan");
        let sql = build_create_table_sql("t", &cols);
        assert!(sql.contains("ENGINE = MergeTree ORDER BY tuple()"), "{sql}");
    }

    #[test]
    fn create_table_defaults_on() {
        let cfg = ClickHouseSinkConfig::new("http://localhost:8123", "t");
        assert!(cfg.create_table);
        assert!(!cfg.with_create_table(false).create_table);
    }

    #[test]
    fn groups_split_by_estimated_bytes_and_a_large_row_ships_alone() {
        let row = |n: usize| json!({"v": "x".repeat(n)});
        let rows = vec![row(10), row(10), row(10), row(500), row(10)];
        let one = faucet_core::usage::estimate_json_bytes(&rows[0]) as usize;
        assert_eq!(chunk_lens_by_bytes(&rows, usize::MAX), vec![5]);
        assert_eq!(chunk_lens_by_bytes(&rows, one * 2), vec![2, 1, 1, 1]);
        assert_eq!(chunk_lens_by_bytes(&[], 10), Vec::<usize>::new());
        assert_eq!(chunk_lens_by_bytes(&rows[3..4], 1), vec![1]);
    }
}
