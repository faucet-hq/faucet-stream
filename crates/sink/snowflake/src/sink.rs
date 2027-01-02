//! Snowflake SQL REST API sink.

use crate::config::SnowflakeSinkConfig;
use crate::idempotent;
use async_trait::async_trait;
use faucet_common_snowflake::{
    CancelOnDrop, SnowflakeAuth, authorization_header, cancel_statement, credential_to_auth,
    snowflake_token_type,
};
use faucet_core::driver::{CommitTokenDriver, DriverSink, PageWrite, RowPolicy, SinkDriver};
use faucet_core::util::quote_ident;
use faucet_core::{AuthSpec, CallSlot, FaucetError, SharedAuthProvider, WriteReport};
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::OnceCell;

/// A sink that writes JSON records to a Snowflake table using the
/// SQL REST API.
///
/// Built on the family-neutral sink driver (RFC 0014): `SnowflakeDriver`
/// holds the statement paths and [`DriverSink`] serves the plain, reported,
/// per-row and exactly-once writes from them.
pub struct SnowflakeSink {
    inner: DriverSink<SnowflakeDriver>,
}

/// The Snowflake I/O primitives the sink runs on.
pub(crate) struct SnowflakeDriver {
    /// Whether the target has been confirmed present for this sink instance
    /// (#580). One check per run, not per page.
    table_ready: std::sync::atomic::AtomicBool,
    /// The source's declared columns (#955).
    declared: faucet_core::DeclaredSlot,
    /// The target's columns, loaded once (`None` until then).
    columns: std::sync::Mutex<Option<Arc<TableColumns>>>,
    /// Records accumulated across `write_batch` calls (#617). Without this,
    /// each small page was its own warehouse query.
    pending: tokio::sync::Mutex<faucet_core::PageAccumulator>,
    /// Arrow batches held for one Parquet file and one `COPY INTO` when
    /// `commit_rows` / `commit_bytes` is set (WAREHOUSE-L9); unused (and empty)
    /// otherwise, so the default keeps one batch in memory.
    #[cfg(feature = "arrow")]
    columnar_pending: tokio::sync::Mutex<ColumnarGroup>,
    /// Set once a statement's outcome is unknown (see `commit_or_restore`).
    poisoned: std::sync::OnceLock<String>,
    config: SnowflakeSinkConfig,
    client: Client,
    /// Optional explicit endpoint override. When `None`, the URL is derived
    /// from `config.account`. Used by tests to point the sink at a mock
    /// server, and useful for proxies / private-link deployments.
    endpoint: Option<String>,
    /// Optional shared auth provider. When set, takes precedence over inline
    /// auth; the provider yields a `Bearer` or `Token` credential mapped onto
    /// [`SnowflakeAuth::OAuth`]. Set via [`SnowflakeSink::with_auth_provider`].
    auth_provider: Option<SharedAuthProvider>,
    /// One-shot guard so the exactly-once watermark table's
    /// `CREATE TABLE IF NOT EXISTS` DDL runs at most once per sink instance
    /// (Snowflake DDL auto-commits, so it must be its own request, outside
    /// the data transaction). A failed attempt leaves the cell empty and is
    /// retried on the next call.
    commit_table_ready: OnceCell<()>,
    /// Lazily-resolved external-stage upload store for the Arrow columnar
    /// bulk-load path (#381). Built once from `config.bulk_load` on the first
    /// columnar write and reused for every subsequent staged file.
    #[cfg(feature = "arrow")]
    bulk_store: OnceCell<crate::bulk::BulkStore>,
}

/// Largest serialized page payload bound or inlined in one INSERT. Snowflake
/// caps a single text value at 16 MB by default; half leaves room for
/// escaping.
pub const MAX_PAYLOAD_BYTES: usize = 8 * 1024 * 1024;

/// Snowflake's recommended ceiling for one request's SQL text, literals
/// included. A larger statement is truncated in query history (so it cannot
/// be retried from there) and some deployments reject it with HTTP 413.
pub const RECOMMENDED_STATEMENT_BYTES: usize = 1024 * 1024;

/// Warn when an inlined multi-statement request exceeds
/// [`RECOMMENDED_STATEMENT_BYTES`]; returns whether it did (#862 M-063).
fn warn_if_oversized_statement(sql: &str) -> bool {
    if sql.len() <= RECOMMENDED_STATEMENT_BYTES {
        return false;
    }
    tracing::warn!(
        bytes = sql.len(),
        limit = RECOMMENDED_STATEMENT_BYTES,
        "snowflake: an inlined transaction exceeds Snowflake's 1 MB recommended statement size; \
         lower the source's batch_size if the request is rejected"
    );
    true
}

/// What the sink knows about the target's columns.
#[derive(Debug, Default)]
struct TableColumns {
    /// The ASCII-folded spelling of each column (built on first use, rebuilt
    /// after a column is added), so a page does not re-index the table.
    index: std::sync::OnceLock<std::collections::HashMap<String, Vec<String>>>,
    /// `false` when the table could not be described (absent or not
    /// visible); no column checks apply then.
    known: bool,
    names: std::collections::HashSet<String>,
    /// `TIMESTAMP_NTZ` columns: offset-bearing values are converted to UTC
    /// before they land, since Snowflake's cast would drop the offset.
    ntz: std::collections::HashSet<String>,
}

impl Clone for TableColumns {
    fn clone(&self) -> Self {
        Self {
            index: std::sync::OnceLock::new(),
            known: self.known,
            names: self.names.clone(),
            ntz: self.ntz.clone(),
        }
    }
}

impl TableColumns {
    /// Columns by their ASCII-lower-cased name, each list sorted.
    fn folded(&self) -> &std::collections::HashMap<String, Vec<String>> {
        self.index.get_or_init(|| {
            fold_index(&self.names)
                .into_iter()
                .map(|(k, v)| (k, v.into_iter().cloned().collect()))
                .collect()
        })
    }
}

#[derive(Deserialize)]
struct SnowflakeResponse {
    message: Option<String>,
    #[serde(default)]
    code: Option<String>,
    /// Present on an HTTP 202 (asynchronous execution) response — the
    /// opaque handle used to poll the statement to completion.
    #[serde(rename = "statementHandle", default)]
    statement_handle: Option<String>,
    /// Result rows for a completed query (`[["cell", …], …]`); the SQL REST
    /// API renders every cell as a JSON string (or `null`). Only consumed by
    /// the watermark read.
    #[serde(default)]
    data: Option<Vec<Vec<Value>>>,
    /// The result's column metadata (`rowType[].name`), read to find the
    /// `rows_loaded` column of a `COPY INTO` result.
    #[serde(rename = "resultSetMetaData", default)]
    #[cfg_attr(not(feature = "arrow"), allow(dead_code))]
    result_set_meta_data: Option<Value>,
}

/// Rows a `COPY INTO` result says it loaded: the sum of its `rows_loaded`
/// column (one row per file). A result without that column — Snowflake's
/// `Copy executed with 0 files processed.` — loaded nothing.
#[cfg(feature = "arrow")]
fn copy_rows_loaded(resp: &SnowflakeResponse) -> u64 {
    let names = resp
        .result_set_meta_data
        .as_ref()
        .and_then(|m| m.get("rowType"))
        .and_then(Value::as_array);
    let Some(idx) = names.and_then(|cols| {
        cols.iter().position(|c| {
            c.get("name")
                .and_then(Value::as_str)
                .is_some_and(|n| n.eq_ignore_ascii_case("rows_loaded"))
        })
    }) else {
        return 0;
    };
    resp.data
        .iter()
        .flatten()
        .filter_map(|row| row.get(idx))
        .filter_map(|v| match v {
            Value::String(s) => s.parse::<u64>().ok(),
            Value::Number(n) => n.as_u64(),
            _ => None,
        })
        .sum()
}

/// What a `COPY INTO` result said besides its row count (its `status` and
/// `first_error` cells, or the message), for an error naming the cause.
#[cfg(feature = "arrow")]
fn copy_outcome_text(resp: &SnowflakeResponse) -> String {
    let cells: Vec<String> = resp
        .data
        .iter()
        .flatten()
        .flat_map(|row| row.iter().take(2))
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect();
    if cells.is_empty() {
        resp.message.clone().unwrap_or_default()
    } else {
        cells.join(", ")
    }
}

/// Map a parsed statement response onto a success/error result. Code
/// `090001` is "Statement executed successfully"; any other non-null code
/// is a Snowflake-side error.
/// Whether a failed Snowflake statement may have been applied: a statement the
/// service answered with an error code (rolled back) and a 4xx refusal are
/// definitive; a lost answer, poll failure, 5xx, deadline or cancel is not. Pure.
pub(crate) fn snowflake_fate(e: &FaucetError) -> faucet_core::io::OutcomeFate {
    use faucet_core::io::OutcomeFate;
    match e {
        FaucetError::Sink(m) if m.starts_with("Snowflake error ") => OutcomeFate::NotApplied,
        // "Snowflake SQL API returned HTTP 400 Bad Request: ..." (the SQL API
        // refused the request: 4xx other than 408 / 429).
        FaucetError::Sink(m) => match m
            .strip_prefix("Snowflake SQL API returned HTTP ")
            .and_then(|r| r.get(..3))
            .and_then(|code| code.parse::<u16>().ok())
        {
            Some(c) if (400..500).contains(&c) && !matches!(c, 408 | 429) => {
                OutcomeFate::NotApplied
            }
            _ => OutcomeFate::Unknown,
        },
        other => faucet_core::io::fate_of_http(other),
    }
}

fn check_statement_code(sf_resp: &SnowflakeResponse) -> Result<(), FaucetError> {
    if let Some(code) = &sf_resp.code
        && code != "090001"
    {
        return Err(FaucetError::Sink(format!(
            "Snowflake error {}: {}",
            code,
            sf_resp.message.clone().unwrap_or_default()
        )));
    }
    Ok(())
}

impl SnowflakeDriver {
    /// Commit one accumulated group as a single warehouse operation (#617).
    ///
    /// `batch_size` still bounds the size of an individual REST request, so a
    /// very large group is split into requests near Snowflake's documented
    /// sweet spot — but the *group* is what accumulation controls, and a small
    /// source page no longer forces its own query.
    /// On failure, also returns how many leading rows did land.
    async fn commit_group(
        &self,
        calls: &CallSlot,
        rows: &[Value],
    ) -> Result<(), (usize, FaucetError)> {
        let chunk = if self.config.batch_size == 0 {
            rows.len().max(1)
        } else {
            self.config.batch_size
        };
        let mut done = 0;
        for slice in rows.chunks(chunk) {
            // The slice takes the table's column spelling once; each payload
            // chunk is then serialized exactly once, as it is cut.
            let slice = self.normalize_records(slice).map_err(|e| (done, e))?;
            let slice: &[Value] = &slice;
            let mut chunker = PayloadChunker::new(slice, MAX_PAYLOAD_BYTES);
            let first = chunker.next_chunk().map_err(|e| (done, e))?;
            let Some((first_range, first_payload)) = first else {
                continue;
            };
            if self.config.batch_size == 0 && first_range.end < slice.len() {
                // `batch_size: 0` promises one atomic statement per group; a
                // group too large for one bind goes as one transaction.
                let mut inserts = Vec::new();
                let mut next = Some((first_range, first_payload));
                while let Some((range, payload)) = next {
                    let sql = self
                        .insert_from(&slice[range], &idempotent::sql_string_literal(&payload))
                        .map_err(|e| (done, e))?;
                    inserts.push(sql);
                    next = chunker.next_chunk().map_err(|e| (done, e))?;
                }
                let sql = format!("BEGIN;\n{};\nCOMMIT;", inserts.join(";\n"));
                warn_if_oversized_statement(&sql);
                let parameters =
                    json!({ "MULTI_STATEMENT_COUNT": (inserts.len() + 2).to_string() });
                self.execute_statement(calls, &sql, None, Some(parameters))
                    .await
                    .map_err(|e| (done, e))?;
                done += slice.len();
                continue;
            }
            let mut next = Some((first_range, first_payload));
            while let Some((range, payload)) = next {
                let part = &slice[range];
                let sql = self.insert_from(part, "?").map_err(|e| (done, e))?;
                let bindings = json!({ "1": { "type": "TEXT", "value": payload } });
                self.execute_sql(calls, &sql, Some(bindings))
                    .await
                    .map_err(|e| (done, e))?;
                done += part.len();
                next = chunker.next_chunk().map_err(|e| (done, e))?;
            }
        }
        Ok(())
    }

    /// Record that an earlier statement's outcome is unknown (once per sink).
    fn poison(&self, e: &FaucetError) {
        if self.poisoned.set(e.to_string()).is_ok() {
            tracing::warn!(error = %e, "snowflake: a statement's outcome is unknown; its rows were not retried so they cannot be duplicated");
            faucet_core::io::record_unknown_outcome("snowflake");
        }
    }

    /// Fail fast after an unknown outcome (the accumulator path only).
    fn check_poison(&self) -> Result<(), FaucetError> {
        match self.poisoned.get() {
            Some(e) => Err(FaucetError::Sink(format!(
                "snowflake: an earlier statement's outcome is unknown ({e}); its rows were not \
                 retried so they cannot be duplicated; check the destination"
            ))),
            None => Ok(()),
        }
    }

    /// Commit a group the accumulator handed out; on failure put back the
    /// uncommitted rows of earlier pages (`rows[..keep_end]`), so a retried
    /// write or `flush` commits them instead of dropping them (SQL-04).
    async fn commit_or_restore(
        &self,
        calls: &CallSlot,
        rows: Vec<Value>,
        keep_end: usize,
    ) -> Result<(), FaucetError> {
        if let Err((done, e)) = self.commit_group(calls, &rows).await {
            // A failure that may have been applied (a lost answer, a poll
            // failure, a deadline) must not put its rows back: the unwind
            // flush would commit them a second time. They are left to the next
            // run (the bookmark never advanced) and the sink refuses further
            // accumulator writes, so nothing is silently re-sent or dropped.
            if snowflake_fate(&e) == faucet_core::io::OutcomeFate::Unknown {
                self.poison(&e);
                return Err(e);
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
    ///
    /// Snowflake DDL auto-commits, so the `CREATE TABLE IF NOT EXISTS` is its
    /// own request — the same rule the watermark table already follows.
    async fn ensure_table_ready(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<(), FaucetError> {
        use std::sync::atomic::Ordering;
        if self.table_ready.load(Ordering::Relaxed) || !self.config.create_table {
            // With `create_table: false` there is nothing to do here: the
            // INSERT itself reports a missing table, and what this branch
            // guarantees is that faucet does not create one unasked.
            self.table_ready.store(true, Ordering::Relaxed);
            return Ok(());
        }
        // A page with nothing inferable leaves the table uncreated so the next
        // page can try, rather than emitting a zero-column CREATE.
        let declared = self.declared.get();
        let fits = |t: &faucet_core::LogicalType, v: &Value| {
            faucet_common_sql::SqlDialect::declared_fits(
                &faucet_common_sql::dialects::Snowflake,
                t,
                v,
            )
        };
        let Some(columns) =
            faucet_core::plan_columns_declared_with(records, declared.as_ref(), &fits)
        else {
            return Ok(());
        };
        let sql = build_create_table_sql(
            &self.config.database,
            &self.config.schema,
            &self.config.table,
            &columns,
        );
        self.execute_sql(calls, &sql, None).await?;
        self.table_ready.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Load the target's columns once, then make every field of `records`
    /// a column: with `create_table` a missing one is added as a nullable
    /// `STRING`; without it the write fails naming the fields, before any row
    /// of the page is buffered.
    async fn ensure_columns(&self, calls: &CallSlot, records: &[Value]) -> Result<(), FaucetError> {
        let loaded = self.columns.lock().map(|c| c.is_some()).unwrap_or(false);
        if !loaded {
            let cols = self.describe_table(calls).await?;
            if let Ok(mut slot) = self.columns.lock() {
                slot.get_or_insert(Arc::new(cols));
            }
        }
        let missing = {
            let Ok(slot) = self.columns.lock() else {
                return Ok(());
            };
            match slot.as_ref() {
                Some(cols) if cols.known => {
                    missing_columns_in(records, &cols.names, cols.folded())?
                }
                _ => return Ok(()),
            }
        };
        if missing.is_empty() {
            return Ok(());
        }
        if !self.config.create_table {
            return Err(FaucetError::Sink(format!(
                "snowflake: table {}.{}.{} has no column(s) {} for fields in this page; \
                 add them or set `create_table: true` to let the sink add them",
                self.config.database,
                self.config.schema,
                self.config.table,
                missing.join(", ")
            )));
        }
        for column in &missing {
            let sql = format!(
                "ALTER TABLE {}.{}.{} ADD COLUMN IF NOT EXISTS {} STRING",
                quote_ident(&self.config.database),
                quote_ident(&self.config.schema),
                quote_ident(&self.config.table),
                quote_ident(column)
            );
            self.execute_sql(calls, &sql, None).await?;
            if let Ok(mut slot) = self.columns.lock()
                && let Some(cols) = slot.as_mut()
            {
                // Copy-on-write: a reader holding the old set keeps it.
                let cols = Arc::make_mut(cols);
                cols.names.insert(column.clone());
                // The fold index was built before this column existed.
                cols.index.take();
            }
        }
        Ok(())
    }

    /// Read the target's column names and types from `information_schema`.
    async fn describe_table(&self, calls: &CallSlot) -> Result<TableColumns, FaucetError> {
        let sql = format!(
            "SELECT column_name, data_type FROM {}.information_schema.columns \
             WHERE table_schema = ? AND table_name = ?",
            quote_ident(&self.config.database)
        );
        let bindings = json!({
            "1": { "type": "TEXT", "value": self.config.schema },
            "2": { "type": "TEXT", "value": self.config.table },
        });
        let resp = self
            .execute_statement(calls, &sql, Some(bindings), None)
            .await?;
        Ok(table_columns(resp.data.unwrap_or_default()))
    }

    /// `records` shaped for the target: a field with no exactly-named column
    /// is renamed to the one column whose name matches it ignoring case — a
    /// table created with unquoted identifiers stores `ID`, while most sources
    /// emit `id` (#862 H-11) — and offset-bearing ISO strings in
    /// `TIMESTAMP_NTZ` columns are converted to UTC wall time.
    fn normalize_records<'r>(
        &self,
        records: &'r [Value],
    ) -> Result<std::borrow::Cow<'r, [Value]>, FaucetError> {
        let cols = self
            .columns
            .lock()
            .ok()
            .and_then(|c| c.as_ref().filter(|c| c.known).cloned());
        let Some(cols) = cols.filter(|c| !c.names.is_empty()) else {
            return Ok(std::borrow::Cow::Borrowed(records));
        };
        // Nothing is copied until a record actually needs a rename or a
        // conversion; a page that needs none is returned as it came.
        let mut out: Option<Vec<Value>> = None;
        for (i, r) in records.iter().enumerate() {
            let changed = match r.as_object() {
                Some(obj) => normalize_object(obj, &cols)?.map(Value::Object),
                None => None,
            };
            match (changed, out.as_mut()) {
                (None, None) => {}
                (None, Some(o)) => o.push(r.clone()),
                (Some(v), Some(o)) => o.push(v),
                (Some(v), None) => {
                    let mut o = Vec::with_capacity(records.len());
                    o.extend_from_slice(&records[..i]);
                    o.push(v);
                    out = Some(o);
                }
            }
        }
        Ok(match out {
            Some(o) => std::borrow::Cow::Owned(o),
            None => std::borrow::Cow::Borrowed(records),
        })
    }

    fn new(config: SnowflakeSinkConfig) -> Result<Self, FaucetError> {
        faucet_core::validate_batch_size(config.batch_size)?;
        faucet_common_snowflake::validate_account(&config.account)?;
        // `match_by_column_name` is interpolated into the COPY statement, so it
        // is one of the three values Snowflake defines (any case), never free text.
        let mut config = config;
        if let Some(stage) = config.bulk_load.as_mut() {
            stage.match_by_column_name =
                crate::config::normalize_match_by_column_name(&stage.match_by_column_name)?;
            stage.stage = crate::config::normalize_stage_name(&stage.stage)?;
        }
        // `bulk_load` (Arrow columnar COPY) only functions with the `arrow`
        // feature compiled in — reject a config that requests it otherwise so
        // the failure is loud at load time, not a silent row-path fallback.
        #[cfg(not(feature = "arrow"))]
        if config.bulk_load.is_some() {
            return Err(FaucetError::Config(
                "snowflake `bulk_load` requires a binary built with the `arrow` feature \
                 (e.g. `cargo install faucet-cli --features arrow`)"
                    .into(),
            ));
        }
        Ok(Self {
            table_ready: std::sync::atomic::AtomicBool::new(false),
            declared: faucet_core::DeclaredSlot::new(),
            poisoned: std::sync::OnceLock::new(),
            #[cfg(feature = "arrow")]
            columnar_pending: tokio::sync::Mutex::new(ColumnarGroup::default()),
            pending: tokio::sync::Mutex::new(faucet_core::PageAccumulator::bounded(
                config.commit_rows,
                config.commit_bytes,
            )),
            columns: std::sync::Mutex::new(None),
            config,
            client: faucet_common_snowflake::http_client_for_writes()?,
            endpoint: None,
            auth_provider: None,
            commit_table_ready: OnceCell::new(),
            #[cfg(feature = "arrow")]
            bulk_store: OnceCell::new(),
        })
    }

    /// Build the SQL REST API endpoint URL.
    fn api_url(&self) -> String {
        if let Some(endpoint) = &self.endpoint {
            return endpoint.clone();
        }
        format!(
            "https://{}.snowflakecomputing.com/api/v2/statements",
            self.config.account
        )
    }

    /// Resolve the effective [`SnowflakeAuth`] for this request.
    ///
    /// Resolution order:
    /// 1. If a shared provider is attached, call it and map the credential.
    /// 2. Otherwise, use the inline auth from the config.
    /// 3. If the config holds an unresolved `Reference` with no provider,
    ///    return [`FaucetError::Auth`].
    async fn resolve_auth(&self) -> Result<SnowflakeAuth, FaucetError> {
        if let Some(p) = &self.auth_provider {
            return credential_to_auth(p.credential().await?);
        }
        match &self.config.auth {
            AuthSpec::Inline(a) => Ok(a.clone()),
            AuthSpec::Reference(r) => Err(FaucetError::Auth(format!(
                "auth references provider '{}' but no provider was supplied",
                r.name
            ))),
        }
    }

    /// Get the authorization header value.
    async fn auth_header(&self) -> Result<(String, &'static str), FaucetError> {
        let effective = self.resolve_auth().await?;
        let header = authorization_header(&effective, &self.config.account)?;
        let token_type = snowflake_token_type(&effective);
        Ok((header, token_type))
    }

    /// Execute a SQL statement via the REST API, optionally with positional
    /// bindings (`{"1": {"type": "TEXT", "value": ...}}`). Convenience
    /// wrapper over [`Self::execute_statement`] for callers that don't need
    /// the parsed response.
    async fn execute_sql(
        &self,
        calls: &CallSlot,
        sql: &str,
        bindings: Option<Value>,
    ) -> Result<(), FaucetError> {
        self.execute_statement(calls, sql, bindings, None)
            .await
            .map(|_| ())
    }

    /// Execute a SQL statement via the REST API and return the parsed final
    /// response (after polling to completion if Snowflake answered 202).
    ///
    /// `bindings` are positional (`{"1": {"type": "TEXT", "value": ...}}`);
    /// `parameters` is the optional session-parameters object merged into the
    /// request body (used by the exactly-once path to set
    /// `MULTI_STATEMENT_COUNT` for a multi-statement transaction).
    async fn execute_statement(
        &self,
        calls: &CallSlot,
        sql: &str,
        bindings: Option<Value>,
        parameters: Option<Value>,
    ) -> Result<SnowflakeResponse, FaucetError> {
        let url = self.api_url();
        let (auth, token_type) = self.auth_header().await?;

        let mut body = json!({
            "statement": sql,
            "timeout": self.config.statement_timeout.as_secs(),
            "database": self.config.database,
            "schema": self.config.schema,
            "warehouse": self.config.warehouse,
        });
        if let Some(role) = &self.config.role {
            body["role"] = json!(role);
        }
        if let Some(bindings) = bindings {
            body["bindings"] = bindings;
        }
        if let Some(parameters) = parameters {
            body["parameters"] = parameters;
        }

        let resp = calls
            .call("submit", || async {
                Ok(self
                    .client
                    .post(&url)
                    .header("Authorization", &auth)
                    .header("Content-Type", "application/json")
                    .header("Accept", "application/json")
                    .header("X-Snowflake-Authorization-Token-Type", token_type)
                    .json(&body)
                    .send()
                    .await)
            })
            .await?
            .map_err(|e| FaucetError::Sink(format!("Snowflake request failed: {e}")))?;
        // A redirect may have turned the statement POST into a GET whose 2xx
        // says nothing about the statement.
        faucet_core::http::refuse_followed_redirect(&url, &resp)?;

        let status = resp.status();
        if status.as_u16() == 401
            && let Ok(effective) = self.resolve_auth().await
        {
            // A rejected token is not reused: the next request signs a fresh one.
            faucet_common_snowflake::invalidate_authorization(&effective, &self.config.account);
        }
        if !status.is_success() {
            let body_text = faucet_core::http::bounded_error_text(
                resp,
                faucet_core::util::DEFAULT_ERROR_BODY_MAX_LEN,
            )
            .await;
            return Err(FaucetError::Sink(format!(
                "Snowflake SQL API returned HTTP {status}: {body_text}"
            )));
        }

        // HTTP 202 means Snowflake *accepted* the statement but has not yet
        // executed it. Treating that as success would report rows as written
        // before they are actually committed. Poll the returned handle until
        // the statement completes (#78/#17).
        let is_async = status.as_u16() == 202;

        let sf_resp: SnowflakeResponse = faucet_core::http::read_json_limited(
            resp,
            Some(faucet_core::http::DEFAULT_MAX_RESPONSE_BYTES),
        )
        .await
        .map_err(|e| FaucetError::Sink(format!("failed to parse Snowflake response: {e}")))?;

        if is_async {
            let handle = sf_resp.statement_handle.ok_or_else(|| {
                FaucetError::Sink(
                    "Snowflake returned HTTP 202 without a statementHandle to poll".into(),
                )
            })?;
            return self.poll_until_complete(calls, &handle).await;
        }

        check_statement_code(&sf_resp)?;
        Ok(sf_resp)
    }

    /// Poll `GET /api/v2/statements/{handle}` until the statement finishes
    /// executing (HTTP 200 + code `090001`), bounded by `poll_timeout`.
    /// Returns the final parsed response (which carries the result `data`
    /// for a completed query).
    async fn poll_until_complete(
        &self,
        calls: &CallSlot,
        handle: &str,
    ) -> Result<SnowflakeResponse, FaucetError> {
        let url = format!("{}/{}", self.api_url(), handle);
        let poll_timeout = self.config.poll_timeout;
        let started = std::time::Instant::now();
        let mut guard = CancelOnDrop::new(self.client.clone(), self.api_url(), handle);
        // Consecutive transient poll failures; the poll is a read, so a blip
        // of the status endpoint is retried rather than cancelling the
        // running statement.
        let mut transient = 0u32;
        loop {
            // Re-resolve auth every iteration: a long-running async statement can
            // outlive a short-lived OAuth token, so we re-ask the (single-flight,
            // cached) provider for a current token rather than reusing the one
            // minted at submit time — otherwise the poll 401s mid-run after a
            // rotation (#146).
            let (auth, token_type) = self.auth_header().await?;
            guard.set_auth(auth.clone(), token_type);
            let resp = calls
                .call("poll", || async {
                    Ok(self
                        .client
                        .get(&url)
                        .header("Authorization", &auth)
                        .header("Accept", "application/json")
                        .header("X-Snowflake-Authorization-Token-Type", token_type)
                        .send()
                        .await)
                })
                .await?;
            let resp = match resp {
                Ok(resp) if !transient_poll_status(resp.status()) => resp,
                failed => {
                    let reason = match failed {
                        Ok(resp) => format!("HTTP {}", resp.status()),
                        Err(e) => e.to_string(),
                    };
                    transient += 1;
                    let out_of_time = !poll_timeout.is_zero() && started.elapsed() >= poll_timeout;
                    if transient > MAX_TRANSIENT_POLLS || out_of_time {
                        return Err(FaucetError::Sink(format!(
                            "Snowflake poll request failed {transient} time(s) in a row: {reason}"
                        )));
                    }
                    tracing::warn!(
                        handle,
                        attempt = transient,
                        reason = %reason,
                        "Snowflake poll failed transiently; retrying"
                    );
                    calls.wait(poll_backoff(transient)).await?;
                    continue;
                }
            };
            transient = 0;

            let status = resp.status();
            if status.as_u16() == 202 {
                // `poll_timeout == 0` disables the cap (poll forever).
                if !poll_timeout.is_zero() && started.elapsed() >= poll_timeout {
                    // An abandoned INSERT could still commit after the run
                    // failed and duplicate on retry: cancel it.
                    guard.disarm();
                    cancel_statement(&self.client, &self.api_url(), handle, &auth, token_type)
                        .await;
                    return Err(FaucetError::Sink(format!(
                        "Snowflake statement '{handle}' did not finish within poll_timeout ({}s); still HTTP 202",
                        poll_timeout.as_secs()
                    )));
                }
                calls.wait(std::time::Duration::from_millis(500)).await?;
                continue;
            }
            if !status.is_success() {
                let body_text = faucet_core::http::bounded_error_text(
                    resp,
                    faucet_core::util::DEFAULT_ERROR_BODY_MAX_LEN,
                )
                .await;
                return Err(FaucetError::Sink(format!(
                    "Snowflake poll returned HTTP {status}: {body_text}"
                )));
            }
            guard.disarm();
            let sf_resp: SnowflakeResponse = faucet_core::http::read_json_limited(
                resp,
                Some(faucet_core::http::DEFAULT_MAX_RESPONSE_BYTES),
            )
            .await
            .map_err(|e| {
                FaucetError::Sink(format!("failed to parse Snowflake poll response: {e}"))
            })?;
            check_statement_code(&sf_resp)?;
            return Ok(sf_resp);
        }
    }

    /// Create the exactly-once commit-token watermark table if it does not
    /// exist — at most once per sink instance.
    ///
    /// Snowflake DDL auto-commits, so the `CREATE TABLE IF NOT EXISTS` must
    /// be its own request, submitted before (never inside) the data
    /// transaction. On failure the guard cell stays empty, so the next call
    /// retries the DDL instead of proceeding against a possibly-missing
    /// table.
    async fn ensure_commit_table(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.commit_table_ready
            .get_or_try_init(|| async {
                let sql = idempotent::build_create_commit_table(
                    &self.config.database,
                    &self.config.schema,
                );
                self.execute_sql(calls, &sql, None).await
            })
            .await
            .map(|_| ())
    }

    /// Compute the column set for an INSERT chunk as the **union of keys across
    /// all records**, in first-seen order (stable, deterministic).
    ///
    /// All rows in one INSERT share a single column list, so a key that appears
    /// only in a later record must still become a column — otherwise that
    /// record's value for it is silently dropped (data-loss bug F16, audit
    /// #264). Records missing a union column project to SQL `NULL` for that
    /// column. Every record must be a JSON object; a chunk whose records carry
    /// no fields at all is rejected.
    fn column_union(records: &[Value]) -> Result<Vec<String>, FaucetError> {
        let mut columns: Vec<String> = Vec::new();
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        for record in records {
            let obj = record.as_object().ok_or_else(|| {
                FaucetError::Sink("Snowflake sink requires JSON object records".into())
            })?;
            for key in obj.keys() {
                if seen.insert(key.clone()) {
                    columns.push(key.clone());
                }
            }
        }
        if columns.is_empty() {
            return Err(FaucetError::Sink(
                "Snowflake sink: records have no fields to insert".into(),
            ));
        }
        Ok(columns)
    }

    /// Build an INSERT statement plus the JSON payload to bind to its single
    /// `PARSE_JSON(?)` parameter.
    ///
    /// The record array travels as one bound `TEXT` parameter to
    /// `PARSE_JSON(?)`, never interpolated into a SQL string literal:
    /// interpolation was a SQL-injection vector and corrupted any value
    /// containing an apostrophe (#78/#5). `FLATTEN` then yields one row per
    /// array element, and each record field is projected into its matching
    /// column.
    ///
    /// The projection is **per-column** — `value:"col"::string` for each key —
    /// not `SELECT *`. `SELECT *` over `FLATTEN` returns FLATTEN's fixed
    /// `SEQ, KEY, PATH, INDEX, VALUE, THIS` metadata columns, so the previous
    /// statement inserted that metadata instead of the record's fields and was
    /// non-functional for any normal table (audit #146 C2). The `::string` cast
    /// strips the VARIANT's JSON quotes and lets Snowflake coerce the scalar
    /// into the destination column's type on `INSERT` (text → number / boolean
    /// / timestamp, etc.). The column set is the **union of keys across every
    /// record in the chunk** (first-seen order), so a key present only in a
    /// later record is never silently dropped (data-loss bug F16, audit #264);
    /// a key missing from a given record projects to SQL `NULL` for that row
    /// (the FLATTEN `value:"k"` path yields `NULL` when `k` is absent).
    ///
    /// Both the column identifiers and the JSON path keys are escaped via
    /// [`quote_ident`] (double-quote doubling), so record keys cannot inject
    /// SQL. Returns `(sql, json_payload)`.
    ///
    /// Note: a record key whose target column is semi-structured (`VARIANT` /
    /// `OBJECT` / `ARRAY`) is stringified by the `::string` cast rather than
    /// stored as structured JSON; this sink maps records to scalar columns.
    #[cfg(test)]
    fn build_insert(&self, records: &[Value]) -> Result<(String, String), FaucetError> {
        let records = self.normalize_records(records)?;
        let sql = self.insert_from(&records, "?")?;
        Ok((sql, payload_json(&records)?))
    }

    /// `INSERT … SELECT … FROM TABLE(FLATTEN(input => PARSE_JSON(<input>)))`.
    fn insert_from(&self, records: &[Value], input: &str) -> Result<String, FaucetError> {
        let columns = Self::column_union(records)?;

        // `quote_ident` produces a `"`-escaped quoted identifier, which is also
        // the correct (injection-safe) form for a FLATTEN path key: `value:"k"`.
        let col_list = columns
            .iter()
            .map(|c| quote_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let projection = columns
            .iter()
            .map(|c| format!("value:{}::string", quote_ident(c)))
            .collect::<Vec<_>>()
            .join(", ");

        Ok(format!(
            "INSERT INTO {}.{}.{} ({}) SELECT {} FROM TABLE(FLATTEN(input => PARSE_JSON({input})))",
            quote_ident(&self.config.database),
            quote_ident(&self.config.schema),
            quote_ident(&self.config.table),
            col_list,
            projection,
        ))
    }
}

/// `obj` with its fields renamed to the table's spelling and offset-bearing
/// `TIMESTAMP_NTZ` values converted; `None` when nothing changes (so the
/// record is not copied).
fn normalize_object(
    obj: &serde_json::Map<String, Value>,
    cols: &TableColumns,
) -> Result<Option<serde_json::Map<String, Value>>, FaucetError> {
    let index = cols.folded();
    let mut out: Option<serde_json::Map<String, Value>> = None;
    for (n, (key, value)) in obj.iter().enumerate() {
        let column = match resolve_in(key, &cols.names, index) {
            ColumnMatch::Folded(column) => Some(column),
            _ => None,
        };
        let target = column.as_deref().unwrap_or(key);
        let converted = match value {
            Value::String(s) if cols.ntz.contains(target) => utc_wall_time(s).map(Value::String),
            _ => None,
        };
        if column.is_none() && converted.is_none() && out.is_none() {
            continue;
        }
        let map = out.get_or_insert_with(|| {
            let mut m = serde_json::Map::with_capacity(obj.len());
            for (k, v) in obj.iter().take(n) {
                m.insert(k.clone(), v.clone());
            }
            m
        });
        let name = column.unwrap_or_else(|| key.clone());
        if map.contains_key(&name) {
            return Err(FaucetError::Sink(format!(
                "snowflake: a record has two fields that both map to column \
                 {name} (names differ only in case)"
            )));
        }
        map.insert(name, converted.unwrap_or_else(|| value.clone()));
    }
    Ok(out)
}

#[cfg(test)]
/// The bytes `row` adds to a payload: its serialized JSON (escapes included)
/// plus one more for every `'` or `\` a SQL string literal doubles, so the
/// bound is right for both the bound and the inlined form.
fn payload_len(row: &Value) -> usize {
    let mut count = PayloadCount(0);
    serde_json::to_writer(&mut count, row).map_or(0, |()| count.0)
}

#[cfg(test)]
/// A row's payload bytes; quotes and backslashes count twice.
struct PayloadCount(usize);

#[cfg(test)]
impl std::io::Write for PayloadCount {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 += buf.len() + buf.iter().filter(|b| matches!(b, b'\'' | b'\\')).count();
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
/// `records` as the JSON array text the INSERT parses.
fn payload_json(records: &[Value]) -> Result<String, FaucetError> {
    serde_json::to_string(records)
        .map_err(|e| FaucetError::Sink(format!("snowflake: cannot serialize the page: {e}")))
}

/// Cuts rows into payloads that stay within a byte bound, serializing each
/// row once: the text that was measured is the text that is sent. The bound is
/// [`size_chunks`]'s (quotes and backslashes count twice, a row larger than
/// the bound is a chunk of its own).
struct PayloadChunker<'a> {
    rows: &'a [Value],
    next: usize,
    max_bytes: usize,
    /// The row that overflowed the last chunk, already serialized (its text and
    /// measured length), so it is not serialized a second time.
    carried: Option<(String, usize)>,
}

impl<'a> PayloadChunker<'a> {
    fn new(rows: &'a [Value], max_bytes: usize) -> Self {
        Self {
            rows,
            next: 0,
            max_bytes,
            carried: None,
        }
    }

    /// The next `(rows, JSON array text)`, or `None` after the last row.
    fn next_chunk(&mut self) -> Result<Option<(std::ops::Range<usize>, String)>, FaucetError> {
        if self.next >= self.rows.len() {
            return Ok(None);
        }
        let start = self.next;
        let mut bytes = 2usize;
        let mut text = String::from("[");
        let mut i = start;
        while i < self.rows.len() {
            let (row, len) = match self.carried.take() {
                Some(carried) => carried,
                None => {
                    let row = serde_json::to_string(&self.rows[i]).map_err(|e| {
                        FaucetError::Sink(format!("snowflake: cannot serialize the page: {e}"))
                    })?;
                    let len =
                        row.len() + row.bytes().filter(|b| matches!(b, b'\'' | b'\\')).count() + 1;
                    (row, len)
                }
            };
            if i > start && bytes + len > self.max_bytes {
                self.carried = Some((row, len));
                break;
            }
            if i > start {
                text.push(',');
            }
            text.push_str(&row);
            bytes += len;
            i += 1;
        }
        text.push(']');
        self.next = i;
        Ok(Some((start..i, text)))
    }
}

#[cfg(test)]
/// Split `rows` into consecutive ranges whose serialized JSON stays within
/// `max_bytes` (a single row larger than that is a range of its own).
fn size_chunks(rows: &[Value], max_bytes: usize) -> Vec<std::ops::Range<usize>> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut bytes = 2;
    for (i, row) in rows.iter().enumerate() {
        let len = payload_len(row) + 1;
        if i > start && bytes + len > max_bytes {
            out.push(start..i);
            start = i;
            bytes = 2;
        }
        bytes += len;
    }
    if start < rows.len() || out.is_empty() {
        out.push(start..rows.len());
    }
    out
}

/// How a record field resolves against the table's column names.
#[derive(Debug, PartialEq)]
enum ColumnMatch {
    Exact,
    /// The one column matching ignoring case.
    Folded(String),
    /// Several columns match ignoring case and none exactly.
    Ambiguous(Vec<String>),
    Missing,
}

#[cfg(test)]
fn resolve_column(key: &str, names: &std::collections::HashSet<String>) -> ColumnMatch {
    resolve_in(key, names, &fold_index(names))
}

/// The table's column names by their ASCII-lower-cased form, sorted.
fn fold_index(
    names: &std::collections::HashSet<String>,
) -> std::collections::HashMap<String, Vec<&String>> {
    let mut index: std::collections::HashMap<String, Vec<&String>> =
        std::collections::HashMap::new();
    for n in names {
        index.entry(n.to_ascii_lowercase()).or_default().push(n);
    }
    for columns in index.values_mut() {
        columns.sort();
    }
    index
}

fn resolve_in<S: AsRef<str>>(
    key: &str,
    names: &std::collections::HashSet<String>,
    index: &std::collections::HashMap<String, Vec<S>>,
) -> ColumnMatch {
    if names.contains(key) {
        return ColumnMatch::Exact;
    }
    let folded = if key.bytes().any(|b| b.is_ascii_uppercase()) {
        std::borrow::Cow::Owned(key.to_ascii_lowercase())
    } else {
        std::borrow::Cow::Borrowed(key)
    };
    match index.get(folded.as_ref()).map(Vec::as_slice) {
        None | Some([]) => ColumnMatch::Missing,
        Some([one]) => ColumnMatch::Folded(one.as_ref().to_string()),
        Some(many) => ColumnMatch::Ambiguous(many.iter().map(|c| c.as_ref().to_string()).collect()),
    }
}

/// Fields of `records` that match no column of the table, exactly or ignoring
/// case, in first-seen order. A field matching several columns only by case
/// is an error: picking one would be a guess.
#[cfg(test)]
fn missing_columns(
    records: &[Value],
    names: &std::collections::HashSet<String>,
) -> Result<Vec<String>, FaucetError> {
    missing_columns_in(records, names, &fold_index(names))
}

/// [`missing_columns`] against an index the caller keeps.
fn missing_columns_in<S: AsRef<str>>(
    records: &[Value],
    names: &std::collections::HashSet<String>,
    index: &std::collections::HashMap<String, Vec<S>>,
) -> Result<Vec<String>, FaucetError> {
    let mut missing: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for key in records
        .iter()
        .filter_map(Value::as_object)
        .flat_map(|o| o.keys())
        .filter(|k| seen.insert(k.as_str()))
    {
        match resolve_in(key, names, index) {
            ColumnMatch::Missing if !missing.contains(key) => missing.push(key.clone()),
            ColumnMatch::Ambiguous(columns) => {
                return Err(FaucetError::Sink(format!(
                    "snowflake: field {key} matches columns {} only ignoring case; \
                     rename the field to one of them",
                    columns.join(", ")
                )));
            }
            _ => {}
        }
    }
    Ok(missing)
}

/// Build [`TableColumns`] from `information_schema.columns` rows
/// (`[column_name, data_type]`); no rows means the table is not visible.
fn table_columns(rows: Vec<Vec<Value>>) -> TableColumns {
    let mut cols = TableColumns::default();
    for row in rows {
        let (Some(Value::String(name)), ty) = (row.first(), row.get(1)) else {
            continue;
        };
        cols.known = true;
        if ty
            .and_then(Value::as_str)
            .is_some_and(|t| t.eq_ignore_ascii_case("TIMESTAMP_NTZ"))
        {
            cols.ntz.insert(name.clone());
        }
        cols.names.insert(name.clone());
    }
    cols
}

/// An ISO 8601 timestamp carrying an offset (`Z` or `±HH:MM`) as UTC wall
/// time; `None` for anything else (offset-less values are left alone).
fn utc_wall_time(s: &str) -> Option<String> {
    faucet_core::fidelity::offset_instant_utc(s)
        .map(|dt| dt.format("%Y-%m-%dT%H:%M:%S%.f").to_string())
}

/// `CREATE TABLE IF NOT EXISTS` for an auto-created target (#580).
///
/// An inferred column is a nullable `STRING`. A column the source declared
/// (#955) takes its declared type: `build_insert` projects each value with
/// `::string`, which Snowflake coerces into the column's type on `INSERT`.
fn build_create_table_sql(
    database: &str,
    schema: &str,
    table: &str,
    columns: &[faucet_core::PlannedColumn],
) -> String {
    let reference = format!(
        "{}.{}.{}",
        quote_ident(database),
        quote_ident(schema),
        quote_ident(table)
    );
    faucet_common_sql::SqlDialect::create_table_sql(
        &faucet_common_sql::dialects::Snowflake,
        &faucet_common_sql::TableTarget::new(table, reference),
        columns,
        &[],
    )
    .expect("snowflake CREATE TABLE")
}

impl SnowflakeSink {
    /// Create a new Snowflake sink.
    ///
    /// Returns [`FaucetError::Config`] if `batch_size` exceeds
    /// `MAX_BATCH_SIZE` (#78/#44).
    pub fn new(config: SnowflakeSinkConfig) -> Result<Self, FaucetError> {
        Ok(Self {
            inner: DriverSink::new(SnowflakeDriver::new(config)?),
        })
    }

    /// Attach a shared [`AuthProvider`](faucet_core::AuthProvider). When set,
    /// the provider supplies the credential for every request (taking
    /// precedence over inline auth), so several sinks can share one OAuth
    /// token with single-flight refresh. Used by the CLI to resolve
    /// `auth: { ref }`, and by library callers who inject a provider directly.
    ///
    /// The provider must yield a `Bearer` or `Token` credential, which maps
    /// onto [`SnowflakeAuth::OAuth`]. Key-pair JWT cannot be supplied via a
    /// provider (JWT is minted locally from the RSA key).
    pub fn with_auth_provider(mut self, provider: SharedAuthProvider) -> Self {
        self.inner.driver_mut().auth_provider = Some(provider);
        self
    }

    /// Override the API endpoint URL (full URL including
    /// `/api/v2/statements`). When set, this URL is used verbatim instead
    /// of the account-derived `https://{account}.snowflakecomputing.com/...`
    /// URL. Intended for tests (wiremock) and proxy / private-link setups.
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.inner.driver_mut().endpoint = Some(endpoint.into());
        self
    }
}

#[cfg(test)]
impl SnowflakeSink {
    fn driver(&self) -> &SnowflakeDriver {
        self.inner.driver()
    }
    fn api_url(&self) -> String {
        self.driver().api_url()
    }
    async fn auth_header(&self) -> Result<(String, &'static str), FaucetError> {
        self.driver().auth_header().await
    }
    fn build_insert(&self, records: &[Value]) -> Result<(String, String), FaucetError> {
        self.driver().build_insert(records)
    }
    fn normalize_records(&self, records: &[Value]) -> Result<Vec<Value>, FaucetError> {
        self.driver()
            .normalize_records(records)
            .map(std::borrow::Cow::into_owned)
    }
    fn column_union(records: &[Value]) -> Result<Vec<String>, FaucetError> {
        SnowflakeDriver::column_union(records)
    }
}

#[async_trait]
impl faucet_core::Sink for SnowflakeSink {
    #[cfg(feature = "arrow")]
    faucet_core::forward_sink!(inner; except write_batch_columnar);
    #[cfg(not(feature = "arrow"))]
    faucet_core::forward_sink!(inner);

    /// Write one Arrow [`RecordBatch`](arrow::array::RecordBatch) through the
    /// `bulk_load` external stage. A sink with no stage does not advertise
    /// columnar; calling this directly fails rather than taking the row path.
    #[cfg(feature = "arrow")]
    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        if batch.num_rows() > 0 && self.inner.driver().config.bulk_load.is_none() {
            return Err(FaucetError::Sink(
                "Snowflake columnar write requested with no `bulk_load` stage configured".into(),
            ));
        }
        self.inner.write_batch_columnar(batch).await
    }
}

impl SnowflakeDriver {
    /// Commit whatever the cross-page accumulator holds (#617).
    ///
    /// The pipeline calls `flush` at every bookmark-carrying page and once at
    /// the end, so a buffered group is always committed before the bookmark
    /// advances — records left in the accumulator after a "successful" run
    /// would be data loss with a green exit code.
    async fn flush_pending(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.check_poison()?;
        #[cfg(feature = "arrow")]
        self.flush_columnar(calls).await?;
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

    /// The DLQ path commits per page (SQL-21): earlier buffered rows are
    /// committed first, then this page alone, so a failed commit names exactly
    /// the rows of *this* page that did not land.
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
        match self.commit_group(calls, records).await {
            Ok(()) => Ok(records.iter().map(|_| Ok(())).collect()),
            Err((0, e)) => {
                if snowflake_fate(&e) == faucet_core::io::OutcomeFate::Unknown {
                    self.poison(&e);
                }
                Err(e)
            }
            Err((done, e)) => {
                if snowflake_fate(&e) == faucet_core::io::OutcomeFate::Unknown {
                    self.poison(&e);
                }
                let message = e.to_string();
                Ok((0..records.len())
                    .map(|i| {
                        if i < done {
                            Ok(())
                        } else {
                            Err(FaucetError::Sink(format!(
                                "snowflake: write failed: {message}"
                            )))
                        }
                    })
                    .collect())
            }
        }
    }

    async fn write_page(&self, calls: &CallSlot, records: &[Value]) -> Result<usize, FaucetError> {
        if records.is_empty() {
            return Ok(0);
        }
        self.check_poison()?;
        self.ensure_table_ready(calls, records).await?;
        self.ensure_columns(calls, records).await?;

        // Accumulate across calls and commit once per threshold (#617). A
        // warehouse query per small page is dominated by per-query overhead,
        // and `batch_size` could only ever split a page, never merge two.
        let group = {
            let mut pending = self.pending.lock().await;
            pending.push_page(records)
        };
        if let Some(rows) = group {
            let keep_end = rows.len() - records.len();
            self.commit_or_restore(calls, rows, keep_end).await?;
        }
        let total = records.len();

        tracing::info!(
            table = %format!(
                "{}.{}.{}",
                self.config.database, self.config.schema, self.config.table
            ),
            rows = total,
            "Snowflake write complete"
        );
        Ok(total)
    }
}

#[async_trait]
impl SinkDriver for SnowflakeDriver {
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

    fn connector_name(&self) -> &'static str {
        "snowflake"
    }

    fn call_context(&self) -> faucet_core::CallContext {
        faucet_core::CallContext::new()
            .without_timeout()
            .without_retry()
    }

    /// Snowflake bulk-loads via `COPY INTO … FROM @stage` under `bulk_load`
    /// (#528). Advertise the `staging` capability.
    fn staged_load(&self) -> bool {
        true
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::to_value(faucet_core::schema_for!(SnowflakeSinkConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        format!(
            "snowflake://{}/{}/{}?table={}",
            self.config.account, self.config.database, self.config.schema, self.config.table
        )
    }

    /// Preflight check (`faucet doctor`).
    ///
    /// Runs a single read-only `SELECT 1` through the existing SQL REST API
    /// request path (`execute_sql`), reusing the sink's
    /// configured account/warehouse/auth. This resolves the effective
    /// credential (inline or shared provider), builds the authorization
    /// header, and confirms Snowflake accepts the session — without writing
    /// any rows. Auth-resolution, network, and SQL-API errors surface as a
    /// `Fail` probe with a hint. Tokens are never placed in the reason/hint.
    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};

        let started = std::time::Instant::now();

        let result =
            tokio::time::timeout(ctx.timeout, self.execute_sql(calls, "SELECT 1", None)).await;

        let probe = match result {
            Ok(Ok(())) => Probe::pass("auth", started.elapsed()),
            Ok(Err(e)) => Probe::fail_hint(
                "auth",
                started.elapsed(),
                format!("Snowflake SELECT 1 failed: {e}"),
                "Verify the account identifier, warehouse, and credentials \
                 (OAuth token or key-pair JWT) and that the role can use the \
                 configured warehouse.",
            ),
            Err(_elapsed) => Probe::fail_hint(
                "auth",
                started.elapsed(),
                format!("Snowflake SELECT 1 timed out after {:?}", ctx.timeout),
                "Check network reachability to the Snowflake SQL REST API \
                 endpoint and that the warehouse can resume within the timeout.",
            ),
        };

        Ok(CheckReport::single(probe))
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

    fn commit_tokens(&self) -> Option<&dyn CommitTokenDriver> {
        Some(self)
    }

    /// Columnar bulk-load is available only when a `bulk_load` external stage
    /// is configured (#381). Otherwise the sink participates on the row path.
    #[cfg(feature = "arrow")]
    fn columnar(&self) -> Option<&dyn faucet_core::driver::ColumnarDriver> {
        self.config
            .bulk_load
            .is_some()
            .then_some(self as &dyn faucet_core::driver::ColumnarDriver)
    }
}

impl SnowflakeDriver {
    /// The watermark row key for `scope` on this destination (R321).
    pub(crate) fn token_key(&self, scope: &str) -> String {
        faucet_core::idempotency::token_store_scope(scope, Some(&SinkDriver::dataset_uri(self)))
    }

    /// Read the token stored under the row key `key`.
    async fn read_token_row(
        &self,
        calls: &CallSlot,
        key: &str,
    ) -> Result<Option<String>, FaucetError> {
        self.ensure_commit_table(calls).await?;
        let sql = idempotent::build_select_token(&self.config.database, &self.config.schema);
        let bindings = json!({ "1": { "type": "TEXT", "value": key } });
        let resp = self
            .execute_statement(calls, &sql, Some(bindings), None)
            .await?;

        // A completed SELECT always carries a `data` array (empty when the
        // scope has no watermark row yet). If it is somehow absent we cannot
        // tell "no committed token" from "token present but unreadable" — and
        // a wrong `None` would replay an already-committed page, producing
        // duplicates. Fail safe instead.
        let rows = resp.data.ok_or_else(|| {
            FaucetError::Sink(
                "Snowflake watermark read returned no result data; cannot trust the token result"
                    .into(),
            )
        })?;
        match rows.first() {
            None => Ok(None),
            Some(row) => match row.first() {
                Some(Value::String(token)) => Ok(Some(token.clone())),
                other => Err(FaucetError::Sink(format!(
                    "Snowflake watermark row has an unexpected token cell: {other:?}"
                ))),
            },
        }
    }
}

#[async_trait]
impl CommitTokenDriver for SnowflakeDriver {
    /// Read the last durably-committed token for `scope` from the watermark
    /// table, so the pipeline can skip already-committed pages on resume.
    ///
    /// The token string is treated as **opaque** — it may carry a `#` + JSON
    /// bookmark suffix appended by core; this sink never parses or validates
    /// its format.
    fn token_qualifier(&self) -> Option<String> {
        Some(SinkDriver::dataset_uri(self))
    }

    async fn last_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        self.read_token_row(calls, &self.token_key(scope)).await
    }

    async fn legacy_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        self.read_token_row(calls, scope).await
    }

    /// Advance-only: one `MERGE` that inserts the qualified row or raises a
    /// lower token (tokens are fixed width, so text order is sequence order).
    async fn adopt_token(
        &self,
        calls: &CallSlot,
        scope: &str,
        legacy_token: &str,
    ) -> Result<(), FaucetError> {
        self.ensure_commit_table(calls).await?;
        let sql = idempotent::build_adopt_token(&self.config.database, &self.config.schema);
        let bindings = json!({
            "1": { "type": "TEXT", "value": self.token_key(scope) },
            "2": { "type": "TEXT", "value": legacy_token },
        });
        self.execute_statement(calls, &sql, Some(bindings), None)
            .await
            .map(|_| ())
    }

    /// Atomically write `records` and record `token` for `scope` in one
    /// Snowflake multi-statement transaction: the sink's regular
    /// parameterized page INSERT plus a watermark `MERGE` into
    /// `_faucet_commit_token`, wrapped in `BEGIN`/`COMMIT`. Either both the
    /// rows and the token commit, or neither does — so a crash/resume skips
    /// the already-committed page (zero duplicates) and a failed page
    /// replays cleanly.
    ///
    /// The entire page is one atomic unit — **no `batch_size` re-chunking on
    /// this path** (core issues exactly one token per page; splitting the
    /// page across transactions would break the atomicity of rows + token).
    /// An empty page still advances the watermark via a commit-only
    /// `BEGIN; MERGE; COMMIT;` transaction.
    async fn write_with_token(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<WriteReport, FaucetError> {
        self.ensure_commit_table(calls).await?;
        if !records.is_empty() {
            self.ensure_table_ready(calls, records).await?;
            self.ensure_columns(calls, records).await?;
        }

        let (sql, count) = if records.is_empty() {
            let sql = idempotent::build_guarded_commit_only_statement_inline(
                &self.config.database,
                &self.config.schema,
                &self.token_key(scope),
                token,
            );
            (sql, idempotent::GUARDED_COMMIT_ONLY_STATEMENT_COUNT)
        } else {
            let records = self.normalize_records(records)?;
            let records: &[Value] = &records;
            let mut chunker = PayloadChunker::new(records, MAX_PAYLOAD_BYTES);
            let mut inserts = Vec::new();
            while let Some((range, payload)) = chunker.next_chunk()? {
                inserts.push(
                    self.insert_from(&records[range], &idempotent::sql_string_literal(&payload))?,
                );
            }
            let sql = idempotent::build_guarded_transaction_statement_inline_multi(
                &inserts,
                &self.config.database,
                &self.config.schema,
                &self.token_key(scope),
                token,
            );
            (
                sql,
                idempotent::GUARDED_COMMIT_ONLY_STATEMENT_COUNT + inserts.len(),
            )
        };

        warn_if_oversized_statement(&sql);
        let parameters = json!({ "MULTI_STATEMENT_COUNT": count.to_string() });
        if let Err(e) = self
            .execute_statement(calls, &sql, None, Some(parameters))
            .await
        {
            if !e.to_string().contains(idempotent::WATERMARK_AHEAD_MARKER) {
                return Err(e);
            }
            let stored = self.last_token(calls, scope).await?;
            return match faucet_core::check_watermark(stored.as_deref(), token) {
                faucet_core::WatermarkCheck::Committed => {
                    tracing::warn!(
                        scope,
                        token,
                        "Snowflake exactly-once: an earlier attempt of this page committed; \
                         counting it written"
                    );
                    Ok(WriteReport::accepted(records.len()))
                }
                _ => Err(faucet_core::watermark_ahead_error(scope, token)),
            };
        }

        tracing::info!(
            table = %format!(
                "{}.{}.{}",
                self.config.database, self.config.schema, self.config.table
            ),
            rows = records.len(),
            token = %token,
            "Snowflake exactly-once page committed"
        );
        Ok(WriteReport::accepted(records.len()))
    }
}

/// Write one Arrow [`RecordBatch`](arrow::array::RecordBatch) by encoding
/// it to a self-contained Parquet file, uploading it to the external
/// stage's backing storage, and issuing `COPY INTO … FILE_FORMAT=(TYPE=
/// PARQUET)` over the SQL REST API. Append-only — the exactly-once
/// watermark path stays on the `Value` route (the pipeline never selects
/// the columnar loop when exactly-once is configured).
#[cfg(feature = "arrow")]
#[async_trait]
impl faucet_core::driver::ColumnarDriver for SnowflakeDriver {
    async fn write_columnar(
        &self,
        calls: &CallSlot,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        if batch.num_rows() == 0 {
            return Ok(0);
        }
        if self.config.bulk_load.is_none() {
            return Err(FaucetError::Sink(
                "Snowflake columnar write requested with no `bulk_load` stage configured".into(),
            ));
        }
        self.check_poison()?;

        // The row path's table checks apply here too: `MATCH_BY_COLUMN_NAME`
        // silently skips a Parquet column the table lacks, so a missing
        // column is created (with `create_table`) or the write fails naming
        // it, before anything is staged.
        let sample = columnar_sample(batch)?;
        self.ensure_table_ready(calls, &sample).await?;
        self.ensure_columns(calls, &sample).await?;

        // `MATCH_BY_COLUMN_NAME = CASE_SENSITIVE` never meets a field spelled
        // differently from its column (it loads NULL). The preflight above
        // accepts a case-folded match, so the fields take the table's spelling
        // before the file is written.
        let table_names: Vec<String> = self
            .columns
            .lock()
            .ok()
            .and_then(|c| {
                c.as_ref()
                    .filter(|c| c.known)
                    .map(|c| c.names.iter().cloned().collect())
            })
            .unwrap_or_default();
        let batch = faucet_core::columns::canonical_batch(batch, &table_names)
            .map_err(|e| FaucetError::Sink(format!("snowflake bulk load: {e}")))?;
        let rows = batch.num_rows();

        // Without `commit_rows` / `commit_bytes` every batch is its own file
        // and `COPY`, as before (one batch in memory). With either, batches
        // accumulate into groups (WAREHOUSE-L9), committed at the threshold
        // and at `flush`, which the pipeline calls before any bookmark.
        if self.config.commit_rows.is_none() && self.config.commit_bytes.is_none() {
            self.commit_batches(calls, std::slice::from_ref(&batch))
                .await
                .map_err(|(_, e)| e)?;
            return Ok(rows);
        }
        self.accumulate_batch(calls, batch).await?;
        Ok(rows)
    }
}

/// Arrow batches held for one file (WAREHOUSE-L9).
#[cfg(feature = "arrow")]
#[derive(Default)]
struct ColumnarGroup {
    batches: Vec<arrow::array::RecordBatch>,
    rows: usize,
    bytes: usize,
}

#[cfg(feature = "arrow")]
impl ColumnarGroup {
    fn push(&mut self, batch: arrow::array::RecordBatch) {
        self.rows += batch.num_rows();
        self.bytes += batch.get_array_memory_size();
        self.batches.push(batch);
    }

    /// Put batches whose commit failed back at the front.
    fn restore(&mut self, mut earlier: Vec<arrow::array::RecordBatch>) {
        for b in &earlier {
            self.rows += b.num_rows();
            self.bytes += b.get_array_memory_size();
        }
        earlier.append(&mut self.batches);
        self.batches = earlier;
    }

    /// Whether a configured threshold is reached (`0` = no limit on an axis).
    fn full(&self, rows: Option<usize>, bytes: Option<usize>) -> bool {
        rows.is_some_and(|r| r > 0 && self.rows >= r)
            || bytes.is_some_and(|b| b > 0 && self.bytes >= b)
    }
}

#[cfg(feature = "arrow")]
impl SnowflakeDriver {
    /// Add `batch` to the open group and commit the group when it is full. A
    /// batch whose schema differs closes the open group first (one Parquet
    /// file has one schema).
    async fn accumulate_batch(
        &self,
        calls: &CallSlot,
        batch: arrow::array::RecordBatch,
    ) -> Result<(), FaucetError> {
        let stale = {
            let mut g = self.columnar_pending.lock().await;
            (!g.batches.is_empty() && g.batches[0].schema() != batch.schema())
                .then(|| std::mem::take(&mut *g))
        };
        if let Some(old) = stale {
            // Every batch of the stale group was accepted by an earlier call, so
            // a definitive failure puts all of them back: the retry commits
            // this group first again instead of losing it.
            let keep = old.batches.len();
            self.commit_group_or_restore(calls, old.batches, keep)
                .await?;
        }
        let full = {
            let mut g = self.columnar_pending.lock().await;
            g.push(batch);
            g.full(self.config.commit_rows, self.config.commit_bytes)
                .then(|| std::mem::take(&mut *g))
        };
        if let Some(group) = full {
            // The batch just added is this call's; earlier ones were accepted
            // by earlier calls and must survive a definitive failure.
            let keep = group.batches.len() - 1;
            self.commit_group_or_restore(calls, group.batches, keep)
                .await?;
        }
        Ok(())
    }

    /// Commit whatever is open (the `flush` path).
    async fn flush_columnar(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        let group = {
            let mut g = self.columnar_pending.lock().await;
            std::mem::take(&mut *g)
        };
        if group.batches.is_empty() {
            return Ok(());
        }
        let keep = group.batches.len();
        self.commit_group_or_restore(calls, group.batches, keep)
            .await
    }

    /// Commit `batches` as one file. On a failure that provably changed nothing
    /// the first `keep` batches go back into the open group (so a retried write
    /// or `flush` commits them); on one that may have been applied the sink is
    /// poisoned and nothing is put back, exactly as the row path does.
    async fn commit_group_or_restore(
        &self,
        calls: &CallSlot,
        batches: Vec<arrow::array::RecordBatch>,
        keep: usize,
    ) -> Result<(), FaucetError> {
        match self.commit_batches(calls, &batches).await {
            Ok(_) => Ok(()),
            Err((unknown, e)) => {
                if unknown {
                    self.poison(&e);
                } else if keep > 0 {
                    let mut earlier = batches;
                    earlier.truncate(keep);
                    self.columnar_pending.lock().await.restore(earlier);
                }
                Err(e)
            }
        }
    }

    /// Encode `batches` as one Parquet file, stage it and `COPY` it into the
    /// table, checking the loaded row count. The error carries whether the
    /// table may have changed.
    async fn commit_batches(
        &self,
        calls: &CallSlot,
        batches: &[arrow::array::RecordBatch],
    ) -> Result<usize, (bool, FaucetError)> {
        let stage = self.config.bulk_load.as_ref().ok_or_else(|| {
            (
                false,
                FaucetError::Sink(
                    "Snowflake columnar write requested with no `bulk_load` stage configured"
                        .into(),
                ),
            )
        })?;
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        // Concatenating a group copies all of it and the Parquet encode is
        // CPU-bound: both stay off the async runtime (the batches are
        // reference-counted, so moving them in is cheap).
        let owned: Vec<arrow::array::RecordBatch> = batches.to_vec();
        let bytes = tokio::task::spawn_blocking(move || {
            let one = if owned.len() == 1 {
                owned[0].clone()
            } else {
                arrow::compute::concat_batches(&owned[0].schema(), owned.iter())
                    .map_err(|e| FaucetError::Sink(format!("snowflake bulk load: {e}")))?
            };
            crate::bulk::encode_parquet(&one)
        })
        .await
        .map_err(|e| {
            (
                false,
                FaucetError::Sink(format!("parquet encode task panicked: {e}")),
            )
        })?
        .map_err(|e| (false, e))?;

        // Resolve (once) the stage's object store, then upload the file.
        let store = self
            .bulk_store
            .get_or_try_init(|| async { crate::bulk::resolve_store(stage) })
            .await
            .map_err(|e| (false, e))?;
        let file = format!("faucet-{}.parquet", uuid::Uuid::new_v4());
        calls
            .call_once("stage", crate::bulk::upload(store, &file, bytes))
            .await
            .map_err(|e| (false, e))?;

        // Load the staged Parquet file into the target table.
        let sql = crate::bulk::build_copy_into(
            &self.config.database,
            &self.config.schema,
            &self.config.table,
            stage,
            &file,
        );
        let resp = self
            .execute_statement(calls, &sql, None, None)
            .await
            .map_err(|e| {
                (
                    snowflake_fate(&e) == faucet_core::io::OutcomeFate::Unknown,
                    e,
                )
            })?;
        // A COPY that found no file (a stage whose location differs from
        // `bulk_load.url`) or skipped rows still succeeds: count what loaded.
        // Some rows may have landed, so the outcome is unknown.
        let loaded = copy_rows_loaded(&resp);
        if loaded != total as u64 {
            return Err((
                true,
                FaucetError::Sink(format!(
                    "Snowflake COPY INTO loaded {loaded} of {total} row(s) from staged file \
                     {file} ({}); check that stage {} reads `bulk_load.url`",
                    copy_outcome_text(&resp),
                    stage.stage
                )),
            ));
        }

        tracing::info!(
            table = %format!(
                "{}.{}.{}",
                self.config.database, self.config.schema, self.config.table
            ),
            rows = total,
            batches = batches.len(),
            file = %file,
            "Snowflake columnar bulk-load COPY complete"
        );
        Ok(total)
    }
}

/// Records standing in for a columnar batch in the table checks: the first
/// rows (for their types) and one record naming every column, since a column
/// null in those rows would otherwise go unnoticed.
#[cfg(feature = "arrow")]
fn columnar_sample(batch: &arrow::array::RecordBatch) -> Result<Vec<Value>, FaucetError> {
    let mut sample =
        faucet_core::record_batch_to_values(&batch.slice(0, batch.num_rows().min(16)))?;
    sample.push(Value::Object(
        batch
            .schema()
            .fields()
            .iter()
            .map(|f| (f.name().clone(), Value::Null))
            .collect(),
    ));
    Ok(sample)
}

/// Consecutive transient failures of one statement's status poll before the
/// statement is given up on (and cancelled).
const MAX_TRANSIENT_POLLS: u32 = 6;

/// A poll response worth retrying: throttling or an unavailable gateway in
/// front of the status endpoint, not an answer about the statement.
fn transient_poll_status(status: reqwest::StatusCode) -> bool {
    matches!(status.as_u16(), 429 | 502 | 503 | 504)
}

/// Backoff before the `attempt`-th consecutive retry of a failed poll:
/// 500 ms doubling, capped at 8 s.
fn poll_backoff(attempt: u32) -> std::time::Duration {
    std::time::Duration::from_millis((500u64 << attempt.saturating_sub(1).min(4)).min(8_000))
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "arrow")]
    #[test]
    fn copy_results_count_loaded_rows() {
        let parse = |v: Value| -> super::SnowflakeResponse { serde_json::from_value(v).unwrap() };
        let two_files = parse(json!({
            "resultSetMetaData": {"rowType": [{"name": "file"}, {"name": "status"}, {"name": "ROWS_LOADED"}]},
            "data": [["a", "LOADED", "2"], ["b", "PARTIALLY_LOADED", "1"]]
        }));
        assert_eq!(super::copy_rows_loaded(&two_files), 3);
        assert_eq!(
            super::copy_outcome_text(&two_files),
            "a, LOADED, b, PARTIALLY_LOADED"
        );
        let none = parse(json!({"message": "done"}));
        assert_eq!(super::copy_rows_loaded(&none), 0);
        assert_eq!(super::copy_outcome_text(&none), "done");
    }

    #[test]
    fn transient_polls_back_off_and_only_gateway_failures_retry() {
        use reqwest::StatusCode;
        assert!(super::transient_poll_status(StatusCode::TOO_MANY_REQUESTS));
        assert!(super::transient_poll_status(
            StatusCode::SERVICE_UNAVAILABLE
        ));
        assert!(!super::transient_poll_status(
            StatusCode::INTERNAL_SERVER_ERROR
        ));
        assert!(!super::transient_poll_status(
            StatusCode::UNPROCESSABLE_ENTITY
        ));
        let ms = |a| super::poll_backoff(a).as_millis();
        assert_eq!(
            [ms(1), ms(2), ms(3), ms(5), ms(9)],
            [500, 1000, 2000, 8000, 8000]
        );
    }

    use super::*;
    use crate::config::SnowflakeAuth;
    use faucet_core::Sink as _;

    /// The value-fidelity corpus (#885): the JSON payload bound to
    /// `PARSE_JSON(?)` reads back unchanged.
    #[test]
    fn the_fidelity_corpus_encodes_unchanged() {
        use faucet_conformance::fidelity;
        let sink = SnowflakeSink::new(SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "T",
            SnowflakeAuth::OAuth { token: "t".into() },
        ))
        .unwrap();
        let sent = fidelity::corpus();
        let (_, payload) = sink.build_insert(&sent).unwrap();
        let landed = faucet_core::fidelity::from_str(&payload).unwrap();
        fidelity::assert_round_trip(
            &sent,
            landed.as_array().unwrap(),
            fidelity::Tolerance::exact(),
        );
    }

    #[test]
    fn new_rejects_an_account_that_would_leave_snowflake() {
        let config = SnowflakeSinkConfig::new(
            "evil.example/x?",
            "wh",
            "db",
            "PUBLIC",
            "events",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        let err = SnowflakeSink::new(config).err().unwrap();
        assert!(
            err.to_string().contains("not an account identifier"),
            "{err}"
        );
    }

    #[test]
    fn dataset_uri_includes_account_db_schema_table() {
        let config = SnowflakeSinkConfig::new(
            "myacct.us-east-1",
            "wh",
            "mydb",
            "PUBLIC",
            "events",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        let sink = SnowflakeSink::new(config).unwrap();
        assert_eq!(
            sink.dataset_uri(),
            "snowflake://myacct.us-east-1/mydb/PUBLIC?table=events"
        );
    }

    #[cfg(feature = "arrow")]
    #[test]
    fn supports_columnar_only_with_bulk_load() {
        use crate::config::SnowflakeStageConfig;
        let base = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "PUBLIC",
            "t",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        // No bulk_load → row path only.
        let plain = SnowflakeSink::new(base.clone()).unwrap();
        assert!(!plain.supports_columnar());

        // bulk_load configured → columnar fast path advertised.
        let staged = SnowflakeSink::new(base.with_bulk_load(SnowflakeStageConfig {
            stage: "MY_STAGE".into(),
            url: "s3://bucket/prefix/".into(),
            storage_options: Default::default(),
            match_by_column_name: "CASE_INSENSITIVE".into(),
            purge: false,
            credentials: Default::default(),
        }))
        .unwrap();
        assert!(staged.supports_columnar());
    }

    #[test]
    fn size_chunks_bound_the_payload() {
        let rows: Vec<Value> = (0..5).map(|i| json!({"v": i})).collect();
        assert_eq!(size_chunks(&rows, usize::MAX), vec![0..5]);
        assert_eq!(size_chunks(&rows, 1), vec![0..1, 1..2, 2..3, 3..4, 4..5]);
        assert_eq!(size_chunks(&[], 10), vec![0..0]);
        let one = payload_len(&rows[0]) + 3;
        assert_eq!(size_chunks(&rows, one * 2), vec![0..2, 2..4, 4..5]);
        let escaped = json!({"s": "\u{1}'\\"});
        assert_eq!(
            serde_json::to_string(&escaped).unwrap(),
            r#"{"s":"\u0001'\\"}"#
        );
        assert_eq!(payload_len(&escaped), 17 + 4);
        let mut count = PayloadCount(5);
        std::io::Write::flush(&mut count).unwrap();
        assert_eq!(count.0, 5);
    }

    #[test]
    fn column_helpers() {
        let cols = table_columns(vec![
            vec![json!("ID"), json!("TEXT")],
            vec![json!("TS"), json!("timestamp_ntz")],
            vec![json!(null)],
        ]);
        assert!(cols.known);
        assert!(cols.ntz.contains("TS") && !cols.ntz.contains("ID"));
        assert!(!table_columns(vec![]).known);
        let missing = missing_columns(
            &[json!({"ID": 1, "A": 2}), json!({"B": 1, "A": 3}), json!(5)],
            &cols.names,
        )
        .unwrap();
        assert_eq!(missing, vec!["A", "B"]);
        assert_eq!(
            utc_wall_time("2024-01-02T03:04:05.25+05:30").as_deref(),
            Some("2024-01-01T21:34:05.250")
        );
        assert_eq!(utc_wall_time("2024-01-02T03:04:05").as_deref(), None);
        assert_eq!(utc_wall_time("plain"), None);
    }

    #[test]
    fn fields_match_columns_ignoring_case_when_unambiguous() {
        let cols = table_columns(vec![
            vec![json!("ID"), json!("NUMBER")],
            vec![json!("AMOUNT"), json!("NUMBER")],
            vec![json!("Mixed"), json!("TEXT")],
            vec![json!("MIXED"), json!("TEXT")],
            vec![json!("CREATED"), json!("TIMESTAMP_NTZ")],
        ]);
        assert_eq!(resolve_column("ID", &cols.names), ColumnMatch::Exact);
        assert_eq!(
            resolve_column("amount", &cols.names),
            ColumnMatch::Folded("AMOUNT".into())
        );
        assert_eq!(
            resolve_column("mixed", &cols.names),
            ColumnMatch::Ambiguous(vec!["MIXED".into(), "Mixed".into()])
        );
        assert_eq!(resolve_column("note", &cols.names), ColumnMatch::Missing);
        assert_eq!(
            missing_columns(&[json!({"id": 1, "amount": 2, "note": 3})], &cols.names).unwrap(),
            vec!["note"]
        );
        let err = missing_columns(&[json!({"mixed": 1})], &cols.names).unwrap_err();
        assert!(err.to_string().contains("only ignoring case"), "{err}");

        let sink = SnowflakeSink::new(SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "ORDERS",
            SnowflakeAuth::OAuth { token: "t".into() },
        ))
        .unwrap();
        *sink.driver().columns.lock().unwrap() = Some(Arc::new(cols));
        let out = sink
            .normalize_records(&[
                json!({"id": 1, "amount": "9.99", "created": "2024-01-02T03:04:05Z"}),
                json!(7),
            ])
            .unwrap();
        assert_eq!(
            out,
            vec![
                json!({"ID": 1, "AMOUNT": "9.99", "CREATED": "2024-01-02T03:04:05"}),
                json!(7)
            ]
        );
        let err = sink
            .normalize_records(&[json!({"id": 1, "ID": 2})])
            .unwrap_err();
        assert!(err.to_string().contains("both map to column ID"), "{err}");
        let (sql, _) = sink.build_insert(&[json!({"id": 1})]).unwrap();
        assert!(
            sql.contains("(\"ID\") SELECT value:\"ID\"::string"),
            "{sql}"
        );
    }

    /// The pre-WH-L8 implementation, kept as the oracle.
    fn normalize_reference(
        cols: &TableColumns,
        records: &[Value],
    ) -> Result<Vec<Value>, FaucetError> {
        let index = fold_index(&cols.names);
        records
            .iter()
            .map(|r| {
                let Some(obj) = r.as_object() else {
                    return Ok(r.clone());
                };
                let mut out = serde_json::Map::with_capacity(obj.len());
                for (key, value) in obj {
                    let column = match resolve_in(key, &cols.names, &index) {
                        ColumnMatch::Folded(column) => column,
                        _ => key.clone(),
                    };
                    if out.contains_key(&column) {
                        return Err(FaucetError::Sink(format!(
                            "snowflake: a record has two fields that both map to column \
                             {column} (names differ only in case)"
                        )));
                    }
                    let value = match value {
                        Value::String(s) if cols.ntz.contains(&column) => utc_wall_time(s)
                            .map(Value::String)
                            .unwrap_or_else(|| value.clone()),
                        _ => value.clone(),
                    };
                    out.insert(column, value);
                }
                Ok(Value::Object(out))
            })
            .collect()
    }

    /// WH-L8: the borrow-when-unchanged normalization equals the old
    /// always-copy one over generated pages (renames, ntz conversions, case
    /// collisions, non-objects), and returns the page itself when nothing
    /// changes.
    #[test]
    fn normalization_equals_the_reference_and_borrows_when_unchanged() {
        let cols = table_columns(vec![
            vec![json!("ID"), json!("NUMBER")],
            vec![json!("AMOUNT"), json!("NUMBER")],
            vec![json!("Mixed"), json!("TEXT")],
            vec![json!("MIXED"), json!("TEXT")],
            vec![json!("CREATED"), json!("TIMESTAMP_NTZ")],
            vec![json!("lower"), json!("TEXT")],
        ]);
        let sink = SnowflakeSink::new(SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "ORDERS",
            SnowflakeAuth::OAuth { token: "t".into() },
        ))
        .unwrap();
        *sink.driver().columns.lock().unwrap() = Some(Arc::new(cols.clone()));
        let keys = [
            "ID", "id", "Id", "AMOUNT", "amount", "Mixed", "mixed", "MIXED", "CREATED", "created",
            "lower", "LOWER", "other",
        ];
        let values = [
            json!(1),
            json!("x"),
            json!("2024-01-02T03:04:05Z"),
            json!("2024-01-02T03:04:05"),
            json!(null),
        ];
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        for _ in 0..400 {
            let page: Vec<Value> = (0..1 + next(5))
                .map(|_| {
                    if next(12) == 0 {
                        return json!(next(9));
                    }
                    let mut m = serde_json::Map::new();
                    for _ in 0..next(6) {
                        m.insert(
                            keys[next(keys.len())].into(),
                            values[next(values.len())].clone(),
                        );
                    }
                    Value::Object(m)
                })
                .collect();
            let want = normalize_reference(&cols, &page);
            let got = sink.driver().normalize_records(&page);
            match (want, got) {
                (Ok(w), Ok(g)) => {
                    assert_eq!(w, g.as_ref(), "{page:?}");
                    if w == page {
                        assert!(matches!(g, std::borrow::Cow::Borrowed(_)), "{page:?}");
                    }
                }
                (Err(w), Err(g)) => assert_eq!(w.to_string(), g.to_string()),
                (w, g) => panic!("diverged on {page:?}: {w:?} vs {g:?}"),
            }
        }
    }

    /// WH-L8: the chunker cuts exactly where `size_chunks` does and its text is
    /// `payload_json` of the same rows.
    #[test]
    fn payload_chunks_match_size_chunks_and_payload_json() {
        let rows: Vec<Value> = (0..40)
            .map(|i| json!({"id": i, "s": "it's \\ a 'q' ".repeat(i % 5)}))
            .collect();
        for max in [2, 30, 64, 120, 300, 5000, usize::MAX] {
            let ranges = size_chunks(&rows, max);
            let mut chunker = PayloadChunker::new(&rows, max);
            let mut got = Vec::new();
            while let Some((range, text)) = chunker.next_chunk().unwrap() {
                assert_eq!(
                    text,
                    payload_json(&rows[range.clone()]).unwrap(),
                    "max {max}"
                );
                got.push(range);
            }
            assert_eq!(got, ranges, "max {max}");
        }
        assert!(PayloadChunker::new(&[], 10).next_chunk().unwrap().is_none());
    }

    #[test]
    fn oversized_inline_statements_are_flagged() {
        assert!(!warn_if_oversized_statement("BEGIN; COMMIT;"));
        assert!(warn_if_oversized_statement(
            &"x".repeat(RECOMMENDED_STATEMENT_BYTES + 1)
        ));
    }

    #[test]
    fn new_rejects_oversized_batch_size() {
        // Regression for #78/#44.
        let config = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "tbl",
            SnowflakeAuth::OAuth { token: "t".into() },
        )
        .with_batch_size(faucet_core::MAX_BATCH_SIZE + 1);
        assert!(SnowflakeSink::new(config).is_err());
    }

    #[test]
    fn api_url_format() {
        let config = SnowflakeSinkConfig::new(
            "xy12345.us-east-1",
            "wh",
            "db",
            "schema",
            "tbl",
            SnowflakeAuth::OAuth {
                token: "tok".into(),
            },
        );
        let sink = SnowflakeSink::new(config).unwrap();
        assert_eq!(
            sink.api_url(),
            "https://xy12345.us-east-1.snowflakecomputing.com/api/v2/statements"
        );
    }

    #[tokio::test]
    async fn oauth_auth_header() {
        let config = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "tbl",
            SnowflakeAuth::OAuth {
                token: "my-token".into(),
            },
        );
        let sink = SnowflakeSink::new(config).unwrap();
        let (header, token_type) = sink.auth_header().await.unwrap();
        assert_eq!(header, "Bearer my-token");
        assert_eq!(token_type, "OAUTH");
    }

    #[test]
    fn api_url_honours_endpoint_override() {
        let config = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "tbl",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        let sink = SnowflakeSink::new(config)
            .unwrap()
            .with_endpoint("http://127.0.0.1:1234/api/v2/statements");
        assert_eq!(sink.api_url(), "http://127.0.0.1:1234/api/v2/statements");
    }

    #[test]
    fn build_insert_uses_quoted_identifiers() {
        let config = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "MY_DB",
            "PUBLIC",
            "events",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        let sink = SnowflakeSink::new(config).unwrap();
        let records = vec![serde_json::json!({"id": 1})];
        let (sql, _payload) = sink.build_insert(&records).unwrap();
        assert!(sql.contains("\"MY_DB\".\"PUBLIC\".\"events\""));
    }

    #[test]
    fn build_insert_binds_payload_instead_of_interpolating() {
        // Regression for #78/#5. The record JSON must travel as a bound TEXT
        // parameter to PARSE_JSON(?), never interpolated into a SQL string
        // literal — interpolation is a SQL-injection vector and breaks on any
        // value containing an apostrophe.
        let config = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "tbl",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        let sink = SnowflakeSink::new(config).unwrap();
        let records = vec![
            serde_json::json!({"name": "O'Brien"}),
            serde_json::json!({"note": "'); DROP TABLE events;--"}),
        ];
        let (sql, payload) = sink.build_insert(&records).unwrap();

        // SQL is a parameterised placeholder — no record data, no literal.
        assert!(sql.contains("PARSE_JSON(?)"), "sql: {sql}");
        assert!(
            !sql.contains('\''),
            "sql must not embed a quoted literal: {sql}"
        );
        assert!(!sql.contains("O'Brien"));
        assert!(!sql.contains("DROP TABLE"));

        // The payload is the JSON array, carrying the apostrophe data intact.
        let parsed: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(parsed[0]["name"], "O'Brien");
        assert_eq!(parsed[1]["note"], "'); DROP TABLE events;--");
    }

    #[test]
    fn build_insert_maps_record_fields_to_columns_not_flatten_metadata() {
        // C2 regression (audit #146): the INSERT must project each record field
        // into its named column, NOT `SELECT *` over FLATTEN — `SELECT *` over
        // FLATTEN returns the fixed SEQ/KEY/PATH/INDEX/VALUE/THIS metadata
        // columns, so the old statement inserted metadata instead of the
        // record's own fields.
        let config = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "events",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        let sink = SnowflakeSink::new(config).unwrap();
        let records = vec![serde_json::json!({"user_id": 1, "event": "click"})];
        let (sql, _payload) = sink.build_insert(&records).unwrap();

        // Named column list + per-column projection from the FLATTEN `value`.
        assert!(sql.contains("\"user_id\""), "sql: {sql}");
        assert!(sql.contains("\"event\""), "sql: {sql}");
        assert!(sql.contains("value:\"user_id\"::string"), "sql: {sql}");
        assert!(sql.contains("value:\"event\"::string"), "sql: {sql}");
        // Crucially, NOT a metadata-projecting `SELECT *`.
        assert!(
            !sql.contains("SELECT *"),
            "must not SELECT * over FLATTEN: {sql}"
        );
        assert!(
            sql.contains("FLATTEN(input => PARSE_JSON(?))"),
            "sql: {sql}"
        );
    }

    #[test]
    fn build_insert_escapes_record_keys_in_columns_and_paths() {
        // Record keys are user-controlled; a key containing a double quote must
        // be `"`-doubled in both the column list and the FLATTEN path so it
        // cannot break out of the identifier / path.
        let config = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "events",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        let sink = SnowflakeSink::new(config).unwrap();
        let records = vec![serde_json::json!({"a\"b": 1})];
        let (sql, _payload) = sink.build_insert(&records).unwrap();
        // Column identifier and path key are both escaped as "a""b".
        assert!(sql.contains("\"a\"\"b\""), "sql: {sql}");
        assert!(sql.contains("value:\"a\"\"b\"::string"), "sql: {sql}");
    }

    #[test]
    fn check_statement_code_maps_non_success_code_to_sink_error() {
        // The error branch of `check_statement_code`: any code other than
        // 090001 surfaces as a `FaucetError::Sink` carrying the code + message.
        let resp = SnowflakeResponse {
            message: Some("Object does not exist".into()),
            code: Some("002003".into()),
            statement_handle: None,
            data: None,
            result_set_meta_data: None,
        };
        match check_statement_code(&resp) {
            Err(FaucetError::Sink(msg)) => {
                assert!(msg.contains("002003"), "msg: {msg}");
                assert!(msg.contains("Object does not exist"), "msg: {msg}");
            }
            other => panic!("expected a Sink error, got {other:?}"),
        }
    }

    #[test]
    fn check_statement_code_accepts_success_and_missing_code() {
        let ok = SnowflakeResponse {
            message: None,
            code: Some("090001".into()),
            statement_handle: None,
            data: None,
            result_set_meta_data: None,
        };
        assert!(check_statement_code(&ok).is_ok());
        let no_code = SnowflakeResponse {
            message: None,
            code: None,
            statement_handle: None,
            data: None,
            result_set_meta_data: None,
        };
        assert!(check_statement_code(&no_code).is_ok());
    }

    #[test]
    fn build_insert_rejects_non_object_record() {
        // A non-object record (here a JSON array) must surface a typed Sink
        // error rather than panicking.
        let config = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "events",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        let sink = SnowflakeSink::new(config).unwrap();
        let records = vec![serde_json::json!([1, 2, 3])];
        match sink.build_insert(&records) {
            Err(FaucetError::Sink(msg)) => {
                assert!(msg.contains("requires JSON object records"), "msg: {msg}")
            }
            other => panic!("expected a Sink error, got {other:?}"),
        }
    }

    #[test]
    fn config_schema_reports_required_fields() {
        let config = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "events",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        let sink = SnowflakeSink::new(config).unwrap();
        let schema = sink.config_schema();
        assert!(schema["properties"]["account"].is_object());
        assert!(schema["properties"]["table"].is_object());
        let required = schema["required"].as_array().expect("required array");
        assert!(required.iter().any(|v| v == "account"));
        assert!(required.iter().any(|v| v == "table"));
    }

    #[test]
    fn build_insert_uses_union_of_all_record_keys_not_just_first() {
        // Data-loss regression F16 (audit #264): the column set must be the
        // UNION of keys across every record in the chunk, not just the first
        // record's keys. With differing key sets the union is {a, b, c} and
        // every column must appear in both the column list and the FLATTEN
        // projection so no record's value is silently dropped.
        let config = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "events",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        let sink = SnowflakeSink::new(config).unwrap();
        let records = vec![
            serde_json::json!({"a": 1}),
            serde_json::json!({"b": 2}),
            serde_json::json!({"a": 3, "b": 4, "c": 5}),
        ];

        // The union helper itself: first-seen order, all three columns.
        let union = SnowflakeSink::column_union(&records).unwrap();
        assert_eq!(union, vec!["a", "b", "c"]);

        let (sql, _payload) = sink.build_insert(&records).unwrap();

        // Every union column appears in the column list and the projection.
        for col in ["a", "b", "c"] {
            let quoted = format!("\"{col}\"");
            assert!(
                sql.contains(&quoted),
                "column {col} missing from column list: {sql}"
            );
            let proj = format!("value:\"{col}\"::string");
            assert!(sql.contains(&proj), "projection for {col} missing: {sql}");
        }

        // Records missing a column rely on the FLATTEN `value:"col"` path
        // returning NULL — the projection covers all three columns, so the
        // first record (only `a`) yields NULL for `b` and `c`, etc. No column
        // is dropped.
        assert_eq!(
            sql.matches("value:").count(),
            3,
            "exactly 3 projections: {sql}"
        );
    }

    #[test]
    fn column_union_collects_all_keys_without_duplicates() {
        // The union must contain every key across the chunk exactly once. The
        // absolute column ORDER is intentionally NOT asserted: it depends on
        // `serde_json::Map`'s key ordering (sorted BTreeMap vs insertion-order
        // IndexMap under the `preserve_order` feature, which feature unification
        // can toggle), and order does not affect correctness — the column list
        // and the value projection are built from the same `Vec`, so they stay
        // internally consistent regardless.
        let records = vec![
            serde_json::json!({"z": 1, "a": 2}),
            serde_json::json!({"m": 3, "z": 4}),
            serde_json::json!({"a": 5, "b": 6}),
        ];
        let mut union = SnowflakeSink::column_union(&records).unwrap();
        let len_before = union.len();
        union.sort();
        union.dedup();
        assert_eq!(union.len(), len_before, "no duplicate columns");
        assert_eq!(
            union,
            vec!["a", "b", "m", "z"],
            "every key present exactly once"
        );
    }

    #[test]
    fn build_insert_rejects_all_empty_records() {
        let config = SnowflakeSinkConfig::new(
            "acct",
            "wh",
            "db",
            "schema",
            "events",
            SnowflakeAuth::OAuth { token: "t".into() },
        );
        let sink = SnowflakeSink::new(config).unwrap();
        let records = vec![serde_json::json!({})];
        assert!(sink.build_insert(&records).is_err());
    }

    #[test]
    fn snowflake_failures_have_a_fate() {
        use faucet_core::io::OutcomeFate::{NotApplied, Unknown};
        let sink = |m: &str| FaucetError::Sink(m.into());
        assert_eq!(
            snowflake_fate(&sink("Snowflake error 002003: no table")),
            NotApplied
        );
        assert_eq!(
            snowflake_fate(&sink("Snowflake SQL API returned HTTP 400 Bad Request: x")),
            NotApplied
        );
        for lost in [
            sink("Snowflake SQL API returned HTTP 503 Service Unavailable: x"),
            sink("Snowflake SQL API returned HTTP 429 Too Many: x"),
            sink("Snowflake poll returned HTTP 500: x"),
            FaucetError::Timeout {
                operation: "execute".into(),
                after: std::time::Duration::from_secs(1),
            },
        ] {
            assert_eq!(snowflake_fate(&lost), Unknown, "{lost}");
        }
    }
}
