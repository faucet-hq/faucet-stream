//! The Oracle [`Sink`] — the only module that talks to the driver. Every call
//! runs on a blocking thread; a page is written in one transaction.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use faucet_common_oracle::oracle::sql_type::{OracleType, ToSql};
use faucet_common_oracle::oracle::{self, Connection};
use faucet_common_oracle::{
    OraclePool, Side, blocking, call_timeout, checkout, connect_pool, ora_err, quote_table_oracle,
};
use faucet_core::check::{CheckContext, CheckReport, Probe};
use faucet_core::driver::{
    CommitTokenDriver, DriverSink, PageWrite, RowPolicy, SchemaDriver, SinkDriver, StagingDriver,
};
use faucet_core::{CallSlot, FaucetError, RowOutcome, Sink, WriteMode, WritePlan, WriteReport};
use serde_json::Value;

use crate::config::{IdentifierCase, OracleColumnMapping, OracleSinkConfig};
use crate::plan::{
    BindKind, COLUMNS_SQL, ColumnInfo, ColumnRow, ORA_NAME_IN_USE, PreparedRows,
    REFERENCING_TABLES_SQL, TABLE_EXISTS_SQL, TOKENED_STAGING_SQL, add_column_sql, case_records,
    clone_table_sql, column_from_row, create_json_table_sql, create_table_sql, delete_sql,
    dictionary_binds, drop_table_sql, drops_unknown, fold_names, fold_page, ignoring, insert_sql,
    insertable_names, merge_sql, no_columns_error, overwrite_swap_sql, pick_table, prepare_rows,
    qualify, referenced_overwrite_error, relax_null_sql, rename_sql, schema_from_columns,
    staging_fixups_sql, staging_table_name, token_delete_sql, token_merge_sql, token_select_sql,
    token_table, token_table_ddl, upsert_groups, widen_column_sql,
};

/// Oracle Database sink.
///
/// Built on the core sink driver (RFC 0014): `OracleDriver` holds the
/// blocking ODPI-C I/O with its staging, commit-token and schema groups, and
/// a [`DriverSink`] derives the capabilities and serves the write paths.
pub struct OracleSink {
    inner: DriverSink<OracleDriver>,
}

/// The Oracle I/O the sink driver runs on.
struct OracleDriver {
    inner: Arc<Inner>,
}

struct Inner {
    config: OracleSinkConfig,
    pool: OraclePool,
    timeout: Option<Duration>,
    target: String,
    target_quoted: String,
    staging: String,
    staging_quoted: String,
    /// The overwrite run this instance belongs to: staging is then
    /// `<table>__faucet_ovw_<token>`, apart from any concurrent run's.
    overwrite_run: Option<String>,
    token_table: String,
    columns: Mutex<Option<Vec<ColumnInfo>>>,
    ready: AtomicBool,
    /// The source's declared columns (#955), cased like the records.
    declared: faucet_core::DeclaredSlot,
}

fn sink_err(context: &str, e: &oracle::Error) -> FaucetError {
    ora_err(Side::Sink, context, e)
}

fn exec(conn: &Connection, sql: &str, context: &str) -> Result<(), FaucetError> {
    conn.execute(sql, &[])
        .map(|_| ())
        .map_err(|e| sink_err(context, &e))
}

/// Execute one array-DML statement over `rows`. With `collect_errors`, rows the
/// server rejects are returned as `(row index, message)` and the rest apply.
fn run_batch(
    conn: &Connection,
    sql: &str,
    kinds: &[BindKind],
    rows: &[Vec<Option<String>>],
    collect_errors: bool,
) -> Result<Vec<(usize, String)>, FaucetError> {
    execute_batch(conn, sql, kinds, rows, collect_errors)?.map_err(|e| sink_err("write", &e))
}

/// ORA-00001: unique constraint violated.
const ORA_UNIQUE_VIOLATION: i32 = 1;

/// Run a keyed `MERGE` batch. Two sessions merging one new key can both take
/// the insert branch, and the later one fails with ORA-00001. Oracle rolls
/// back only that statement, so running it once more updates the row the
/// other session committed.
fn run_merge(
    conn: &Connection,
    sql: &str,
    kinds: &[BindKind],
    rows: &[Vec<Option<String>>],
) -> Result<(), FaucetError> {
    match execute_batch(conn, sql, kinds, rows, false)? {
        Ok(_) => Ok(()),
        Err(e) if is_unique_violation(faucet_common_oracle::ora_code(&e)) => {
            run_batch(conn, sql, kinds, rows, false).map(|_| ())
        }
        Err(e) => Err(sink_err("write", &e)),
    }
}

fn is_unique_violation(code: Option<i32>) -> bool {
    code == Some(ORA_UNIQUE_VIOLATION)
}

/// [`run_merge`] returning the rows the server rejected as `(row index,
/// message)` while the rest apply. A rejected row is run once more, which
/// settles a concurrent insert of the same key (ORA-00001).
fn run_merge_partial(
    conn: &Connection,
    sql: &str,
    kinds: &[BindKind],
    rows: &[Vec<Option<String>>],
) -> Result<Vec<(usize, String)>, FaucetError> {
    let first = run_batch(conn, sql, kinds, rows, true)?;
    if first.is_empty() {
        return Ok(first);
    }
    let retry: Vec<Vec<Option<String>>> = first.iter().map(|(i, _)| rows[*i].clone()).collect();
    Ok(run_batch(conn, sql, kinds, &retry, true)?
        .into_iter()
        .filter_map(|(offset, msg)| first.get(offset).map(|(i, _)| (*i, msg)))
        .collect())
}

/// What a keyed page write did: rows written, upsert rows skipped under
/// `on_unknown_field: drop`, and (per-row mode) the keys it could not apply.
#[derive(Default)]
struct KeyedApply {
    affected: usize,
    skipped: usize,
    failed: Vec<(Option<faucet_core::KeyTuple>, String)>,
}

/// The rows an append wrote, skipped and (per-row mode) failed.
struct AppendOutcome {
    messages: Vec<Option<String>>,
    skipped: usize,
}

/// The page outcome of a keyed per-row write: each row whose key `failed`
/// names fails with that message; the rest succeed.
fn keyed_messages(
    records: &[Value],
    key: &[String],
    plan_failed: Vec<(usize, String)>,
    failed: &[(Option<faucet_core::KeyTuple>, String)],
) -> Vec<Option<String>> {
    let by_key: std::collections::HashMap<String, &String> = failed
        .iter()
        .filter_map(|(k, m)| k.as_ref().map(|k| (faucet_core::key_to_doc_id(k, ""), m)))
        .collect();
    let mut out: Vec<Option<String>> = records
        .iter()
        .map(|r| {
            faucet_core::write_mode::record_key(r, key)
                .and_then(|k| by_key.get(&faucet_core::key_to_doc_id(&k, "")))
                .map(|m| (*m).clone())
        })
        .collect();
    for (idx, msg) in plan_failed {
        out[idx] = Some(msg);
    }
    out
}

/// [`run_batch`] keeping the execution error, so a caller can inspect its code.
fn execute_batch(
    conn: &Connection,
    sql: &str,
    kinds: &[BindKind],
    rows: &[Vec<Option<String>>],
    collect_errors: bool,
) -> Result<Result<Vec<(usize, String)>, oracle::Error>, FaucetError> {
    if rows.is_empty() {
        return Ok(Ok(Vec::new()));
    }
    let mut builder = conn.batch(sql, rows.len());
    if collect_errors {
        builder.with_batch_errors();
    }
    let mut batch = builder.build().map_err(|e| sink_err("prepare", &e))?;
    for (i, k) in kinds.iter().enumerate() {
        batch
            .set_type(i + 1, &k.oracle_type())
            .map_err(|e| sink_err("bind", &e))?;
    }
    for row in rows {
        let refs: Vec<&dyn ToSql> = row.iter().map(|v| v as &dyn ToSql).collect();
        batch.append_row(&refs).map_err(|e| sink_err("bind", &e))?;
    }
    Ok(match batch.execute() {
        Ok(()) => Ok(Vec::new()),
        Err(e) => match e.batch_errors() {
            Some(errs) if collect_errors => Ok(errs
                .iter()
                .map(|d| (d.offset() as usize, d.message().to_string()))
                .collect()),
            _ => Err(e),
        },
    })
}

/// Commit `body`'s work, or roll it back when it fails.
fn in_transaction<T>(
    conn: &Connection,
    body: impl FnOnce(&Connection) -> Result<T, FaucetError>,
) -> Result<T, FaucetError> {
    match body(conn) {
        Ok(v) => {
            conn.commit().map_err(|e| sink_err("commit", &e))?;
            Ok(v)
        }
        Err(e) => {
            let _ = conn.rollback();
            Err(e)
        }
    }
}

impl Inner {
    fn conn(&self) -> Result<Connection, FaucetError> {
        checkout(&self.pool, Side::Sink, self.timeout)
    }

    fn is_keyed(&self) -> bool {
        matches!(
            self.config.write.write_mode,
            WriteMode::Upsert | WriteMode::Delete
        )
    }

    /// Whether an empty run may create the declared destination (#955).
    fn creates_declared(&self) -> bool {
        self.config.create_table
            && matches!(
                self.config.column_mapping,
                OracleColumnMapping::AutoColumns { .. }
            )
            && !self.ready.load(Ordering::Relaxed)
            && self.declared.for_empty_run().is_some()
    }

    /// Create the declared destination of an empty run — staging during an
    /// overwrite — unless the target (or that staging) already exists.
    fn create_declared(&self, conn: &Connection) -> Result<(), FaucetError> {
        if self.table_exists(conn, &self.target)? {
            return Ok(());
        }
        let (table, quoted) = self.effective();
        if table != self.target && self.table_exists(conn, table)? {
            return Ok(());
        }
        let key: &[String] = if self.config.write.dedups_by_key() {
            &self.config.write.key
        } else {
            &[]
        };
        let declared = self.declared.for_empty_run();
        let Some(cols) = faucet_core::plan_table_declared(&[], key, declared.as_ref()) else {
            return Ok(());
        };
        let ddl = create_table_sql(quoted, &cols, key)?;
        exec(conn, &ignoring(&ddl, &[ORA_NAME_IN_USE]), "create table")?;
        self.forget_columns();
        Ok(())
    }

    /// The table appends land in: staging during an overwrite.
    fn effective(&self) -> (&str, &str) {
        if self.config.write.is_overwrite() {
            (&self.staging, &self.staging_quoted)
        } else {
            (&self.target, &self.target_quoted)
        }
    }

    fn table_exists(&self, conn: &Connection, table: &str) -> Result<bool, FaucetError> {
        let (owner, name) = dictionary_binds(table)?;
        let n: i64 = conn
            .query_row_as(TABLE_EXISTS_SQL, &[&owner, &name])
            .map_err(|e| sink_err("table probe", &e))?;
        Ok(n > 0)
    }

    /// Tables named like a tokened staging of the target (any run's).
    fn tokened_staging(&self, conn: &Connection) -> Result<Vec<String>, FaucetError> {
        let (owner, name) = dictionary_binds(&self.target)?;
        let name = crate::plan::staging_base(&name);
        let pattern = format!(
            "{}%",
            faucet_core::idempotency::like_literal(
                &faucet_core::idempotency::overwrite_staging_prefix(&name),
                '\\'
            )
        );
        let rows = conn
            .query_as::<String>(TOKENED_STAGING_SQL, &[&owner, &pattern])
            .map_err(|e| sink_err("list staging", &e))?;
        let mut out = Vec::new();
        for r in rows {
            let t = r.map_err(|e| sink_err("list staging", &e))?;
            if faucet_core::idempotency::overwrite_staging_token(&name, &t).is_some() {
                out.push(t);
            }
        }
        Ok(out)
    }

    /// At a tokened begin: drop the untokened staging an earlier release (or
    /// a run without a token) left, and every tokened staging another run
    /// abandoned ([`faucet_core::idempotency::abandoned_overwrite_staging`]).
    /// A live run's staging and this run's own are never touched.
    fn sweep_staging(&self, conn: &Connection) -> Result<(), FaucetError> {
        if self.overwrite_run.is_none() {
            return Ok(());
        }
        let legacy = staging_table_name(&self.target, None);
        exec(
            conn,
            &drop_table_sql(&quote_table_oracle(&legacy)?),
            "drop stale staging",
        )?;
        let (owner, name) = dictionary_binds(&self.target)?;
        let name = crate::plan::staging_base(&name);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        for t in self.tokened_staging(conn)? {
            if faucet_core::idempotency::abandoned_overwrite_staging(
                &name,
                &t,
                self.overwrite_run.as_deref(),
                now,
            ) {
                let table = qualify(owner.as_deref(), &t);
                tracing::warn!(staging = %table, "oracle overwrite: dropping staging an earlier run abandoned");
                exec(
                    conn,
                    &drop_table_sql(&quote_table_oracle(&table)?),
                    "drop abandoned staging",
                )?;
            }
        }
        Ok(())
    }

    /// Refuse an overwrite of a table other tables reference by foreign key.
    fn refuse_referenced_target(&self, conn: &Connection) -> Result<(), FaucetError> {
        let (owner, name) = dictionary_binds(&self.target)?;
        let rows = conn
            .query_as::<String>(REFERENCING_TABLES_SQL, &[&owner, &name])
            .map_err(|e| sink_err("foreign-key probe", &e))?;
        let mut referenced_by = Vec::new();
        for r in rows {
            referenced_by.push(r.map_err(|e| sink_err("foreign-key probe", &e))?);
        }
        if referenced_by.is_empty() {
            Ok(())
        } else {
            Err(referenced_overwrite_error(&self.target, &referenced_by))
        }
    }

    fn load_columns(&self, conn: &Connection, table: &str) -> Result<Vec<ColumnInfo>, FaucetError> {
        let (owner, name) = dictionary_binds(table)?;
        let rows = conn
            .query_as::<ColumnRow>(COLUMNS_SQL, &[&owner, &name])
            .map_err(|e| sink_err("column discovery", &e))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(column_from_row(
                r.map_err(|e| sink_err("column discovery", &e))?,
            ));
        }
        Ok(out)
    }

    /// Writable columns of the effective table, discovered once.
    fn columns(&self, conn: &Connection) -> Result<Vec<ColumnInfo>, FaucetError> {
        if let Some(c) = self.columns.lock().expect("columns mutex").clone() {
            return Ok(c);
        }
        let (table, _) = self.effective();
        let cols = self.load_columns(conn, table)?;
        if cols.is_empty() {
            return Err(FaucetError::Sink(format!(
                "oracle table {table:?} does not exist or has no columns"
            )));
        }
        *self.columns.lock().expect("columns mutex") = Some(cols.clone());
        Ok(cols)
    }

    fn forget_columns(&self) {
        *self.columns.lock().expect("columns mutex") = None;
    }

    /// Create the `json_column` table up front (its shape is fixed).
    fn create_json_table(&self, conn: &Connection) -> Result<(), FaucetError> {
        let OracleColumnMapping::JsonColumn { column } = &self.config.column_mapping else {
            return Ok(());
        };
        if !self.config.create_table || self.table_exists(conn, &self.target)? {
            return Ok(());
        }
        let ddl = create_json_table_sql(&self.target_quoted, column)?;
        exec(conn, &ignoring(&ddl, &[ORA_NAME_IN_USE]), "create table")
    }

    /// Make sure the effective table exists before the first write, creating
    /// it from the page's inferred columns in `auto_columns` mode.
    fn ensure_table_ready(&self, conn: &Connection, records: &[Value]) -> Result<(), FaucetError> {
        if self.ready.load(Ordering::Relaxed) {
            return Ok(());
        }
        let (table, quoted) = self.effective();
        if self.table_exists(conn, table)? {
            self.ready.store(true, Ordering::Relaxed);
            return Ok(());
        }
        if !self.config.create_table {
            return Err(faucet_core::missing_target_error("oracle sink", table));
        }
        // Begin cloned an existing target into staging: never re-create a
        // staging another run dropped from this page.
        if self.config.write.is_overwrite() && self.table_exists(conn, &self.target)? {
            return Err(faucet_common_sql::missing_overwrite_staging_error(
                "oracle", table,
            ));
        }
        let planned = match &self.config.column_mapping {
            OracleColumnMapping::JsonColumn { column } => {
                Some(create_json_table_sql(quoted, column)?)
            }
            OracleColumnMapping::AutoColumns { .. } => {
                let key: &[String] = if self.config.write.dedups_by_key() {
                    &self.config.write.key
                } else {
                    &[]
                };
                let declared = self.declared.get();
                let fits = |t: &faucet_core::LogicalType, v: &Value| {
                    faucet_common_sql::SqlDialect::declared_fits(
                        &faucet_common_sql::dialects::Oracle,
                        t,
                        v,
                    )
                };
                faucet_core::plan_table_declared_with(records, key, declared.as_ref(), &fits)
                    .map(|c| create_table_sql(quoted, &c, key))
                    .transpose()?
            }
        };
        let Some(ddl) = planned else {
            return Ok(());
        };
        exec(conn, &ignoring(&ddl, &[ORA_NAME_IN_USE]), "create table")?;
        self.forget_columns();
        self.ready.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Resolve the column list, bind kinds and encoded rows for a chunk.
    /// Per-row encoding failures are returned alongside, by chunk index.
    fn prepare(&self, conn: &Connection, chunk: &[Value]) -> Result<PreparedRows, FaucetError> {
        let info = match &self.config.column_mapping {
            OracleColumnMapping::AutoColumns { .. } => self.columns(conn)?,
            OracleColumnMapping::JsonColumn { .. } => Vec::new(),
        };
        prepare_rows(&self.config.column_mapping, &info, chunk)
    }

    fn chunks<'a>(&self, records: &'a [Value]) -> Vec<&'a [Value]> {
        match self.config.batch_size {
            0 => vec![records],
            n => records.chunks(n).collect(),
        }
    }

    /// Insert `records` into the effective table (no commit). In `partial`
    /// mode, returns a per-record error message instead of failing.
    fn append(
        &self,
        conn: &Connection,
        records: &[Value],
        partial: bool,
    ) -> Result<AppendOutcome, FaucetError> {
        let mut outcomes = vec![None; records.len()];
        let mut skipped = 0;
        let mut base = 0;
        for chunk in self.chunks(records) {
            let (cols, kinds, rows) = self.prepare(conn, chunk)?;
            if cols.is_empty() {
                if !self.drops_unknown() {
                    return Err(no_columns_error(self.effective().1, chunk));
                }
                skipped += chunk.len();
                base += chunk.len();
                continue;
            }
            let mut positions = Vec::with_capacity(rows.len());
            let mut good = Vec::with_capacity(rows.len());
            for (i, encoded) in rows {
                match encoded {
                    Ok(v) => {
                        positions.push(i);
                        good.push(v);
                    }
                    Err(msg) if partial => outcomes[base + i] = Some(msg),
                    Err(msg) => {
                        return Err(FaucetError::Sink(format!("oracle row {}: {msg}", base + i)));
                    }
                }
            }
            let sql = insert_sql(self.effective().1, &cols)?;
            for (offset, msg) in run_batch(conn, &sql, &kinds, &good, partial)? {
                if let Some(&pos) = positions.get(offset) {
                    outcomes[base + pos] = Some(msg);
                }
            }
            base += chunk.len();
        }
        Ok(AppendOutcome {
            messages: outcomes,
            skipped,
        })
    }

    /// Apply a planned upsert/delete batch (no commit).
    /// In `partial` mode a row that cannot be encoded or that the server
    /// rejects is reported by key and the rest apply.
    fn apply_plan(
        &self,
        conn: &Connection,
        plan: &WritePlan,
        partial: bool,
    ) -> Result<KeyedApply, FaucetError> {
        let info = self.columns(conn)?;
        let names: Vec<String> = info.iter().map(|c| c.name.clone()).collect();
        let key = &fold_names(&self.config.write.key, &names);
        let mut out = KeyedApply::default();
        // One MERGE per set of carried columns, so an absent column is left
        // untouched rather than set to NULL (SQL-10).
        let groups = upsert_groups(&self.chunks(&plan.upserts), &insertable_names(&info));
        for chunk in &groups {
            let (cols, kinds, rows) = self.prepare(conn, chunk)?;
            if cols.is_empty() {
                if !self.drops_unknown() {
                    return Err(no_columns_error(&self.target_quoted, chunk));
                }
                out.skipped += chunk.len();
                continue;
            }
            let row_key = |i: usize| faucet_core::write_mode::record_key(&chunk[i], key);
            let mut positions = Vec::with_capacity(rows.len());
            let mut good = Vec::with_capacity(rows.len());
            for (i, r) in rows {
                match r {
                    Ok(v) => {
                        positions.push(i);
                        good.push(v);
                    }
                    Err(m) if partial => out.failed.push((row_key(i), m)),
                    Err(m) => {
                        return Err(FaucetError::Sink(format!("oracle upsert row {i}: {m}")));
                    }
                }
            }
            let sql = merge_sql(&self.target_quoted, key, &cols)?;
            if partial {
                let rejected = run_merge_partial(conn, &sql, &kinds, &good)?;
                out.affected += good.len() - rejected.len();
                for (offset, msg) in rejected {
                    out.failed.push((row_key(positions[offset]), msg));
                }
            } else {
                run_merge(conn, &sql, &kinds, &good)?;
                out.affected += good.len();
            }
        }
        if !plan.deletes.is_empty() {
            let info = self.columns(conn)?;
            let kinds: Vec<BindKind> = key
                .iter()
                .map(|k| {
                    info.iter()
                        .find(|c| &c.name == k)
                        .map(BindKind::for_column)
                        .ok_or_else(|| {
                            FaucetError::Sink(format!(
                                "oracle delete: key column {k:?} does not exist"
                            ))
                        })
                })
                .collect::<Result<_, _>>()?;
            let sql = delete_sql(&self.target_quoted, key)?;
            let per = if self.config.batch_size == 0 {
                plan.deletes.len()
            } else {
                self.config.batch_size
            };
            for chunk in plan.deletes.chunks(per) {
                let mut positions = Vec::with_capacity(chunk.len());
                let mut good = Vec::with_capacity(chunk.len());
                for (i, kt) in chunk.iter().enumerate() {
                    let encoded =
                        kt.0.iter()
                            .zip(&kinds)
                            .map(|((_, v), k)| crate::plan::value_to_text(v, *k))
                            .collect::<Result<Vec<_>, _>>();
                    match encoded {
                        Ok(v) => {
                            positions.push(i);
                            good.push(v);
                        }
                        Err(m) if partial => {
                            out.failed
                                .push((Some(kt.clone()), format!("delete key: {m}")));
                        }
                        Err(m) => {
                            return Err(FaucetError::Sink(format!("oracle delete key: {m}")));
                        }
                    }
                }
                let rejected = run_batch(conn, &sql, &kinds, &good, partial)?;
                out.affected += good.len() - rejected.len();
                for (offset, msg) in rejected {
                    out.failed
                        .push((Some(chunk[positions[offset]].clone()), msg));
                }
            }
        }
        Ok(out)
    }

    fn drops_unknown(&self) -> bool {
        drops_unknown(&self.config.column_mapping)
    }

    /// The page with record keys (and the write `key`) mapped onto the table's
    /// columns through the unquoted-identifier fallback (SQL-17).
    fn fold_page<'a>(
        &self,
        conn: &Connection,
        records: &'a [Value],
    ) -> Result<(std::borrow::Cow<'a, [Value]>, faucet_core::WriteSpec), FaucetError> {
        let names: Vec<String> = match (&self.config.column_mapping, records.is_empty()) {
            (OracleColumnMapping::AutoColumns { .. }, false) => {
                self.columns(conn)?.into_iter().map(|c| c.name).collect()
            }
            _ => Vec::new(),
        };
        Ok(fold_page(
            &self.config.column_mapping,
            &names,
            records,
            &self.config.write,
        ))
    }

    fn plan(
        &self,
        records: &[Value],
        spec: &faucet_core::WriteSpec,
    ) -> Result<Vec<WritePlan>, FaucetError> {
        if let Some((idx, msg)) = faucet_core::key_failures(records, spec).first() {
            return Err(FaucetError::Sink(format!(
                "oracle {}: row {idx}: {msg}",
                self.config.write.write_mode.as_str()
            )));
        }
        Ok(faucet_core::write_mode::plan_writes_runs_with(
            records,
            spec,
            faucet_core::write_mode::text_fold_exact,
        ))
    }

    /// Apply a page's keyed runs in page order (R59/R60): keys that the
    /// database may treat as equal never share a run, and a delete and a later
    /// upsert of one row run as written.
    fn apply_plans(
        &self,
        conn: &Connection,
        plans: &[WritePlan],
        partial: bool,
    ) -> Result<KeyedApply, FaucetError> {
        let mut out = KeyedApply::default();
        for plan in plans {
            let one = self.apply_plan(conn, plan, partial)?;
            out.affected += one.affected;
            out.skipped += one.skipped;
            out.failed.extend(one.failed);
        }
        Ok(out)
    }

    fn ensure_token_table(&self, conn: &Connection) -> Result<(), FaucetError> {
        exec(
            conn,
            &ignoring(&token_table_ddl(&self.token_table), &[ORA_NAME_IN_USE]),
            "create watermark table",
        )
    }

    fn read_token(&self, conn: &Connection, scope: &str) -> Result<Option<String>, FaucetError> {
        let width = crate::plan::SCOPE_COL_WIDTH;
        let keys = std::iter::once(faucet_core::idempotency::scope_key(scope, width))
            .chain(faucet_core::idempotency::legacy_scope_key(scope, width));
        for key in keys {
            let rows = conn
                .query_as::<String>(&token_select_sql(&self.token_table), &[&key])
                .map_err(|e| sink_err("watermark read", &e))?;
            if let Some(token) = rows
                .into_iter()
                .next()
                .transpose()
                .map_err(|e| sink_err("watermark read", &e))?
            {
                return Ok(Some(token));
            }
        }
        Ok(None)
    }

    /// Insert a legacy token or raise a lower one, in one advance-only `MERGE`.
    fn adopt_token_row(
        &self,
        conn: &Connection,
        scope: &str,
        token: &str,
    ) -> Result<(), FaucetError> {
        let scope = faucet_core::idempotency::scope_key(scope, crate::plan::SCOPE_COL_WIDTH);
        let token = token.to_string();
        let clob = OracleType::CLOB;
        conn.execute(
            &faucet_common_sql::dialects::oracle::token_adopt_sql(&self.token_table),
            &[&scope, &(&token, &clob)],
        )
        .map_err(|e| sink_err("watermark adopt", &e))?;
        Ok(())
    }

    fn write_token(&self, conn: &Connection, scope: &str, token: &str) -> Result<(), FaucetError> {
        let scope_in = scope;
        let scope = faucet_core::idempotency::scope_key(scope, crate::plan::SCOPE_COL_WIDTH);
        let token = token.to_string();
        let clob = OracleType::CLOB;
        conn.execute(
            &token_merge_sql(&self.token_table),
            &[&scope, &(&token, &clob)],
        )
        .map_err(|e| sink_err("watermark write", &e))?;
        if let Some(legacy) =
            faucet_core::idempotency::legacy_scope_key(scope_in, crate::plan::SCOPE_COL_WIDTH)
        {
            conn.execute(&token_delete_sql(&self.token_table), &[&legacy])
                .map_err(|e| sink_err("watermark write", &e))?;
        }
        Ok(())
    }
}

/// The table to write: `table` as written, or its upper-case form when only
/// that exists (created with unquoted DDL, SQL-17) — so a missing lower-case
/// name is not created as a shadow table nobody reads.
async fn resolve_table(
    pool: &OraclePool,
    timeout: Option<Duration>,
    table: String,
) -> Result<String, FaucetError> {
    if table == table.to_uppercase() {
        return Ok(table);
    }
    let pool = pool.clone();
    blocking(move || {
        let conn = checkout(&pool, Side::Sink, timeout)?;
        let exists = |t: &str| -> Result<bool, FaucetError> {
            let (owner, name) = dictionary_binds(t)?;
            let n: i64 = conn
                .query_row_as(TABLE_EXISTS_SQL, &[&owner, &name])
                .map_err(|e| sink_err("table probe", &e))?;
            Ok(n > 0)
        };
        let exact = exists(&table)?;
        let upper = !exact && exists(&table.to_uppercase())?;
        Ok(pick_table(&table, exact, upper))
    })
    .await
}

impl OracleSink {
    /// Validate, connect, and (in `json_column` mode) create the table.
    pub async fn new(config: OracleSinkConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let config = config.normalized();
        let pool = connect_pool(&config.connection, config.max_connections).await?;
        let timeout = call_timeout(config.statement_timeout_secs);
        let target = resolve_table(&pool, timeout, config.table.clone()).await?;
        let staging = staging_table_name(&target, None);
        let inner = Inner {
            target_quoted: quote_table_oracle(&target)?,
            staging_quoted: quote_table_oracle(&staging)?,
            overwrite_run: None,
            token_table: token_table(&target)?,
            pool,
            timeout,
            target,
            staging,
            config,
            columns: Mutex::new(None),
            ready: AtomicBool::new(false),
            declared: faucet_core::DeclaredSlot::new(),
        };
        let driver = OracleDriver {
            inner: Arc::new(inner),
        };
        let setup = faucet_core::CallSlot::new(driver.call_context());
        driver
            .run(&setup, "create_table", |i| {
                let conn = i.conn()?;
                i.create_json_table(&conn)
            })
            .await?;
        Ok(Self {
            inner: DriverSink::new(driver),
        })
    }

    /// Join the overwrite run `token`
    /// ([`faucet_core::idempotency::OVERWRITE_RUN_KEY`]): every instance of
    /// one run (begin, writers, commit) stages in `<table>__faucet_ovw_<token>`,
    /// so a concurrent overwrite run of the same table neither drops nor
    /// shares it.
    pub fn with_overwrite_run(mut self, token: &str) -> Result<Self, FaucetError> {
        faucet_core::idempotency::check_overwrite_run_token(token)?;
        let inner = Arc::get_mut(&mut self.inner.driver_mut().inner).ok_or_else(|| {
            FaucetError::Config("oracle sink: join an overwrite run before the first write".into())
        })?;
        inner.staging = staging_table_name(&inner.target, Some(token));
        inner.staging_quoted = quote_table_oracle(&inner.staging)?;
        inner.overwrite_run = Some(token.to_string());
        Ok(self)
    }
}

#[async_trait]
impl Sink for OracleSink {
    faucet_core::forward_sink!(inner);
}

impl OracleDriver {
    /// The watermark row key for `scope` on this destination (R321).
    fn token_key(&self, scope: &str) -> String {
        faucet_core::idempotency::token_store_scope(scope, Some(&SinkDriver::dataset_uri(self)))
    }

    /// Whether records land whole in one JSON column (no per-field columns,
    /// so no schema to report, evolve or key on).
    fn json_column(&self) -> bool {
        matches!(
            self.inner.config.column_mapping,
            OracleColumnMapping::JsonColumn { .. }
        )
    }

    /// Run `f` on the blocking pool as one backend call named `op` (#880):
    /// the run's deadline ends the wait promptly; the session's statement
    /// timeout bounds the blocking work itself.
    async fn run<T, F>(&self, calls: &CallSlot, op: &'static str, f: F) -> Result<T, FaucetError>
    where
        F: FnOnce(&Inner) -> Result<T, FaucetError> + Send + 'static,
        T: Send + 'static,
    {
        let inner = self.inner.clone();
        calls.call_once(op, blocking(move || f(&inner))).await
    }

    /// Record keys are identifiers only in `auto_columns` mode; a JSON payload
    /// is stored verbatim.
    fn cased(&self, records: &[Value]) -> Vec<Value> {
        let cfg = &self.inner.config;
        let upper = cfg.identifier_case == IdentifierCase::Upper
            && matches!(cfg.column_mapping, OracleColumnMapping::AutoColumns { .. });
        case_records(records, upper).into_owned()
    }

    /// The rows written and the rows skipped under `on_unknown_field: drop`.
    async fn write_page(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<(usize, usize), FaucetError> {
        if records.is_empty() {
            return Ok((0, 0));
        }
        let records = self.cased(records);
        self.run(calls, "write_batch", move |i| {
            let conn = i.conn()?;
            i.ensure_table_ready(&conn, &records)?;
            let (records, spec) = i.fold_page(&conn, &records)?;
            if i.is_keyed() {
                let plan = i.plan(&records, &spec)?;
                return in_transaction(&conn, |c| i.apply_plans(c, &plan, false))
                    .map(|o| (o.affected, o.skipped));
            }
            in_transaction(&conn, |c| {
                i.append(c, &records, false)
                    .map(|o| (records.len() - o.skipped, o.skipped))
            })
        })
        .await
    }

    /// Per-row outcomes and the rows skipped under `on_unknown_field: drop`.
    async fn write_partial(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<(Vec<RowOutcome>, usize), FaucetError> {
        if records.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let records = self.cased(records);
        let mode = self.inner.config.write.write_mode.as_str();
        let messages = self
            .run(calls, "write_batch_partial", move |i| {
                let conn = i.conn()?;
                i.ensure_table_ready(&conn, &records)?;
                let (records, spec) = i.fold_page(&conn, &records)?;
                if i.is_keyed() {
                    let failed = faucet_core::key_failures(&records, &spec);
                    let plans = faucet_core::write_mode::plan_writes_runs_with(
                        &records,
                        &spec,
                        faucet_core::write_mode::text_fold_exact,
                    );
                    let applied = in_transaction(&conn, |c| i.apply_plans(c, &plans, true))?;
                    let messages = keyed_messages(&records, &spec.key, failed, &applied.failed);
                    return Ok((messages, applied.skipped));
                }
                in_transaction(&conn, |c| i.append(c, &records, true))
                    .map(|o| (o.messages, o.skipped))
            })
            .await?;
        let (messages, skipped) = messages;
        let outcomes = messages
            .into_iter()
            .map(|m| match m {
                None => Ok(()),
                Some(msg) => Err(FaucetError::Sink(format!("oracle {mode}: {msg}"))),
            })
            .collect();
        Ok((outcomes, skipped))
    }

    /// A keyed page accepts one row per planned write and coalesces the rest;
    /// rows dropped under `on_unknown_field: drop` are skipped.
    fn report(&self, offered: usize, written: usize, skipped: usize) -> WriteReport {
        if self.inner.config.write.dedups_by_key() {
            WriteReport::keyed(offered - skipped, written).with_skipped(skipped)
        } else {
            WriteReport::accepted(written).with_skipped(skipped)
        }
    }
}

#[async_trait]
impl SinkDriver for OracleDriver {
    fn connector_name(&self) -> &'static str {
        "oracle"
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(OracleSinkConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        format!(
            "{}?table={}",
            self.inner.config.connection.display_uri(),
            self.inner.config.table
        )
    }

    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &CheckContext,
    ) -> Result<CheckReport, FaucetError> {
        let started = std::time::Instant::now();
        let probe = self.run(calls, "check", |i| {
            let conn = i.conn()?;
            let exists = i.table_exists(&conn, &i.target)?;
            Ok(exists || i.config.create_table)
        });
        let hint = "check the connection settings / credentials and that the listener is reachable";
        let probes = match tokio::time::timeout(ctx.timeout, probe).await {
            Ok(Ok(ready)) => {
                let target = if ready {
                    Probe::pass("target", started.elapsed())
                } else {
                    Probe::fail_hint(
                        "target",
                        started.elapsed(),
                        format!("table {:?} does not exist", self.inner.target),
                        "create it, or set `create_table: true`",
                    )
                };
                vec![Probe::pass("connect", started.elapsed()), target]
            }
            Ok(Err(e)) => vec![Probe::fail_hint(
                "connect",
                started.elapsed(),
                e.to_string(),
                hint,
            )],
            Err(_) => vec![Probe::fail_hint(
                "connect",
                started.elapsed(),
                "timed out",
                hint,
            )],
        };
        Ok(CheckReport { probes })
    }

    async fn write(
        &self,
        calls: &CallSlot,
        rows: &[Value],
        policy: RowPolicy,
    ) -> Result<PageWrite, FaucetError> {
        match policy {
            RowPolicy::PerRow => {
                let (outcomes, skipped) = self.write_partial(calls, rows).await?;
                let mut page = PageWrite::from_outcomes(outcomes);
                page.report =
                    WriteReport::accepted(page.report.accepted - skipped).with_skipped(skipped);
                Ok(page)
            }
            _ => {
                let (n, skipped) = self.write_page(calls, rows).await?;
                Ok(PageWrite::reported(self.report(rows.len(), n, skipped)))
            }
        }
    }

    fn write_modes(&self) -> &'static [WriteMode] {
        if self.json_column() {
            &[WriteMode::Append, WriteMode::Overwrite]
        } else {
            &[
                WriteMode::Append,
                WriteMode::Upsert,
                WriteMode::Delete,
                WriteMode::Overwrite,
            ]
        }
    }

    fn dedups_by_key(&self) -> bool {
        self.inner.config.write.dedups_by_key()
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.inner.config.batch_atomicity()
    }

    fn staging(&self) -> Option<&dyn StagingDriver> {
        Some(self)
    }

    fn commit_tokens(&self) -> Option<&dyn CommitTokenDriver> {
        Some(self)
    }

    fn schema(&self) -> Option<&dyn SchemaDriver> {
        (!self.json_column()).then_some(self as &dyn SchemaDriver)
    }

    fn capabilities(&self, derived: faucet_core::Capabilities) -> faucet_core::Capabilities {
        let json = self.json_column();
        let builder = derived.to_builder();
        let builder = if json {
            builder
                .schema_evolution(false)
                .schema_report(faucet_core::SchemaReport::Schemaless)
        } else {
            builder
        };
        builder
            .declared_types(
                self.inner.config.create_table
                    && matches!(
                        self.inner.config.column_mapping,
                        OracleColumnMapping::AutoColumns { .. }
                    ),
            )
            .build()
    }

    fn set_declared_columns(&self, columns: faucet_core::DeclaredColumns) {
        let cfg = &self.inner.config;
        let upper = cfg.identifier_case == IdentifierCase::Upper
            && matches!(cfg.column_mapping, OracleColumnMapping::AutoColumns { .. });
        let columns = if upper {
            columns.renamed(str::to_uppercase)
        } else {
            columns
        };
        self.inner.declared.set(columns);
    }

    /// A run that wrote nothing creates the declared target (#955); an
    /// overwrite creates its staging, which the commit publishes (#975).
    async fn complete_run(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        if !self.inner.creates_declared() {
            return Ok(());
        }
        self.run(calls, "complete_run", |i| {
            let conn = i.conn()?;
            i.create_declared(&conn)
        })
        .await
    }
}

#[async_trait]
impl StagingDriver for OracleDriver {
    fn active(&self) -> bool {
        self.inner.config.write.is_overwrite()
    }

    /// Drop any leftover staging, then clone the target's structure into a
    /// fresh staging table. A first run (no target, `create_table: true`)
    /// leaves staging to be created from the first page.
    async fn stage(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.run(calls, "begin_overwrite", |i| {
            let conn = i.conn()?;
            exec(&conn, &drop_table_sql(&i.staging_quoted), "drop staging")?;
            i.sweep_staging(&conn)?;
            i.forget_columns();
            i.ready.store(false, Ordering::Relaxed);
            let exists = i.table_exists(&conn, &i.target)?;
            if !exists && i.config.create_table {
                return Ok(());
            }
            if !exists {
                return Err(faucet_core::missing_target_error("oracle sink", &i.target));
            }
            // Before any row is staged: the swap's `DELETE FROM target` would
            // cascade into (or be blocked by) referencing tables.
            i.refuse_referenced_target(&conn)?;
            exec(
                &conn,
                &clone_table_sql(&i.staging_quoted, &i.target_quoted),
                "create staging",
            )?;
            let target_cols = i.load_columns(&conn, &i.target)?;
            for sql in staging_fixups_sql(&i.staging_quoted, &target_cols)? {
                exec(&conn, &sql, "staging defaults")?;
            }
            Ok(())
        })
        .await
    }

    /// Replace the target's rows with staging's in one transaction (readers see
    /// the old rows until commit), then drop staging. A first run renames
    /// staging into place.
    async fn publish(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.run(calls, "commit_overwrite", |i| {
            let conn = i.conn()?;
            if !i.table_exists(&conn, &i.target)? {
                if !i.table_exists(&conn, &i.staging)? && i.creates_declared() {
                    i.create_declared(&conn)?;
                }
                if i.table_exists(&conn, &i.staging)? {
                    exec(
                        &conn,
                        &rename_sql(&i.staging_quoted, &i.target)?,
                        "publish staging",
                    )?;
                }
                return Ok(());
            }
            // Again at the swap: a foreign key may have been added mid-run.
            i.refuse_referenced_target(&conn)?;
            let target_cols = i.load_columns(&conn, &i.target)?;
            let swap = overwrite_swap_sql(&i.target_quoted, &i.staging_quoted, &target_cols)?;
            // The swap copies the whole table in one round trip each; the
            // per-call statement timeout is for page writes, not this.
            conn.set_call_timeout(None)
                .map_err(|e| sink_err("set call timeout", &e))?;
            in_transaction(&conn, |c| {
                for sql in &swap {
                    exec(c, sql, "overwrite swap")?;
                }
                Ok(())
            })?;
            // The swap committed: a failed scratch drop must not fail the run
            // (a retry would redo a finished overwrite). The next begin drops it.
            if let Err(e) = exec(&conn, &drop_table_sql(&i.staging_quoted), "drop staging") {
                faucet_common_sql::note_scratch_left("oracle", &i.staging_quoted, &e);
            }
            Ok(())
        })
        .await
    }

    async fn discard(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.run(calls, "abort_overwrite", |i| {
            let conn = i.conn()?;
            exec(&conn, &drop_table_sql(&i.staging_quoted), "drop staging")
        })
        .await
    }

    /// Whether this run's staging exists (read-only); without a run token
    /// (the `faucet status` probe) the untokened staging or any run's.
    async fn staged(&self, calls: &CallSlot) -> Result<bool, FaucetError> {
        self.run(calls, "overwrite_staging_exists", |i| {
            let conn = i.conn()?;
            if i.table_exists(&conn, &i.staging)? {
                return Ok(true);
            }
            Ok(i.overwrite_run.is_none() && !i.tokened_staging(&conn)?.is_empty())
        })
        .await
    }
}

#[async_trait]
impl CommitTokenDriver for OracleDriver {
    /// The destination qualifies the watermark key (R321).
    fn token_qualifier(&self) -> Option<String> {
        Some(SinkDriver::dataset_uri(self))
    }

    async fn last_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        let scope = self.token_key(scope);
        self.run(calls, "last_committed_token", move |i| {
            let conn = i.conn()?;
            i.ensure_token_table(&conn)?;
            i.read_token(&conn, &scope)
        })
        .await
    }

    async fn legacy_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        let scope = scope.to_string();
        self.run(calls, "last_committed_token", move |i| {
            let conn = i.conn()?;
            i.ensure_token_table(&conn)?;
            i.read_token(&conn, &scope)
        })
        .await
    }

    async fn adopt_token(
        &self,
        calls: &CallSlot,
        scope: &str,
        legacy_token: &str,
    ) -> Result<(), FaucetError> {
        let (key, legacy) = (self.token_key(scope), legacy_token.to_string());
        self.run(calls, "write_batch_idempotent", move |i| {
            let conn = i.conn()?;
            i.ensure_token_table(&conn)?;
            i.adopt_token_row(&conn, &key, &legacy)?;
            conn.commit()
                .map_err(|e| sink_err("watermark adopt commit", &e))
        })
        .await
    }

    async fn write_with_token(
        &self,
        calls: &CallSlot,
        rows: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<WriteReport, FaucetError> {
        let offered = rows.len();
        let records = self.cased(rows);
        let (scope, token) = (self.token_key(scope), token.to_string());
        let n = self
            .run(calls, "write_batch_idempotent", move |i| {
                let conn = i.conn()?;
                if !records.is_empty() {
                    i.ensure_table_ready(&conn, &records)?;
                }
                i.ensure_token_table(&conn)?;
                let (records, spec) = if records.is_empty() {
                    (
                        std::borrow::Cow::Borrowed(records.as_slice()),
                        i.config.write.clone(),
                    )
                } else {
                    i.fold_page(&conn, &records)?
                };
                let plan = if i.is_keyed() {
                    Some(i.plan(&records, &spec)?)
                } else {
                    None
                };
                in_transaction(&conn, |c| {
                    let n = match &plan {
                        Some(p) => i
                            .apply_plans(c, p, false)
                            .map(|o| (o.affected, o.skipped))?,
                        None if records.is_empty() => (0, 0),
                        None => i
                            .append(c, &records, false)
                            .map(|o| (records.len() - o.skipped, o.skipped))?,
                    };
                    i.write_token(c, &scope, &token)?;
                    Ok(n)
                })
            })
            .await?;
        Ok(self.report(offered, n.0, n.1))
    }
}

#[async_trait]
impl SchemaDriver for OracleDriver {
    fn column_matching(&self) -> faucet_core::ColumnMatching {
        faucet_core::ColumnMatching::UpperFold
    }

    async fn current_schema(&self, calls: &CallSlot) -> Result<Option<Value>, FaucetError> {
        self.run(calls, "current_schema", |i| {
            let conn = i.conn()?;
            let cols = i.load_columns(&conn, &i.target)?;
            Ok((!cols.is_empty()).then(|| schema_from_columns(&cols)))
        })
        .await
    }

    fn evolvable(&self) -> bool {
        true
    }

    async fn evolve(
        &self,
        calls: &CallSlot,
        evolution: &faucet_core::SchemaEvolution,
    ) -> Result<(), FaucetError> {
        let evolution = evolution.clone();
        self.run(calls, "evolve_schema", move |i| {
            let conn = i.conn()?;
            let base = |c: &faucet_core::ColumnChange| {
                faucet_core::json_schema_base_type(&c.to).unwrap_or(faucet_core::SqlBaseType::Text)
            };
            for c in &evolution.additions {
                exec(
                    &conn,
                    &add_column_sql(&i.target_quoted, &c.name, base(c))?,
                    "add column",
                )?;
            }
            for c in &evolution.widenings {
                exec(
                    &conn,
                    &widen_column_sql(&i.target_quoted, &c.name, base(c))?,
                    "widen column",
                )?;
            }
            for col in &evolution.relax_nullability {
                exec(
                    &conn,
                    &relax_null_sql(&i.target_quoted, col)?,
                    "relax not null",
                )?;
            }
            i.forget_columns();
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_ora_00001_re_runs_a_merge() {
        assert!(is_unique_violation(Some(1)));
        assert!(!is_unique_violation(Some(2290)));
        assert!(!is_unique_violation(None));
    }
}
