//! DuckDB sink implementation — the one module that performs I/O.
//!
//! `duckdb` is synchronous, so every write runs inside
//! [`tokio::task::spawn_blocking`]. Each `write_batch` is applied as one
//! `BEGIN`/`COMMIT` transaction of `batch_size`-row multi-row `INSERT`s
//! (rolled back on error). The sink is append-only; keyed upsert and an
//! Arrow-native columnar fast path are tracked as follow-ups.

use crate::config::{DuckdbColumnMapping, DuckdbSinkConfig};
use async_trait::async_trait;
use duckdb::types::Value as DuckValue;
use duckdb::{AccessMode, Config, Connection};
use faucet_common_sql::dialects::Duckdb;
use faucet_common_sql::{SqlDialect, SqlSinkEngine, Statement, TableColumn, TableTarget};
use faucet_core::driver::{DriverSink, PageWrite, RowPolicy, SinkDriver};
use faucet_core::{CallSlot, FaucetError};

use serde_json::Value;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

/// Quote a possibly schema-qualified table name, one segment at a time, so
/// `analytics.events` becomes `"analytics"."events"` rather than the single
/// identifier `"analytics.events"` (which names a table with a dot in it and can
/// never resolve). Mirrors the ClickHouse sink's `quote_table` (#456 L3).
fn quote_table(table: &str) -> String {
    faucet_common_sql::dialects::duckdb::quote_table(table)
}

/// The engine target of `table`.
fn target(table: &str) -> TableTarget {
    TableTarget::new(table, quote_table(table))
}

/// The shared SQL planning engine (#884) for an append-only DuckDB table.
fn engine() -> SqlSinkEngine<Duckdb> {
    SqlSinkEngine::new(Duckdb, faucet_core::WriteSpec::default())
}

/// The DuckDB type keyword for a [`faucet_core::SqlBaseType`] (#580): integers
/// land as `BIGINT` and floats as `DOUBLE` so a later, wider value never
/// overflows a narrower column; nested values land as JSON text.
#[cfg(test)]
fn duckdb_keyword(t: faucet_core::SqlBaseType) -> &'static str {
    Duckdb.type_name(t)
}

/// `CREATE TABLE IF NOT EXISTS` for an auto-created target (#580). JSON mode
/// stores the whole record in one column, so the page's own shape is
/// irrelevant there.
fn build_create_table_sql(
    table: &str,
    columns: &[faucet_core::PlannedColumn],
    json_column: Option<&str>,
) -> Result<String, FaucetError> {
    match json_column {
        Some(col) => Duckdb.create_json_table_sql(&target(table), col),
        None => Duckdb.create_table_sql(&target(table), columns, &[]),
    }
}

/// The bare table name of a possibly schema-qualified target, plus its schema —
/// `information_schema.columns` stores the two separately.
fn split_table(table: &str) -> (Option<&str>, &str) {
    match table.rsplit_once('.') {
        Some((schema, name)) => (Some(schema), name),
        None => (None, table),
    }
}

/// `(catalog, schema, name)` of a target written as `name`, `schema.name` or
/// `catalog.schema.name`. A missing part means the connection's current
/// database / schema, which is where an unqualified INSERT lands.
fn split_qualified(table: &str) -> (Option<&str>, Option<&str>, &str) {
    let (rest, name) = split_table(table);
    match rest {
        None => (None, None, name),
        Some(rest) => match rest.rsplit_once('.') {
            Some((catalog, schema)) => (Some(catalog), Some(schema), name),
            None => (None, Some(rest), name),
        },
    }
}

fn opt_param(v: Option<&str>) -> DuckValue {
    v.map_or(DuckValue::Null, |s| DuckValue::Text(s.to_string()))
}

/// What the sink knows about its target table within one transaction.
#[derive(Debug, Clone, Default)]
struct TableInfo {
    /// Every column in declared order, generated ones included (a field that
    /// names one is not a new column).
    columns: Vec<String>,
    /// Lower-cased names of generated columns: DuckDB rejects an `INSERT` that
    /// lists one, so they are never written (their values are dropped).
    generated: HashSet<String>,
    /// Tz-less timestamp columns, whose offset-bearing ISO strings are
    /// converted to UTC before binding.
    naive_ts: HashSet<String>,
    /// Upper-cased `data_type` per column.
    types: std::collections::HashMap<String, String>,
    /// The catalog and schema the target resolved to (where an appender
    /// writes, the same table the columns were read from).
    catalog: String,
    schema: String,
    name: String,
}

impl TableInfo {
    /// The columns a write may name, in declared order.
    fn writable(&self) -> impl Iterator<Item = &String> {
        self.columns
            .iter()
            .filter(|c| !self.generated.contains(&c.to_ascii_lowercase()))
    }
}

/// The target's columns in declared order, read from the one table an INSERT
/// into `table` resolves to — never a same-named table or view in another
/// schema or attached database.
///
/// Also returns the tz-less timestamp columns, whose offset-bearing ISO
/// strings are converted to UTC before binding, each column's type, and the
/// generated columns (found by asking DuckDB's own binder, see
/// [`generated_columns`]).
fn table_info(conn: &Connection, table: &str) -> Result<TableInfo, FaucetError> {
    let (catalog, schema, name) = split_qualified(table);
    let mut stmt = conn
        .prepare(
            "SELECT column_name, data_type, column_default, table_catalog, table_schema \
             FROM information_schema.columns \
             WHERE table_catalog = coalesce(?, current_database()) \
               AND table_schema = coalesce(?, current_schema()) \
               AND table_name = ? \
             ORDER BY ordinal_position",
        )
        .map_err(|e| FaucetError::Sink(format!("failed to query table columns: {e}")))?;
    #[allow(clippy::type_complexity)] // one catalog row, read once
    let rows: Vec<(String, String, Option<String>, String, String)> = stmt
        .query_map(
            duckdb::params_from_iter([
                opt_param(catalog),
                opt_param(schema),
                DuckValue::Text(name.to_string()),
            ]),
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        )
        .map_err(|e| FaucetError::Sink(format!("failed to query table columns: {e}")))?
        .collect::<Result<_, _>>()
        .map_err(|e| FaucetError::Sink(format!("failed to decode table columns: {e}")))?;
    let mut info = TableInfo::default();
    if let Some((_, _, _, cat, sch)) = rows.first() {
        info.catalog = cat.clone();
        info.schema = sch.clone();
    }
    info.name = name.to_string();
    let mut defaulted = Vec::new();
    for (column, ty, default, _, _) in rows {
        if is_naive_timestamp(&ty) {
            info.naive_ts.insert(column.clone());
        }
        if default.is_some() {
            defaulted.push(column.clone());
        }
        info.types.insert(column.clone(), ty.to_ascii_uppercase());
        info.columns.push(column);
    }
    info.generated = generated_columns(conn, table, &defaulted);
    Ok(info)
}

/// The generated columns among `candidates` (the columns with a default
/// expression: DuckDB's catalog shows a generated column's expression there and
/// flags nothing else, `information_schema.columns.is_generated` is always
/// NULL). Each candidate is asked of DuckDB's own binder, which refuses to
/// prepare an `INSERT` that lists a generated column ("Cannot insert into a
/// generated column"); nothing is executed. Lower-cased.
fn generated_columns(conn: &Connection, table: &str, candidates: &[String]) -> HashSet<String> {
    candidates
        .iter()
        .filter(|column| {
            let sql = format!(
                "INSERT INTO {} ({}) VALUES (NULL)",
                quote_table(table),
                faucet_core::util::quote_ident(column)
            );
            conn.prepare(&sql)
                .err()
                .is_some_and(|e| e.to_string().contains("generated column"))
        })
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// Whether the (possibly qualified) target table exists.
fn table_exists(conn: &Connection, table: &str) -> Result<bool, FaucetError> {
    let (catalog, schema, name) = split_qualified(table);
    let found: i64 = conn
        .query_row(
            "SELECT count(*) FROM duckdb_tables() \
             WHERE database_name = coalesce(?, current_database()) \
               AND schema_name = coalesce(?, current_schema()) \
               AND table_name = ?",
            duckdb::params_from_iter([
                opt_param(catalog),
                opt_param(schema),
                DuckValue::Text(name.to_string()),
            ]),
            |r| r.get(0),
        )
        .map_err(|e| FaucetError::Sink(format!("duckdb table probe failed: {e}")))?;
    Ok(found > 0)
}

/// The error for a record that matches no column of the target.
fn no_matching_column_message(
    idx: usize,
    obj: &serde_json::Map<String, Value>,
    columns: &[String],
) -> String {
    let columns: Vec<TableColumn> = columns.iter().map(TableColumn::untyped).collect();
    faucet_common_sql::no_match_message(&Duckdb, idx, obj, &columns, "")
}

/// The error for fields the target has no column for (`create_table` off).
fn missing_columns_message(table: &str, missing: &[String]) -> String {
    format!(
        "duckdb: table '{table}' has no column for field(s) {}; add them, drop the \
         fields with a transform, or set `create_table: true`",
        missing.join(", ")
    )
}

/// A sink that writes JSON records to a DuckDB table.
///
/// Built on the core sink driver (RFC 0014): `DuckdbDriver` holds the
/// blocking DuckDB I/O, and a [`DriverSink`] serves the plain, reported and
/// per-row write paths from it.
pub struct DuckdbSink {
    /// The connection (shared with the driver), for setup and inspection.
    pub(crate) conn: Arc<Mutex<Connection>>,
    inner: DriverSink<DuckdbDriver>,
}

/// The DuckDB I/O the sink driver runs on.
pub(crate) struct DuckdbDriver {
    config: DuckdbSinkConfig,
    conn: Arc<Mutex<Connection>>,
    /// The process-wide database instance this sink's connection belongs to,
    /// kept alive for as long as the sink is.
    _instance: Option<SharedInstance>,
    /// Whether the target has been confirmed present for this sink instance
    /// (#580). One check per run, not per page.
    table_ready: std::sync::atomic::AtomicBool,
    /// The source's declared columns (#955).
    declared: faucet_core::DeclaredSlot,
    /// Interrupts a write the call context cuts short, so the blocking task
    /// stops (and its transaction rolls back) instead of running on.
    interrupt: Arc<duckdb::InterruptHandle>,
}

/// One DuckDB database instance per file in this process (#789 SQL-07).
///
/// Every `Connection::open` creates a separate instance, and DuckDB's file
/// lock never conflicts inside one process, so two sinks on one file used to
/// write through two instances; whichever closed last checkpointed its own
/// view and the other's committed data disappeared. Sinks on the same file now
/// take `try_clone()`d connections of one shared instance.
static INSTANCES: std::sync::LazyLock<
    Mutex<std::collections::HashMap<std::path::PathBuf, std::sync::Weak<Mutex<Connection>>>>,
> = std::sync::LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));

/// The identity of a database file, stable whether or not it exists yet.
fn instance_key(path: &str) -> std::path::PathBuf {
    let p = std::path::Path::new(path);
    if let Ok(c) = std::fs::canonicalize(p) {
        return c;
    }
    let parent = p
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    match (std::fs::canonicalize(parent), p.file_name()) {
        (Ok(dir), Some(name)) => dir.join(name),
        _ => p.to_path_buf(),
    }
}

/// A connection to `path`, sharing the process's instance for that file.
type SharedInstance = Arc<Mutex<Connection>>;

fn connect(path: &str) -> Result<(Connection, Option<SharedInstance>), FaucetError> {
    if path == ":memory:" {
        return Ok((open(path)?, None));
    }
    let key = instance_key(path);
    let mut instances = INSTANCES
        .lock()
        .map_err(|_| FaucetError::Sink("duckdb instance registry poisoned".into()))?;
    let instance = match instances.get(&key).and_then(std::sync::Weak::upgrade) {
        Some(existing) => existing,
        None => {
            let fresh = Arc::new(Mutex::new(open(path)?));
            instances.insert(key, Arc::downgrade(&fresh));
            fresh
        }
    };
    instances.retain(|_, w| w.strong_count() > 0);
    let conn = instance
        .lock()
        .map_err(|_| FaucetError::Sink("duckdb instance mutex poisoned".into()))?
        .try_clone()
        .map_err(|e| FaucetError::Sink(format!("DuckDB connect failed ({path}): {e}")))?;
    Ok((conn, Some(instance)))
}

fn open(path: &str) -> Result<Connection, FaucetError> {
    let flags = Config::default()
        .access_mode(AccessMode::ReadWrite)
        .map_err(|e| FaucetError::Config(format!("duckdb config: {e}")))?;
    let conn = if path == ":memory:" {
        Connection::open_in_memory_with_flags(flags)
    } else {
        Connection::open_with_flags(path, flags)
    };
    conn.map_err(|e| FaucetError::Sink(format!("DuckDB open failed ({path}): {e}")))
}

/// Lock the database instance down to its own storage (#862 H-04).
fn sandbox(conn: &Connection) -> Result<(), FaucetError> {
    let setting = |name: &str| -> Result<bool, FaucetError> {
        conn.query_row(
            &format!("SELECT current_setting('{name}')::BOOLEAN"),
            [],
            |r| r.get::<_, bool>(0),
        )
        .map_err(|e| FaucetError::Config(format!("duckdb sandbox: reading {name}: {e}")))
    };
    if setting("lock_configuration")? {
        return if setting("enable_external_access")? {
            Err(FaucetError::Config(
                "duckdb sandbox: the database's configuration is locked with external access \
                 enabled"
                    .into(),
            ))
        } else {
            Ok(())
        };
    }
    conn.execute_batch(
        "SET autoinstall_known_extensions=false; SET autoload_known_extensions=false; \
         SET enable_external_access=false; SET lock_configuration=true;",
    )
    .map_err(|e| FaucetError::Config(format!("duckdb sandbox: {e}")))
}

/// Convert a JSON value into an owned DuckDB parameter value.
fn json_to_duck(v: &Value) -> DuckValue {
    match v {
        Value::Null => DuckValue::Null,
        Value::Bool(b) => DuckValue::Boolean(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                DuckValue::BigInt(i)
            } else if let Some(u) = n.as_u64() {
                DuckValue::UBigInt(u)
            } else if let Some(f) = n.as_f64() {
                DuckValue::Double(f)
            } else {
                DuckValue::Null
            }
        }
        Value::String(s) => DuckValue::Text(s.clone()),
        // Arrays/objects have no scalar SQL form — store their JSON text.
        other => DuckValue::Text(other.to_string()),
    }
}

/// Insert records as a single JSON text column via one multi-row INSERT.
fn insert_json(
    conn: &Connection,
    table: &str,
    column: &str,
    records: &[Value],
) -> Result<usize, FaucetError> {
    if records.is_empty() {
        return Ok(0);
    }
    execute_all(
        conn,
        &engine().json_insert_statements(&target(table), column, records)?,
    )?;
    Ok(records.len())
}

/// Insert records mapping top-level JSON keys onto existing table columns.
///
/// A field the table has no column for is added (typed like an auto-created
/// column) when `create_table` is on, and fails the write otherwise — never
/// dropped. Offset-bearing ISO strings bound for a tz-less `TIMESTAMP` column
/// are converted to UTC (DuckDB's text cast would drop the offset).
fn insert_auto_map(
    conn: &Connection,
    table: &str,
    records: &[Value],
    create_table: bool,
    resolved: &mut Option<Arc<TableInfo>>,
) -> Result<usize, FaucetError> {
    if records.is_empty() {
        return Ok(0);
    }
    // The table's columns are read once per transaction and again only after
    // this transaction added one.
    if resolved.is_none() {
        *resolved = Some(Arc::new(table_info(conn, table)?));
    }
    let info = Arc::clone(resolved.as_ref().expect("resolved just above"));
    if info.columns.is_empty() {
        return Err(FaucetError::Sink(format!(
            "table '{table}' has no columns or does not exist"
        )));
    }
    let missing = missing_fields(records, &info.columns);
    if !missing.is_empty() {
        if !create_table {
            return Err(FaucetError::Sink(missing_columns_message(table, &missing)));
        }
        let planned = faucet_core::plan_columns(records).unwrap_or_default();
        // A lost catalog race aborts the transaction; the caller re-runs it.
        for column in planned.iter().filter(|c| missing.contains(&c.name)) {
            conn.execute_batch(&add_column_sql(table, column))
                .map_err(|e| FaucetError::Sink(format!("duckdb ADD COLUMN failed: {e}")))?;
        }
        *resolved = None;
        return insert_auto_map(conn, table, records, false, resolved);
    }
    warn_dropped_generated(table, records, &info.generated);
    insert_rows(conn, table, records, &info, true)
}

/// Warn once per (table, generated column) that records carry a value for it.
fn warn_dropped_generated(table: &str, records: &[Value], generated: &HashSet<String>) {
    if generated.is_empty() {
        return;
    }
    static WARNED: std::sync::LazyLock<Mutex<HashSet<String>>> =
        std::sync::LazyLock::new(|| Mutex::new(HashSet::new()));
    // Once every generated column of this table has been warned about, the pass
    // over the records' keys has nothing left to do.
    if WARNED.lock().is_ok_and(|w| {
        generated
            .iter()
            .all(|g| w.contains(&format!("{table}\u{1}{g}")))
    }) {
        return;
    }
    let mut seen_here = HashSet::new();
    for key in records
        .iter()
        .filter_map(Value::as_object)
        .flat_map(|o| o.keys())
    {
        let folded = key.to_ascii_lowercase();
        if generated.contains(&folded)
            && seen_here.insert(folded.clone())
            && WARNED
                .lock()
                .map(|mut w| w.insert(format!("{table}\u{1}{folded}")))
                .unwrap_or(false)
        {
            tracing::warn!(
                table,
                column = %key,
                "duckdb: the column is generated by the table; its values are dropped \
                 (warned once per column)"
            );
        }
    }
}

fn is_naive_timestamp(ty: &str) -> bool {
    let t = ty.to_ascii_uppercase();
    (t.starts_with("TIMESTAMP") || t == "DATETIME")
        && !t.contains("TIME ZONE")
        && t != "TIMESTAMPTZ"
}

/// Record fields (first-seen order) that match no column of the table, exactly
/// or ignoring ASCII case.
fn missing_fields(records: &[Value], cols: &[String]) -> Vec<String> {
    // Each distinct key is judged once; the column names are folded once.
    let known: HashSet<String> = cols.iter().map(|c| c.to_ascii_lowercase()).collect();
    let mut seen: HashSet<&str> = HashSet::new();
    let mut out: Vec<String> = Vec::new();
    for key in records
        .iter()
        .filter_map(Value::as_object)
        .flat_map(|o| o.keys())
    {
        if seen.insert(key.as_str()) && !known.contains(&key.to_ascii_lowercase()) {
            out.push(key.clone());
        }
    }
    out
}

/// `ALTER TABLE … ADD COLUMN IF NOT EXISTS`, typed like an auto-created column.
fn add_column_sql(table: &str, column: &faucet_core::PlannedColumn) -> String {
    Duckdb
        .add_column_sql(&target(table), &column.name, column.base_type)
        .expect("duckdb ADD COLUMN")
}

/// An ISO 8601 timestamp carrying an offset as UTC wall time; `None` otherwise.
fn utc_wall_time(s: &str) -> Option<String> {
    faucet_core::fidelity::offset_instant_utc(s)
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%S%.f").to_string())
}

/// Append `records` over the table's columns: the engine maps each record
/// onto them (exactly, else ignoring ASCII case), refuses a record with no
/// matching column (skipping it would count it written while nothing landed),
/// and writes the union of carried columns — a row missing one binds NULL.
/// Generated columns are not offered to the engine, so their values are
/// dropped (and a record carrying only those is refused as matching nothing).
///
/// A page whose every value is already the exact type of its column (see
/// [`append_gate`]) goes through DuckDB's Appender inside the same
/// transaction; any other page takes the parameterised `INSERT`. The choice is
/// made before anything is written and never revisited: a failure part-way
/// rolls the transaction back, it is never retried on the other path.
fn insert_rows(
    conn: &Connection,
    table: &str,
    records: &[Value],
    info: &TableInfo,
    allow_appender: bool,
) -> Result<usize, FaucetError> {
    // A tz-less timestamp column is marked so its offset-bearing strings are
    // converted to UTC wall time at bind.
    let columns: Vec<TableColumn> = info
        .writable()
        .map(|c| {
            if info.naive_ts.contains(c) {
                TableColumn::new(c.clone(), "TIMESTAMP")
            } else {
                TableColumn::untyped(c.clone())
            }
        })
        .collect();
    let (written, statements) =
        engine().insert_statements(&target(table), &columns, records, false)?;
    if allow_appender && let Some(plan) = append_gate(info, &statements) {
        append_all(conn, info, &plan, &statements)?;
    } else {
        execute_all(conn, &statements)?;
    }
    Ok(written)
}

/// The columns an appended page writes, in statement order.
struct AppendPlan<'a> {
    columns: Vec<&'a str>,
}

/// Decide, before any write, whether the page can be appended: every
/// statement a plain multi-row `INSERT` of the same columns, each of which is
/// `BIGINT`, `DOUBLE`, `BOOLEAN` or `VARCHAR`, each value NULL or exactly that
/// type (a JSON integer for `BIGINT`, a number for `DOUBLE`, a bool, a
/// string). Anything the INSERT path would cast or parse (timestamps,
/// decimals, a string for a number column, a fraction for an integer column,
/// an integer past `i64`) keeps the INSERT path, whose cast rules and errors
/// are DuckDB's own.
fn append_gate<'a>(info: &'a TableInfo, statements: &'a [Statement<'_>]) -> Option<AppendPlan<'a>> {
    use faucet_common_sql::StatementKind;
    let first = statements.first()?;
    let rows = first.expected_rows? as usize;
    if rows == 0 || first.params.len() % rows != 0 {
        return None;
    }
    let width = first.params.len() / rows;
    if width == 0 {
        return None;
    }
    let columns: Vec<&str> = first.params[..width].iter().map(|p| p.column).collect();
    for stmt in statements {
        let n = stmt.expected_rows? as usize;
        if stmt.kind != StatementKind::Insert || n == 0 || stmt.params.len() != n * width {
            return None;
        }
        for (j, p) in stmt.params.iter().enumerate() {
            let column = columns[j % width];
            if p.column != column || p.sql_type.is_some() {
                return None;
            }
            let ty = info.types.get(column)?;
            let value = p.value.as_ref();
            let exact = match ty.as_str() {
                "BIGINT" => value.is_null() || value.as_i64().is_some(),
                "DOUBLE" => value.is_null() || value.is_number(),
                "BOOLEAN" => value.is_null() || value.is_boolean(),
                "VARCHAR" => value.is_null() || value.is_string(),
                _ => false,
            };
            if !exact {
                return None;
            }
        }
    }
    Some(AppendPlan { columns })
}

/// One value handed to the Appender.
enum Cell<'a> {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(&'a str),
}

impl duckdb::ToSql for Cell<'_> {
    fn to_sql(&self) -> duckdb::Result<duckdb::types::ToSqlOutput<'_>> {
        use duckdb::types::{ToSqlOutput, ValueRef};
        Ok(match self {
            Cell::Null => ToSqlOutput::Owned(DuckValue::Null),
            Cell::Int(i) => ToSqlOutput::Owned(DuckValue::BigInt(*i)),
            Cell::Float(f) => ToSqlOutput::Owned(DuckValue::Double(*f)),
            Cell::Bool(b) => ToSqlOutput::Owned(DuckValue::Boolean(*b)),
            Cell::Text(s) => ToSqlOutput::Borrowed(ValueRef::Text(s.as_bytes())),
        })
    }
}

/// Append the rows of a page [`append_gate`] accepted, flushing once inside
/// the caller's transaction (constraint violations surface at the flush).
fn append_all(
    conn: &Connection,
    info: &TableInfo,
    plan: &AppendPlan<'_>,
    statements: &[Statement<'_>],
) -> Result<(), FaucetError> {
    let mut appender = conn
        .appender_with_columns_to_catalog_and_db(
            &info.name,
            &info.catalog,
            &info.schema,
            &plan.columns,
        )
        .map_err(|e| FaucetError::Sink(format!("DuckDB appender failed: {e}")))?;
    let width = plan.columns.len();
    for stmt in statements {
        for row in stmt.params.chunks(width) {
            let cells: Vec<Cell<'_>> = row
                .iter()
                .map(|p| match p.value.as_ref() {
                    Value::Null => Cell::Null,
                    Value::Bool(b) => Cell::Bool(*b),
                    Value::String(s) => Cell::Text(s),
                    Value::Number(n) => match (info.types.get(p.column), n.as_i64()) {
                        (Some(t), Some(i)) if t == "BIGINT" => Cell::Int(i),
                        _ => Cell::Float(n.as_f64().unwrap_or(0.0)),
                    },
                    // The gate refused these for every supported type.
                    _ => Cell::Null,
                })
                .collect();
            appender
                .append_row(duckdb::appender_params_from_iter(cells.iter()))
                .map_err(|e| FaucetError::Sink(format!("DuckDB insert failed: {e}")))?;
        }
    }
    appender
        .flush()
        .map_err(|e| FaucetError::Sink(format!("DuckDB insert failed: {e}")))
}

/// Bind and run planned statements in order, preparing each distinct SQL
/// text once while consecutive statements share it.
fn execute_all(conn: &Connection, statements: &[Statement<'_>]) -> Result<(), FaucetError> {
    let mut prepared: Option<(&str, duckdb::Statement<'_>)> = None;
    for stmt in statements {
        let params = bind_params(stmt);
        if prepared.as_ref().is_none_or(|(sql, _)| *sql != stmt.sql) {
            let statement = conn
                .prepare(&stmt.sql)
                .map_err(|e| FaucetError::Sink(format!("DuckDB prepare failed: {e}")))?;
            prepared = Some((stmt.sql.as_str(), statement));
        }
        if let Some((_, statement)) = prepared.as_mut() {
            statement
                .execute(duckdb::params_from_iter(params))
                .map_err(|e| FaucetError::Sink(format!("DuckDB insert failed: {e}")))?;
        }
    }
    Ok(())
}

/// One planned statement's parameters as DuckDB values.
fn bind_params(stmt: &Statement<'_>) -> Vec<DuckValue> {
    stmt.params
        .iter()
        .map(|p| match p.value.as_ref() {
            Value::String(v) if p.sql_type.is_some_and(is_naive_timestamp) => {
                DuckValue::Text(utc_wall_time(v).unwrap_or_else(|| v.clone()))
            }
            // Its shortest text, which DuckDB casts exactly into a DECIMAL or
            // DOUBLE column, where a bound double converts from binary (#885).
            v => match p.non_integer_text() {
                Some(text) => DuckValue::Text(text),
                None => json_to_duck(v),
            },
        })
        .collect()
}

/// Where a blocking write stands relative to the call that awaits it (R243).
/// The async side abandons a `PENDING` write when its call is cut short
/// (timeout or cancel); the worker moves to `COMMITTING` immediately before
/// `COMMIT`, after which the async side waits for the real outcome instead of
/// reporting a timeout for a page that committed.
const WRITE_PENDING: u8 = 0;
const WRITE_COMMITTING: u8 = 1;
const WRITE_ABANDONED: u8 = 2;
/// The worker holds the connection and is running statements.
const WRITE_STARTED: u8 = 3;

fn abandoned() -> FaucetError {
    FaucetError::Cancelled {
        operation: "duckdb write (abandoned before commit)".into(),
    }
}

/// Apply the whole batch inside one `BEGIN`/`COMMIT` transaction, re-chunking
/// into `batch_size` multi-row INSERTs. Any error rolls the transaction back.
fn write_all_blocking(
    conn: &Arc<Mutex<Connection>>,
    config: &DuckdbSinkConfig,
    records: &[Value],
    state: &std::sync::atomic::AtomicU8,
) -> Result<usize, FaucetError> {
    let guard = conn
        .lock()
        .map_err(|_| FaucetError::Sink("duckdb connection mutex poisoned".into()))?;

    let chunk = if config.batch_size == 0 {
        records.len().max(1)
    } else {
        config.batch_size
    };

    // A write still waiting for the connection when its call was cut short
    // must not run once it gets it.
    if state
        .compare_exchange(
            WRITE_PENDING,
            WRITE_STARTED,
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        )
        .is_err()
    {
        return Err(abandoned());
    }
    let mut attempt = 1;
    loop {
        if state.load(std::sync::atomic::Ordering::SeqCst) == WRITE_ABANDONED {
            return Err(abandoned());
        }
        match write_transaction(&guard, config, records, chunk, state) {
            Err(e) if attempt < CONFLICT_ATTEMPTS && lost_catalog_race(&e) => {
                tracing::debug!(attempt, error = %e, "duckdb write lost a catalog race; retrying");
                pause_after_conflict(attempt);
                attempt += 1;
            }
            other => return other,
        }
    }
}

/// One `BEGIN`/`COMMIT` page transaction; rolled back on error.
fn write_transaction(
    guard: &Connection,
    config: &DuckdbSinkConfig,
    records: &[Value],
    chunk: usize,
    state: &std::sync::atomic::AtomicU8,
) -> Result<usize, FaucetError> {
    use std::sync::atomic::Ordering::SeqCst;
    guard
        .execute_batch("BEGIN TRANSACTION")
        .map_err(|e| FaucetError::Sink(format!("DuckDB begin failed: {e}")))?;

    let applied = (|| -> Result<usize, FaucetError> {
        let mut total = 0usize;
        let mut resolved: Option<Arc<TableInfo>> = None;
        for c in records.chunks(chunk) {
            if state.load(SeqCst) == WRITE_ABANDONED {
                return Err(abandoned());
            }
            total += match &config.column_mapping {
                DuckdbColumnMapping::Json { column } => {
                    insert_json(guard, &config.table_name, column, c)?
                }
                DuckdbColumnMapping::AutoMap => insert_auto_map(
                    guard,
                    &config.table_name,
                    c,
                    config.create_table,
                    &mut resolved,
                )?,
            };
        }
        Ok(total)
    })();

    match applied {
        // Decide before COMMIT: once this wins the exchange the async side no
        // longer abandons the write and waits for the real outcome.
        Ok(_)
            if state
                .compare_exchange(WRITE_STARTED, WRITE_COMMITTING, SeqCst, SeqCst)
                .is_err() =>
        {
            let _ = guard.execute_batch("ROLLBACK");
            Err(abandoned())
        }
        Ok(total) => match guard.execute_batch("COMMIT") {
            Ok(()) => Ok(total),
            Err(e) => {
                let _ = guard.execute_batch("ROLLBACK");
                // The commit did not land, so the write is not committing any
                // more. A catalog-conflict retry re-runs this transaction and
                // must be able to take the STARTED -> COMMITTING step again;
                // left at COMMITTING it was misread as an abandoned write
                // ("abandoned before commit ... cancelled") for a legitimate
                // concurrent writer.
                let _ = state.compare_exchange(WRITE_COMMITTING, WRITE_STARTED, SeqCst, SeqCst);
                Err(FaucetError::Sink(format!("DuckDB commit failed: {e}")))
            }
        },
        Err(e) => {
            let _ = guard.execute_batch("ROLLBACK");
            Err(e)
        }
    }
}

/// Confirm or create the target table; `Ok(false)` when an `auto_map` page
/// had nothing to infer a table from, so the next page can try.
fn prepare_table_blocking(
    conn: &Connection,
    config: &DuckdbSinkConfig,
    records: &[Value],
    declared: Option<&faucet_core::DeclaredColumns>,
) -> Result<bool, FaucetError> {
    let json_column = match &config.column_mapping {
        DuckdbColumnMapping::AutoMap => None,
        DuckdbColumnMapping::Json { column } => Some(column.as_str()),
    };
    if !config.create_table {
        if !table_exists(conn, &config.table_name)? {
            return Err(faucet_core::missing_target_error(
                "duckdb sink",
                &config.table_name,
            ));
        }
        return Ok(true);
    }
    let mut columns = match (
        json_column,
        faucet_core::plan_columns_declared_with(records, declared, &|t, v| {
            Duckdb.declared_fits(t, v)
        }),
    ) {
        (Some(_), _) => Vec::new(),
        (None, Some(c)) => c,
        (None, None) => return Ok(false),
    };
    let mut seen = HashSet::new();
    columns.retain(|c| seen.insert(c.name.to_ascii_lowercase()));
    let sql = build_create_table_sql(&config.table_name, &columns, json_column)?;
    settle_catalog_race(
        "CREATE TABLE",
        || conn.execute_batch(&sql).map_err(|e| e.to_string()),
        || table_exists(conn, &config.table_name),
        pause_after_conflict,
    )?;
    Ok(true)
}

/// Whether DuckDB refused a catalog change because another transaction on the
/// same database instance changed the same entry first (#990).
fn is_catalog_conflict(message: &str) -> bool {
    message.contains("Catalog write-write conflict")
}

/// A pause before re-running a statement that lost a catalog race, so the
/// other writer can commit.
fn pause_after_conflict(attempt: u32) {
    #[allow(clippy::disallowed_methods)] // runs on the blocking pool
    std::thread::sleep(std::time::Duration::from_millis(5 * u64::from(attempt)));
}

/// Run a `what` statement that another writer on the same database instance
/// may race (#990). When it loses a catalog race, the other writer's change is
/// used once `present` sees it committed, re-running the statement while it is
/// not; any other failure, or the change still missing after
/// [`CONFLICT_ATTEMPTS`], fails with DuckDB's error text.
fn settle_catalog_race(
    what: &str,
    mut run: impl FnMut() -> Result<(), String>,
    mut present: impl FnMut() -> Result<bool, FaucetError>,
    pause: impl Fn(u32),
) -> Result<(), FaucetError> {
    let mut attempt = 1;
    loop {
        let message = match run() {
            Ok(()) => return Ok(()),
            Err(m) => m,
        };
        if !is_catalog_conflict(&message) {
            return Err(FaucetError::Sink(format!(
                "duckdb {what} failed: {message}"
            )));
        }
        if present()? {
            tracing::debug!("duckdb {what} lost a race to another writer; using its change");
            return Ok(());
        }
        if attempt >= CONFLICT_ATTEMPTS {
            return Err(FaucetError::Sink(format!(
                "duckdb {what} failed: {message}"
            )));
        }
        pause(attempt);
        attempt += 1;
    }
}

/// How many times a page transaction that lost a catalog race is re-run.
const CONFLICT_ATTEMPTS: u32 = 10;

/// Whether a failed page transaction lost a race with another writer changing
/// the table (an `ADD COLUMN` made first, or one made while this page
/// inserted). DuckDB rolled it back, so re-running it lands the page once and
/// sees the other's change.
fn lost_catalog_race(e: &FaucetError) -> bool {
    matches!(e, FaucetError::Sink(m)
        if is_catalog_conflict(m)
            || m.contains("has been altered by a different transaction")
            || m.contains("table state was reverted by a concurrent transaction")
            || m.contains("another transaction has altered this table"))
}

impl DuckdbDriver {
    /// Make sure the target table exists before the first write (#580), on
    /// the blocking pool as one `ddl` call: the connection mutex may be held
    /// by another page's transaction.
    async fn ensure_table_ready(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<(), FaucetError> {
        use std::sync::atomic::Ordering;
        if self.table_ready.load(Ordering::Relaxed) {
            return Ok(());
        }
        let config = self.config.clone();
        let owned = records.to_vec();
        let declared = self.declared.get();
        let ready = self
            .blocking(calls, "ddl", move |conn| {
                prepare_table_blocking(conn, &config, &owned, declared.as_ref())
            })
            .await?;
        if ready {
            self.table_ready.store(true, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Run `f` on the connection on the blocking pool as one backend call; a
    /// call the context cuts short interrupts the connection.
    async fn blocking<T, F>(
        &self,
        calls: &CallSlot,
        op: &'static str,
        f: F,
    ) -> Result<T, FaucetError>
    where
        T: Send + 'static,
        F: FnOnce(&Connection) -> Result<T, FaucetError> + Send + 'static,
    {
        let conn = self.conn.clone();
        let task = tokio::task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|e| FaucetError::Sink(format!("duckdb connection mutex poisoned: {e}")))?;
            f(&guard)
        });
        calls
            .call_once(op, async {
                task.await
                    .map_err(|e| FaucetError::Sink(format!("duckdb {op} task panicked: {e}")))?
            })
            .await
            .inspect_err(|e| {
                if matches!(
                    e,
                    FaucetError::Timeout { .. } | FaucetError::Cancelled { .. }
                ) {
                    self.interrupt.interrupt();
                }
            })
    }

    /// Write the whole page in one transaction on the blocking pool, as one
    /// backend call named `write`. A call the context cuts short interrupts
    /// the connection so the blocking task stops and rolls back.
    async fn write_all(&self, calls: &CallSlot, records: &[Value]) -> Result<usize, FaucetError> {
        if records.is_empty() {
            return Ok(0);
        }
        self.ensure_table_ready(calls, records).await?;
        let conn = self.conn.clone();
        let config = self.config.clone();
        let owned = records.to_vec();
        let state = Arc::new(std::sync::atomic::AtomicU8::new(WRITE_PENDING));
        let worker_state = Arc::clone(&state);
        let mut task = tokio::task::spawn_blocking(move || {
            write_all_blocking(&conn, &config, &owned, &worker_state)
        });
        // The worker's result, kept as soon as the task completes: the call
        // wrapper can still report a timeout or cancel for a call whose task
        // finished at that very moment, and a completed JoinHandle must never be
        // polled again.
        let finished: Arc<std::sync::Mutex<Option<Result<usize, FaucetError>>>> =
            Arc::new(std::sync::Mutex::new(None));
        let finished_in = Arc::clone(&finished);
        let called = calls
            .call_once("write", async {
                let result = (&mut task)
                    .await
                    .map_err(|e| FaucetError::Sink(format!("duckdb write task panicked: {e}")))?;
                let reported = match &result {
                    Ok(n) => Ok(*n),
                    Err(e) => Err(FaucetError::Sink(e.to_string())),
                };
                *finished_in.lock().unwrap_or_else(|p| p.into_inner()) = Some(reported);
                result
            })
            .await;
        let n = match called {
            Ok(n) => n,
            Err(e @ (FaucetError::Timeout { .. } | FaucetError::Cancelled { .. })) => {
                use std::sync::atomic::Ordering::SeqCst;
                // Never started: it is queued behind another holder of the
                // connection, which must not be interrupted; the worker sees the
                // flag and gives up when it gets the connection.
                let queued = state
                    .compare_exchange(WRITE_PENDING, WRITE_ABANDONED, SeqCst, SeqCst)
                    .is_ok();
                // Started: stop its running statement; it rolls back.
                let running = !queued
                    && state
                        .compare_exchange(WRITE_STARTED, WRITE_ABANDONED, SeqCst, SeqCst)
                        .is_ok();
                if queued || running {
                    if running {
                        self.interrupt.interrupt();
                    }
                    tracing::warn!("duckdb write abandoned before commit");
                    metrics::counter!("faucet_duckdb_writes_abandoned_total").increment(1);
                    return Err(e);
                }
                // The task already finished: its own result is the truth (a page
                // that landed is never reported as a timeout).
                let done = finished.lock().unwrap_or_else(|p| p.into_inner()).take();
                if let Some(result) = done {
                    return result.inspect(|&n| {
                        tracing::info!(
                            table = %self.config.table_name,
                            rows = n,
                            "DuckDB write complete"
                        );
                    });
                }
                // The worker is committing: report what actually happened, so a
                // timeout is never shown for a page that landed.
                match tokio::time::timeout(std::time::Duration::from_secs(30), &mut task).await {
                    Ok(Ok(result)) => result?,
                    Ok(Err(join)) => {
                        return Err(FaucetError::Sink(format!(
                            "duckdb write task panicked: {join}"
                        )));
                    }
                    // The commit did not report in time and may still land: the
                    // outcome is unknown. A timeout here would be retried as an
                    // append and duplicate the page, so fail the run instead.
                    Err(_) => {
                        return Err(FaucetError::Sink(format!(
                            "duckdb write outcome unknown: the commit did not finish within 30s \
                             after {e}; it may still land, so the page is not retried"
                        )));
                    }
                }
            }
            Err(e) => return Err(e),
        };
        tracing::info!(
            table = %self.config.table_name,
            rows = n,
            "DuckDB write complete"
        );
        Ok(n)
    }

    /// In `auto_map` mode a record that matches no column of the target fails
    /// on its own row (DLQ-routable) and the rest of the page is written.
    async fn write_partial(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        if !matches!(self.config.column_mapping, DuckdbColumnMapping::AutoMap) {
            self.write_all(calls, records).await?;
            return Ok(records.iter().map(|_| Ok(())).collect());
        }
        self.ensure_table_ready(calls, records).await?;
        let table = self.config.table_name.clone();
        let info = self
            .blocking(calls, "columns", move |conn| table_info(conn, &table))
            .await?;
        let (outcomes, writable) = split_unmatched(
            records,
            &self.config.table_name,
            &info,
            self.config.create_table,
        );
        if !writable.is_empty() {
            self.write_all(calls, &writable).await?;
        }
        Ok(outcomes)
    }
}

impl DuckdbSink {
    /// Create a new DuckDB sink, opening (and reusing) one read-write connection.
    pub async fn new(config: DuckdbSinkConfig) -> Result<Self, FaucetError> {
        faucet_core::validate_batch_size(config.batch_size)?;
        let path = config.resolved_path().to_string();
        let confine = config.sandbox;
        let (conn, instance) = tokio::task::spawn_blocking(move || {
            let (conn, instance) = connect(&path)?;
            if confine {
                sandbox(&conn)?;
            }
            Ok::<_, FaucetError>((conn, instance))
        })
        .await
        .map_err(|e| FaucetError::Sink(format!("duckdb open task panicked: {e}")))??;
        let interrupt = conn.interrupt_handle();
        let conn = Arc::new(Mutex::new(conn));
        Ok(Self {
            conn: conn.clone(),
            inner: DriverSink::new(DuckdbDriver {
                config,
                conn,
                _instance: instance,
                table_ready: std::sync::atomic::AtomicBool::new(false),
                declared: faucet_core::DeclaredSlot::new(),
                interrupt,
            }),
        })
    }

    /// Run an arbitrary SQL statement (e.g. DDL) on the sink's connection.
    ///
    /// Exposed for setup/introspection in tests and tooling — DuckDB permits a
    /// single read-write handle per database, so callers that need to create a
    /// table or inspect state must go through the sink's own connection.
    #[doc(hidden)]
    pub async fn run_sql(&self, sql: &str) -> Result<(), FaucetError> {
        let conn = self.conn.clone();
        let sql = sql.to_string();
        tokio::task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|_| FaucetError::Sink("duckdb connection mutex poisoned".into()))?;
            guard
                .execute_batch(&sql)
                .map_err(|e| FaucetError::Sink(format!("DuckDB statement failed: {e}")))
        })
        .await
        .map_err(|e| FaucetError::Sink(format!("duckdb task panicked: {e}")))?
    }

    /// `SELECT count(*)` over `table` on the sink's connection.
    #[doc(hidden)]
    pub async fn scalar_count(&self, table: &str) -> Result<i64, FaucetError> {
        let conn = self.conn.clone();
        let sql = format!("SELECT count(*) FROM {}", quote_table(table));
        tokio::task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|_| FaucetError::Sink("duckdb connection mutex poisoned".into()))?;
            guard
                .query_row(&sql, [], |r| r.get::<_, i64>(0))
                .map_err(|e| FaucetError::Sink(format!("DuckDB count failed: {e}")))
        })
        .await
        .map_err(|e| FaucetError::Sink(format!("duckdb task panicked: {e}")))?
    }

    /// `(column, type)` of `table` on the sink's connection; empty when it
    /// does not exist.
    #[doc(hidden)]
    pub async fn column_types(&self, table: &str) -> Result<Vec<(String, String)>, FaucetError> {
        let conn = self.conn.clone();
        let table = table.to_string();
        tokio::task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|_| FaucetError::Sink("duckdb connection mutex poisoned".into()))?;
            let mut stmt = guard
                .prepare(
                    "SELECT column_name, data_type FROM information_schema.columns \
                     WHERE table_name = ? ORDER BY ordinal_position",
                )
                .map_err(|e| FaucetError::Sink(format!("DuckDB column read failed: {e}")))?;
            let rows = stmt
                .query_map([table], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })
                .map_err(|e| FaucetError::Sink(format!("DuckDB column read failed: {e}")))?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|e| FaucetError::Sink(format!("DuckDB column read failed: {e}")))
        })
        .await
        .map_err(|e| FaucetError::Sink(format!("duckdb task panicked: {e}")))?
    }
}

#[async_trait]
impl faucet_core::Sink for DuckdbSink {
    faucet_core::forward_sink!(inner);
}

#[async_trait]
impl SinkDriver for DuckdbDriver {
    fn connector_name(&self) -> &'static str {
        "duckdb"
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(DuckdbSinkConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        format!(
            "duckdb://{}?table={}",
            self.config.resolved_path(),
            self.config.table_name
        )
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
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
            _ => Ok(PageWrite::accepted(self.write_all(calls, rows).await?)),
        }
    }

    fn capabilities(&self, derived: faucet_core::Capabilities) -> faucet_core::Capabilities {
        derived
            .to_builder()
            .declared_types(
                self.config.create_table
                    && matches!(self.config.column_mapping, DuckdbColumnMapping::AutoMap),
            )
            .build()
    }

    fn set_declared_columns(&self, columns: faucet_core::DeclaredColumns) {
        self.declared.set(columns);
    }

    /// A run that wrote nothing creates the declared table (#955).
    async fn complete_run(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        if self.config.create_table
            && matches!(self.config.column_mapping, DuckdbColumnMapping::AutoMap)
            && self.declared.for_empty_run().is_some()
        {
            self.ensure_table_ready(calls, &[]).await?;
        }
        Ok(())
    }
}

/// Per-row outcomes plus the records to write, applying per row the rules the
/// writer applies to the whole page: a field with no column fails its row
/// unless `create_table` will add it, and a record left with no column at all
/// fails its row. Non-object records are left to the writer, which refuses
/// them.
fn split_unmatched(
    records: &[Value],
    table: &str,
    info: &TableInfo,
    create_table: bool,
) -> (Vec<faucet_core::RowOutcome>, Vec<Value>) {
    let columns = &info.columns;
    let mut outcomes = Vec::with_capacity(records.len());
    let mut writable = Vec::with_capacity(records.len());
    for (idx, record) in records.iter().enumerate() {
        let refusal = record.as_object().and_then(|obj| {
            let missing = missing_fields(std::slice::from_ref(record), columns);
            if !create_table && !missing.is_empty() {
                Some(missing_columns_message(table, &missing))
            } else if obj.is_empty()
                || obj
                    .keys()
                    .all(|k| info.generated.contains(&k.to_ascii_lowercase()))
            {
                // Nothing in it is a column a write can name (a generated
                // column's value is dropped).
                Some(no_matching_column_message(idx, obj, columns))
            } else {
                None
            }
        });
        match refusal {
            Some(msg) => outcomes.push(Err(FaucetError::Sink(msg))),
            None => {
                outcomes.push(Ok(()));
                writable.push(record.clone());
            }
        }
    }
    (outcomes, writable)
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::Sink as _;
    use serde_json::json;

    #[test]
    fn consecutive_statements_with_one_text_share_a_prepared_statement() {
        use faucet_common_sql::{Param, StatementKind};
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE t (id BIGINT, v DOUBLE)")
            .unwrap();
        let one_sql = "INSERT INTO t (id) VALUES (?)";
        let one = |id: i64| {
            Statement::new(
                StatementKind::Insert,
                one_sql,
                vec![Param::owned("id", Some("BIGINT"), json!(id))],
            )
        };
        let two = Statement::new(
            StatementKind::Insert,
            "INSERT INTO t (id, v) VALUES (?, ?)",
            vec![
                Param::owned("id", Some("BIGINT"), json!(3)),
                Param::owned("v", Some("DOUBLE"), json!(0.1)),
            ],
        );
        execute_all(&conn, &[one(1), one(2), two, one(4)]).unwrap();
        let rows: Vec<(i64, Option<f64>)> = conn
            .prepare("SELECT id, v FROM t ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(rows, vec![(1, None), (2, None), (3, Some(0.1)), (4, None)]);
        let bad = Statement::bare(StatementKind::Insert, "INSERT INTO missing VALUES (?)");
        let err = execute_all(&conn, &[one(5), bad]).unwrap_err().to_string();
        assert!(err.contains("DuckDB prepare failed"), "{err}");
        let err = execute_all(&conn, &[Statement::bare(StatementKind::Insert, one_sql)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("DuckDB insert failed"), "{err}");
    }

    /// A connection another holder keeps locked stands in for a hung backend
    /// (#880): the write's blocking task waits on the lock while the call ends
    /// at the deadline and on cancel.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_write_ends_at_the_call_deadline_and_on_cancel() {
        let mut built = Vec::new();
        let mut held = Vec::new();
        for _ in 0..2 {
            let sink = sink_with_table(
                "CREATE TABLE t (id BIGINT)",
                "t",
                DuckdbColumnMapping::AutoMap,
            )
            .await;
            // Confirm the table first, so the write under test goes straight
            // to its blocking task.
            sink.write_batch(&[json!({"id": 0})]).await.unwrap();
            held.push(Arc::clone(&sink.conn));
            built.push(sink);
        }
        let guards: Vec<_> = held.iter().map(|c| c.lock().unwrap()).collect();
        let built = std::sync::Mutex::new(built);
        faucet_conformance::calls::assert_sink_call_deadline(
            || built.lock().unwrap().pop().unwrap(),
            &[json!({"id": 1})],
        )
        .await;
        drop(guards);
    }

    /// R243: a write still queued for the connection when its call timed out
    /// must not run once it gets it.
    #[tokio::test(flavor = "multi_thread")]
    // The held guard is the point: it stands in for a busy connection while the
    // write's deadline passes; the sleep paces the abandoned worker.
    #[allow(clippy::await_holding_lock, clippy::disallowed_methods)]
    async fn a_write_queued_behind_the_connection_never_runs_after_its_timeout() {
        let sink = sink_with_table(
            "CREATE TABLE t (id BIGINT)",
            "t",
            DuckdbColumnMapping::AutoMap,
        )
        .await;
        // The run's deadline ends the second write while it waits on the lock.
        sink.set_call_context(
            faucet_core::CallContext::new()
                .without_retry()
                .with_deadline(
                    tokio::time::Instant::now() + std::time::Duration::from_millis(1500),
                ),
        );
        sink.write_batch(&[json!({"id": 0})]).await.unwrap();
        let conn = Arc::clone(&sink.conn);
        let held = conn.lock().unwrap();
        let err = sink.write_batch(&[json!({"id": 1})]).await.unwrap_err();
        assert!(matches!(err, FaucetError::Timeout { .. }), "{err}");
        drop(held);
        // Let the abandoned blocking task acquire the lock and give up.
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(
            count(&sink, "t"),
            1,
            "only the first row: the late write did not run"
        );
    }

    #[test]
    fn every_duckdb_conflict_message_reruns_the_page() {
        for m in [
            "TransactionContext Error: Catalog write-write conflict on alter with \"prices\"",
            "TransactionContext Error: Failed to commit: Table \"prices\" has been altered by a different transaction",
            "DuckDB commit failed: TransactionContext Error: Failed to commit: Failed to alter table \"prices\" because the underlying table state was reverted by a concurrent transaction",
            "DuckDB commit failed: TransactionContext Error: Failed to commit: Attempting to modify table prices but another transaction has altered this table",
        ] {
            assert!(lost_catalog_race(&FaucetError::Sink(m.into())), "{m}");
        }
        assert!(!lost_catalog_race(&FaucetError::Sink(
            "Constraint Error: duplicate key".into()
        )));
        assert!(!lost_catalog_race(&FaucetError::Config(
            "Catalog write-write conflict".into()
        )));
    }

    #[test]
    fn a_lost_catalog_race_is_tolerated_only_when_the_change_landed() {
        use std::cell::Cell;
        let conflict =
            "TransactionContext Error: Catalog write-write conflict on create with \"t\"";
        let lose = || Err(conflict.to_string());
        let pauses = Cell::new(0);
        let pause = |_| pauses.set(pauses.get() + 1);

        // The other writer's change is already committed.
        settle_catalog_race("CREATE TABLE", lose, || Ok(true), pause).unwrap();
        assert_eq!(pauses.get(), 0);

        // It commits while this writer waits: the statement is re-run.
        let runs = Cell::new(0);
        settle_catalog_race(
            "CREATE TABLE",
            || {
                runs.set(runs.get() + 1);
                if runs.get() < 3 { lose() } else { Ok(()) }
            },
            || Ok(false),
            pause,
        )
        .unwrap();
        assert_eq!((runs.get(), pauses.get()), (3, 2));

        // It never shows up: DuckDB's error text after the last attempt.
        pauses.set(0);
        let err = settle_catalog_race("CREATE TABLE", lose, || Ok(false), pause).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("Sink error: duckdb CREATE TABLE failed: {conflict}")
        );
        assert_eq!(pauses.get(), CONFLICT_ATTEMPTS - 1);

        let probe_err = settle_catalog_race(
            "CREATE TABLE",
            lose,
            || Err(FaucetError::Sink("probe failed".into())),
            pause,
        )
        .unwrap_err();
        assert!(
            probe_err.to_string().contains("probe failed"),
            "{probe_err}"
        );

        let other = settle_catalog_race(
            "CREATE TABLE",
            || Err("Catalog Error: no schema".into()),
            || panic!("an unrelated error never probes"),
            |_| panic!("an unrelated error is not retried"),
        )
        .unwrap_err();
        assert_eq!(
            other.to_string(),
            "Sink error: duckdb CREATE TABLE failed: Catalog Error: no schema"
        );

        assert!(lost_catalog_race(&FaucetError::Sink(format!(
            "duckdb ADD COLUMN failed: {conflict}"
        ))));
        assert!(lost_catalog_race(&FaucetError::Sink(
            "DuckDB insert failed: TransactionContext Error: Transaction conflict: attempting to \
             insert into table \"t\" but it has been altered by a different transaction"
                .into()
        )));
        assert!(!lost_catalog_race(&FaucetError::Sink(
            "Constraint Error".into()
        )));
        assert!(!lost_catalog_race(&FaucetError::Config(conflict.into())));
        pause_after_conflict(1);
    }

    #[tokio::test]
    async fn an_unrelated_create_table_error_still_fails_with_duckdbs_text() {
        let sink = DuckdbSink::new(
            DuckdbSinkConfig::new(":memory:", "missing_schema.t")
                .column_mapping(DuckdbColumnMapping::AutoMap),
        )
        .await
        .unwrap();
        let err = sink.write_batch(&[json!({"id": 1})]).await.unwrap_err();
        let text = err.to_string();
        assert!(text.contains("duckdb CREATE TABLE failed"), "{text}");
        assert!(text.contains("missing_schema"), "{text}");
    }

    #[tokio::test]
    async fn an_unrelated_write_error_is_not_retried() {
        let sink = sink_with_table(
            "CREATE TABLE t (id BIGINT NOT NULL)",
            "t",
            DuckdbColumnMapping::AutoMap,
        )
        .await;
        let err = sink.write_batch(&[json!({"id": null})]).await.unwrap_err();
        assert!(err.to_string().contains("NOT NULL"), "{err}");
        assert_eq!(count(&sink, "t"), 0);
    }

    async fn sink_with_table(ddl: &str, table: &str, mapping: DuckdbColumnMapping) -> DuckdbSink {
        let sink =
            DuckdbSink::new(DuckdbSinkConfig::new(":memory:", table).column_mapping(mapping))
                .await
                .unwrap();
        sink.conn.lock().unwrap().execute_batch(ddl).expect("ddl");
        sink
    }

    fn count(sink: &DuckdbSink, table: &str) -> i64 {
        let guard = sink.conn.lock().unwrap();
        guard
            .query_row(
                &format!("SELECT count(*) FROM {}", quote_table(table)),
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
    }

    #[tokio::test]
    async fn writes_json_column() {
        let sink = sink_with_table(
            "CREATE TABLE events (data TEXT)",
            "events",
            DuckdbColumnMapping::Json {
                column: "data".into(),
            },
        )
        .await;
        let n = sink
            .write_batch(&[json!({"a": 1}), json!({"a": 2})])
            .await
            .unwrap();
        assert_eq!(n, 2);
        assert_eq!(count(&sink, "events"), 2);
        assert_eq!(sink.connector_name(), "duckdb");
        // A recorder installed mid-run meters the next write.
        sink.set_roundtrip_recorder(Arc::new(
            faucet_core::observability::RoundtripRecorder::new(
                faucet_core::observability::RoundtripSide::Sink,
                "p",
                "r",
                "duckdb",
            ),
        ));
        assert_eq!(sink.write_batch(&[json!({"a": 3})]).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn writes_auto_mapped_columns() {
        let sink = sink_with_table(
            "CREATE TABLE t (id INTEGER, name TEXT)",
            "t",
            DuckdbColumnMapping::AutoMap,
        )
        .await;
        let n = sink
            .write_batch(&[
                json!({"id": 1, "name": "a", "extra": "ignored"}),
                json!({"id": 2, "name": "b"}),
            ])
            .await
            .unwrap();
        assert_eq!(n, 2);
        assert_eq!(count(&sink, "t"), 2);
    }

    #[tokio::test]
    async fn fields_match_columns_ignoring_case() {
        let sink = sink_with_table(
            "CREATE TABLE t (id INTEGER, name TEXT)",
            "t",
            DuckdbColumnMapping::AutoMap,
        )
        .await;
        let n = sink
            .write_batch(&[json!({"ID": 1, "Name": "a"}), json!({"id": 2, "name": "b"})])
            .await
            .unwrap();
        assert_eq!(n, 2);
        let conn = sink.conn.lock().unwrap();
        let names: Vec<String> = conn
            .prepare("SELECT name FROM t ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(names, vec!["a".to_string(), "b".to_string()]);
        let cols: i64 = conn
            .query_row(
                "SELECT count(*) FROM information_schema.columns WHERE table_name = 't'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(cols, 2, "no column was added for a case variant");
        assert!(missing_fields(&[json!({"ID": 1})], &["id".to_string()]).is_empty());
    }

    #[tokio::test]
    async fn a_record_matching_no_column_is_refused_not_skipped() {
        let sink = sink_with_table(
            "CREATE TABLE t (id INTEGER, name TEXT)",
            "t",
            DuckdbColumnMapping::AutoMap,
        )
        .await;
        // With `create_table` on, an unknown field becomes a column, so the
        // record left with no column at all is the empty one.
        let page = [json!({"id": 1}), json!({})];
        let err = sink.write_batch(&page).await.expect_err("unmatched record");
        assert!(err.to_string().contains("record 1 has no field"), "{err}");
        assert_eq!(count(&sink, "t"), 0, "the page is all-or-nothing");

        let outcomes = sink.write_batch_partial(&page).await.unwrap();
        assert!(outcomes[0].is_ok());
        assert!(
            outcomes[1]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("record 1")
        );
        assert_eq!(count(&sink, "t"), 1);

        // With `create_table` off, a field with no column fails its own row.
        let fixed = DuckdbSink::new(
            DuckdbSinkConfig::new(":memory:", "f")
                .column_mapping(DuckdbColumnMapping::AutoMap)
                .with_create_table(false),
        )
        .await
        .unwrap();
        fixed
            .conn
            .lock()
            .unwrap()
            .execute_batch("CREATE TABLE f (id INTEGER)")
            .unwrap();
        let outcomes = fixed
            .write_batch_partial(&[json!({"id": 1}), json!({"id": 2, "other": "x"})])
            .await
            .unwrap();
        assert!(outcomes[0].is_ok());
        let err = outcomes[1].as_ref().unwrap_err().to_string();
        assert!(
            err.contains("other") && err.contains("create_table"),
            "{err}"
        );
        assert_eq!(count(&fixed, "f"), 1);

        let json_sink = sink_with_table(
            "CREATE TABLE j (data TEXT)",
            "j",
            DuckdbColumnMapping::Json {
                column: "data".into(),
            },
        )
        .await;
        let outcomes = json_sink.write_batch_partial(&page).await.unwrap();
        assert!(outcomes.iter().all(Result::is_ok));
        assert!(json_sink.write_batch_partial(&[]).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn schema_qualified_and_shadowed_targets_resolve_to_one_table() {
        let sink = DuckdbSink::new(
            DuckdbSinkConfig::new(":memory:", "analytics.events")
                .column_mapping(DuckdbColumnMapping::AutoMap)
                .with_create_table(false),
        )
        .await
        .unwrap();
        sink.run_sql(
            "CREATE SCHEMA analytics; CREATE TABLE analytics.events (id INTEGER); \
             CREATE TABLE main.events (id INTEGER, extra TEXT);",
        )
        .await
        .unwrap();
        // `extra` is a column of the shadowing `main.events` only, so the
        // resolved target refuses it rather than borrowing the other table's.
        let err = sink
            .write_batch(&[json!({"id": 1, "extra": "x"})])
            .await
            .expect_err("analytics.events has no `extra`");
        assert!(err.to_string().contains("extra"), "{err}");
        assert_eq!(sink.write_batch(&[json!({"id": 1})]).await.unwrap(), 1);
        assert_eq!(count(&sink, "analytics.events"), 1);
        assert_eq!(count(&sink, "main.events"), 0);

        let plain = sink_with_table(
            "CREATE SCHEMA other; CREATE TABLE other.t (id INTEGER, ghost TEXT); \
             CREATE TABLE t (id INTEGER);",
            "t",
            DuckdbColumnMapping::AutoMap,
        )
        .await;
        assert_eq!(
            plain
                .write_batch(&[json!({"id": 1, "ghost": "g"})])
                .await
                .unwrap(),
            1
        );
        assert_eq!(count(&plain, "t"), 1);
        let ghost: i64 = plain
            .conn
            .lock()
            .unwrap()
            .query_row("SELECT count(*) FROM main.t WHERE ghost = 'g'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(ghost, 1, "the field is added to the resolved table");
        assert_eq!(split_qualified("db.s.t"), (Some("db"), Some("s"), "t"));
    }

    #[tokio::test]
    async fn empty_batch_is_noop() {
        let sink = sink_with_table(
            "CREATE TABLE t (data TEXT)",
            "t",
            DuckdbColumnMapping::default(),
        )
        .await;
        assert_eq!(sink.write_batch(&[]).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn a_missing_table_errors_not_panics_when_create_is_off() {
        let sink = DuckdbSink::new(
            DuckdbSinkConfig::new(":memory:", "nope")
                .column_mapping(DuckdbColumnMapping::AutoMap)
                .with_create_table(false),
        )
        .await
        .unwrap();
        let err = sink
            .write_batch(&[json!({"a": 1})])
            .await
            .expect_err("a missing table with create_table: false must fail");
        assert!(
            err.to_string().contains("create_table: true"),
            "the error must name the way out: {err}"
        );
    }

    /// The other arm of `create_table: false`: the table *does* exist, so the
    /// probe must accept it and write. Only the failure arm was covered, and a
    /// probe that rejected a healthy table would break every opted-out config.
    #[tokio::test]
    async fn an_existing_table_is_accepted_when_create_is_off() {
        let sink = DuckdbSink::new(
            DuckdbSinkConfig::new(":memory:", "present")
                .column_mapping(DuckdbColumnMapping::AutoMap)
                .with_create_table(false),
        )
        .await
        .unwrap();
        sink.conn
            .lock()
            .unwrap()
            .execute_batch("CREATE TABLE present (a BIGINT)")
            .expect("ddl");

        assert_eq!(sink.write_batch(&[json!({"a": 1})]).await.unwrap(), 1);
        assert_eq!(count(&sink, "present"), 1);
        // The probe runs once and latches, so a second page does not re-probe.
        assert_eq!(sink.write_batch(&[json!({"a": 2})]).await.unwrap(), 1);
        assert_eq!(count(&sink, "present"), 2);
    }

    /// A page with nothing inferable must leave the table uncreated so the
    /// next page can try — emitting a zero-column CREATE would poison the
    /// destination for every later page.
    #[tokio::test]
    async fn a_page_with_nothing_inferable_creates_no_table() {
        let sink = DuckdbSink::new(
            DuckdbSinkConfig::new(":memory:", "later").column_mapping(DuckdbColumnMapping::AutoMap),
        )
        .await
        .unwrap();

        // Records with no inferable columns: nothing to build a schema from,
        // so the page fails rather than creating a zero-column table.
        let err = sink
            .write_batch(&[json!({})])
            .await
            .expect_err("an empty shape cannot be written");
        assert!(
            err.to_string().contains("no columns or does not exist"),
            "got: {err}"
        );
        let exists: i64 = sink
            .conn
            .lock()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'later'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(exists, 0, "no table may be created from an empty shape");

        // The point of leaving it uncreated: a later page with real columns
        // still creates it, so one shapeless page does not poison the run.
        assert_eq!(sink.write_batch(&[json!({"a": 1})]).await.unwrap(), 1);
        assert_eq!(count(&sink, "later"), 1);
    }

    #[tokio::test]
    async fn a_missing_table_is_created_from_the_first_page_by_default() {
        // #580: a first-ever sync cannot assume the destination exists.
        let sink = DuckdbSink::new(
            DuckdbSinkConfig::new(":memory:", "fresh").column_mapping(DuckdbColumnMapping::AutoMap),
        )
        .await
        .unwrap();
        let n = sink
            .write_batch(&[json!({"id": 1, "name": "a"}), json!({"id": 2, "name": "b"})])
            .await
            .expect("the table is created, then written");
        assert_eq!(n, 2);
        assert_eq!(count(&sink, "fresh"), 2);

        // The created columns take the inferred types, and a second page with
        // a null in a column that was non-null in page 1 still writes — every
        // inferred column is nullable on purpose.
        sink.write_batch(&[json!({"id": 3, "name": Value::Null})])
            .await
            .expect("a later null must not violate an inferred NOT NULL");
        assert_eq!(count(&sink, "fresh"), 3);
    }

    mod appender_tests {
        use super::*;
        use serde_json::json;

        fn typed_table(conn: &Connection, name: &str) -> TableInfo {
            conn.execute_batch(&format!(
                "CREATE TABLE {name} (id BIGINT, f DOUBLE, b BOOLEAN, s VARCHAR, i INTEGER, \
                 ts TIMESTAMP, dec DECIMAL(10,2))"
            ))
            .unwrap();
            table_info(conn, name).unwrap()
        }

        fn gated(info: &TableInfo, records: &[Value]) -> bool {
            let columns: Vec<TableColumn> = info.writable().map(TableColumn::untyped).collect();
            let (_, statements) = engine()
                .insert_statements(&target("t"), &columns, records, false)
                .unwrap();
            append_gate(info, &statements).is_some()
        }

        /// SINK-L5: only a page whose values are already each column's exact type
        /// is appended; anything the INSERT would cast or parse keeps the INSERT.
        #[test]
        fn the_append_gate_accepts_only_type_exact_pages() {
            let conn = Connection::open_in_memory().unwrap();
            let info = typed_table(&conn, "t");
            let gate = |records: Vec<Value>| gated(&info, &records);
            assert!(gate(vec![
                json!({"id": 1, "f": 1.5, "b": true, "s": "x"}),
                json!({"id": 2, "f": 3, "b": null, "s": null}),
            ]));
            assert!(!gate(vec![json!({"id": 1.5})]), "a fraction for BIGINT");
            assert!(!gate(vec![json!({"id": "7"})]), "a string for BIGINT");
            assert!(!gate(vec![json!({"id": u64::MAX})]), "past i64");
            assert!(!gate(vec![json!({"f": "1.5"})]), "a string for DOUBLE");
            assert!(!gate(vec![json!({"s": 5})]), "a number for VARCHAR");
            assert!(!gate(vec![json!({"s": {"a": 1}})]), "nested for VARCHAR");
            assert!(!gate(vec![json!({"b": 1})]), "a number for BOOLEAN");
            assert!(
                !gate(vec![json!({"i": 1})]),
                "INTEGER keeps the INSERT cast"
            );
            assert!(
                !gate(vec![json!({"ts": "2024-01-01T00:00:00Z"})]),
                "timestamps parse"
            );
            assert!(!gate(vec![json!({"dec": "1.25"})]), "decimals parse");
            assert!(
                !gate(vec![json!({"id": 1}), json!({"id": 2, "s": 3})]),
                "one bad cell keeps the page off"
            );
        }

        fn table_rows(conn: &Connection, name: &str) -> Vec<String> {
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT CAST(id AS VARCHAR) || '|' || coalesce(CAST(f AS VARCHAR), 'NULL') || '|' \
                     || coalesce(CAST(b AS VARCHAR), 'NULL') || '|' || coalesce(s, 'NULL') \
                     FROM {name} ORDER BY id"
                ))
                .unwrap();
            stmt.query_map([], |r| r.get::<_, String>(0))
                .unwrap()
                .map(Result::unwrap)
                .collect()
        }

        /// SINK-L5: the appender and the INSERT land identical rows for every
        /// exact page, including NULLs, odd doubles, unicode and quotes.
        #[test]
        fn the_appender_and_the_insert_land_the_same_rows() {
            let conn = Connection::open_in_memory().unwrap();
            let a = typed_table(&conn, "appended");
            let b = typed_table(&conn, "inserted");
            let mut records = Vec::new();
            let mut seed = 0x1234_5678_9ABC_DEF0u64;
            let mut next = move |n: u64| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed % n
            };
            for id in 0..300i64 {
                let mut m = serde_json::Map::new();
                m.insert(
                    "id".into(),
                    json!(if next(9) == 0 {
                        i64::MIN + id
                    } else {
                        id * 1_000_003
                    }),
                );
                match next(5) {
                    0 => {}
                    1 => {
                        m.insert("f".into(), Value::Null);
                    }
                    2 => {
                        m.insert("f".into(), json!(0.1 + id as f64 / 7.0));
                    }
                    3 => {
                        m.insert("f".into(), json!(id));
                    }
                    _ => {
                        m.insert("f".into(), json!(-1.0e300));
                    }
                }
                if next(2) == 0 {
                    m.insert("b".into(), json!(next(2) == 0));
                }
                match next(4) {
                    0 => {}
                    1 => {
                        m.insert("s".into(), json!("it's \"quoted\" \\ ünïcode \u{1F600}"));
                    }
                    2 => {
                        m.insert("s".into(), json!(""));
                    }
                    _ => {
                        m.insert("s".into(), Value::Null);
                    }
                }
                records.push(Value::Object(m));
            }
            assert!(
                gated(&a, &records),
                "the page is type-exact, so it is appended"
            );
            conn.execute_batch("BEGIN TRANSACTION").unwrap();
            assert_eq!(
                insert_rows(&conn, "appended", &records, &a, true).unwrap(),
                300
            );
            assert_eq!(
                insert_rows(&conn, "inserted", &records, &b, false).unwrap(),
                300
            );
            conn.execute_batch("COMMIT").unwrap();
            assert_eq!(table_rows(&conn, "appended"), table_rows(&conn, "inserted"));
            assert_eq!(table_rows(&conn, "appended").len(), 300);
        }

        /// SINK-L5: the fidelity corpus lands the same through both paths.
        #[test]
        fn the_fidelity_corpus_lands_the_same_through_both_paths() {
            use faucet_conformance::fidelity;
            let corpus = fidelity::corpus();
            let planned = faucet_core::plan_columns(&corpus).unwrap();
            let conn = Connection::open_in_memory().unwrap();
            for name in ["c_appended", "c_inserted"] {
                conn.execute_batch(&build_create_table_sql(name, &planned, None).unwrap())
                    .unwrap();
            }
            let a = table_info(&conn, "c_appended").unwrap();
            let b = table_info(&conn, "c_inserted").unwrap();
            conn.execute_batch("BEGIN TRANSACTION").unwrap();
            insert_rows(&conn, "c_appended", &corpus, &a, true).unwrap();
            insert_rows(&conn, "c_inserted", &corpus, &b, false).unwrap();
            conn.execute_batch("COMMIT").unwrap();
            let dump = |t: &str| -> Vec<String> {
                let cols: Vec<String> = a
                    .columns
                    .iter()
                    .map(|c| {
                        format!(
                            "coalesce(CAST({} AS VARCHAR), 'NULL')",
                            faucet_core::util::quote_ident(c)
                        )
                    })
                    .collect();
                let mut stmt = conn
                    .prepare(&format!("SELECT {} FROM {t}", cols.join(" || '|' || ")))
                    .unwrap();
                let mut rows: Vec<String> = stmt
                    .query_map([], |r| r.get::<_, String>(0))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect();
                rows.sort();
                rows
            };
            assert_eq!(dump("c_appended"), dump("c_inserted"));
            assert_eq!(dump("c_appended").len(), corpus.len());
        }

        /// SINK-L5: a failure part-way through an appended page rolls the whole
        /// transaction back; the page is never retried on the INSERT path.
        #[tokio::test]
        async fn an_append_that_violates_a_constraint_rolls_the_page_back() {
            let sink = sink_with_table(
                "CREATE TABLE pk (id BIGINT PRIMARY KEY, v VARCHAR)",
                "pk",
                DuckdbColumnMapping::AutoMap,
            )
            .await;
            let err = sink
                .write_batch(&[
                    json!({"id": 1, "v": "a"}),
                    json!({"id": 2, "v": "b"}),
                    json!({"id": 1, "v": "dup"}),
                ])
                .await
                .expect_err("duplicate key");
            assert!(
                err.to_string().to_lowercase().contains("duplicate")
                    || err.to_string().contains("onstraint"),
                "{err}"
            );
            assert_eq!(count(&sink, "pk"), 0, "nothing of the page landed");
            assert_eq!(
                sink.write_batch(&[json!({"id": 1, "v": "a"}), json!({"id": 2, "v": "b"})])
                    .await
                    .unwrap(),
                2
            );
            assert_eq!(count(&sink, "pk"), 2);
        }

        /// A column the appender does not name keeps its DEFAULT, as on the INSERT.
        #[tokio::test]
        async fn an_appended_page_leaves_defaults_to_the_table() {
            let sink = sink_with_table(
                "CREATE TABLE d (id BIGINT, tag VARCHAR DEFAULT 'dflt', n BIGINT DEFAULT 7)",
                "d",
                DuckdbColumnMapping::AutoMap,
            )
            .await;
            sink.write_batch(&[json!({"id": 1}), json!({"id": 2})])
                .await
                .unwrap();
            let (tag, n): (String, i64) = sink
                .conn
                .lock()
                .unwrap()
                .query_row("SELECT tag, n FROM d WHERE id = 1", [], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })
                .unwrap();
            assert_eq!((tag.as_str(), n), ("dflt", 7));
        }

        /// Decision 22: a generated column is never written (DuckDB rejects an
        /// INSERT that lists one); its value is dropped, a DEFAULT column is not
        /// mistaken for one, and a record carrying only generated columns fails
        /// its own row.
        #[tokio::test]
        async fn generated_columns_are_not_written_and_defaults_are_not_generated() {
            let sink = sink_with_table(
                "CREATE TABLE g (id BIGINT, a BIGINT, total BIGINT GENERATED ALWAYS AS (a * 2) VIRTUAL, \
                 d VARCHAR DEFAULT 'x')",
                "g",
                DuckdbColumnMapping::AutoMap,
            )
            .await;
            let info = table_info(&sink.conn.lock().unwrap(), "g").unwrap();
            assert_eq!(info.generated, HashSet::from(["total".to_string()]));
            assert_eq!(
                info.columns.len(),
                4,
                "a generated column stays a known column"
            );
            // `d` carries a value, `total` a stale one; both pages land.
            assert_eq!(
                sink.write_batch(&[
                    json!({"id": 1, "a": 5, "total": 999, "d": "given"}),
                    json!({"id": 2, "a": 6}),
                ])
                .await
                .unwrap(),
                2
            );
            let rows: Vec<(i64, i64, Option<String>)> = {
                let guard = sink.conn.lock().unwrap();
                let mut stmt = guard
                    .prepare("SELECT id, total, d FROM g ORDER BY id")
                    .unwrap();
                stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect()
            };
            // A union-column append writes NULL for a field a record omits (the
            // shared engine's rule), so the second row's `d` is NULL, not its DEFAULT.
            assert_eq!(rows, vec![(1, 10, Some("given".into())), (2, 12, None)]);
            let page = [json!({"id": 3, "a": 1}), json!({"total": 5})];
            let outcomes = sink.write_batch_partial(&page).await.unwrap();
            assert!(outcomes[0].is_ok());
            assert!(
                outcomes[1]
                    .as_ref()
                    .unwrap_err()
                    .to_string()
                    .contains("record 1"),
                "{:?}",
                outcomes[1]
            );
            assert_eq!(count(&sink, "g"), 3);
        }
    }
}

#[cfg(test)]
mod schema_qualified_tests {
    use super::*;

    /// #456 L3: a schema-qualified target must quote each segment, or it names a
    /// table with a literal dot in it and can never resolve. The ClickHouse sink
    /// already did this; DuckDB used a single `quote_ident`.
    #[test]
    fn column_helpers() {
        assert!(is_naive_timestamp("TIMESTAMP"));
        assert!(is_naive_timestamp("timestamp_ns"));
        assert!(is_naive_timestamp("DATETIME"));
        assert!(!is_naive_timestamp("TIMESTAMP WITH TIME ZONE"));
        assert!(!is_naive_timestamp("TIMESTAMPTZ"));
        assert!(!is_naive_timestamp("VARCHAR"));
        let cols = vec!["id".to_string()];
        use serde_json::json;
        let recs = vec![
            json!({"id": 1, "a": 1}),
            json!({"a": 2, "b": 1.5}),
            json!(3),
        ];
        assert_eq!(missing_fields(&recs, &cols), vec!["a", "b"]);
        let planned = faucet_core::plan_columns(&recs[1..2]).unwrap();
        let b = planned.iter().find(|c| c.name == "b").unwrap();
        assert_eq!(
            add_column_sql("s.t", b),
            "ALTER TABLE \"s\".\"t\" ADD COLUMN IF NOT EXISTS \"b\" DOUBLE"
        );
        assert_eq!(
            utc_wall_time("2024-01-02T03:04:05.5Z").as_deref(),
            Some("2024-01-02 03:04:05.500")
        );
        assert_eq!(utc_wall_time("2024-01-02 03:04:05"), None);
    }

    #[test]
    fn quote_table_quotes_each_segment() {
        assert_eq!(quote_table("events"), "\"events\"");
        assert_eq!(quote_table("analytics.events"), "\"analytics\".\"events\"");
    }

    #[test]
    fn split_table_separates_schema_from_name() {
        assert_eq!(split_table("events"), (None, "events"));
        assert_eq!(
            split_table("analytics.events"),
            (Some("analytics"), "events")
        );
        // Deepest qualifier wins (catalog.schema.table → schema is the prefix).
        assert_eq!(
            split_table("db.analytics.events"),
            (Some("db.analytics"), "events")
        );
    }

    /// Every inferred base type must have a DuckDB keyword. A wrong keyword
    /// here silently creates a column of the wrong type on first write, and
    /// the data is only found to be mistyped much later.
    #[test]
    fn every_base_type_maps_to_a_duckdb_keyword() {
        use faucet_core::SqlBaseType;
        assert_eq!(duckdb_keyword(SqlBaseType::Integer), "BIGINT");
        assert_eq!(duckdb_keyword(SqlBaseType::Double), "DOUBLE");
        assert_eq!(duckdb_keyword(SqlBaseType::Boolean), "BOOLEAN");
        assert_eq!(duckdb_keyword(SqlBaseType::Text), "TEXT");
        // Nested values are serialised as JSON text by the writer, so the
        // column must be TEXT and not a DuckDB JSON type.
        assert_eq!(duckdb_keyword(SqlBaseType::Json), "TEXT");
    }
}
