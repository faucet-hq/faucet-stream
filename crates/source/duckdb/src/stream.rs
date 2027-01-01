//! DuckDB source implementation — the one module that performs I/O.
//!
//! `duckdb` is a synchronous, embedded engine, so every database call runs
//! inside [`tokio::task::spawn_blocking`]. Streaming stays bounded-memory: a
//! dedicated blocking task holds the connection, pulls the result chunk by
//! chunk through DuckDB's streaming execution, and hands finished
//! [`StreamPage`]s to the async side over a small bounded channel — never
//! materializing the whole result set.

use crate::config::DuckdbSourceConfig;
use crate::convert;
use async_trait::async_trait;
use duckdb::arrow::array::{Array as _, StringArray};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::types::Value as DuckValue;
use duckdb::{AccessMode, Config, Connection};
use faucet_core::{FaucetError, Stream, StreamPage};
use futures::StreamExt;
use serde_json::Value;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

/// A source that executes a SQL query against DuckDB and returns rows as JSON.
///
/// The connection is opened once in [`DuckdbSource::new`] and reused for every
/// fetch/stream, wrapped in `Arc<Mutex<_>>` so it can move into the blocking
/// task that runs each query.
pub struct DuckdbSource {
    config: DuckdbSourceConfig,
    conn: Arc<Mutex<Connection>>,
    /// Interrupts the running query when the call context cuts it short, so
    /// the blocking task stops instead of running on unobserved.
    interrupt: Arc<duckdb::InterruptHandle>,
    /// Backend-call context (#880): the run's deadline, cancel token and
    /// round-trip recorder.
    calls: faucet_core::CallSlot,
}

/// One query's claim on the connection's interrupt handle.
///
/// The handle is shared by every call on the connection, so interrupting it
/// blindly could stop another call's query. The reader marks the query running
/// while it holds the connection, and [`QueryRun::interrupt`] fires the handle
/// only while that is so (both under one lock, so the reader cannot finish and
/// hand the connection over in between). An interrupt that arrives before the
/// query starts makes the reader skip it.
#[derive(Clone)]
struct QueryRun {
    state: Arc<Mutex<QueryState>>,
    handle: Arc<duckdb::InterruptHandle>,
}

#[derive(Default)]
struct QueryState {
    running: bool,
    stopped: bool,
}

impl QueryRun {
    fn new(handle: Arc<duckdb::InterruptHandle>) -> Self {
        Self {
            state: Arc::default(),
            handle,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, QueryState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Run `query` (on the blocking thread, holding the connection) as this
    /// run's query, unless it was interrupted before it started.
    fn run<T>(&self, query: impl FnOnce() -> Result<T, FaucetError>) -> Result<T, FaucetError> {
        {
            let mut state = self.lock();
            if state.stopped {
                return Err(FaucetError::Cancelled {
                    operation: "duckdb query".into(),
                });
            }
            state.running = true;
        }
        let out = query();
        self.lock().running = false;
        out
    }

    /// Whether this run was stopped (cancelled, timed out or dropped).
    fn is_stopped(&self) -> bool {
        self.lock().stopped
    }

    /// `Err(Cancelled)` once this run was stopped: checked before each probe
    /// and before the real query, so a stop that DuckDB's one-shot interrupt
    /// flag missed (it may clear between statements) still ends the work.
    fn ensure_live(&self) -> Result<(), FaucetError> {
        if self.is_stopped() {
            Err(FaucetError::Cancelled {
                operation: "duckdb query".into(),
            })
        } else {
            Ok(())
        }
    }

    /// `e`, or `Cancelled` when the run was stopped: a probe or query that
    /// fails because it was interrupted is a cancel, not a DuckDB failure.
    fn map_err(&self, e: FaucetError) -> FaucetError {
        match self.ensure_live() {
            Ok(()) => e,
            Err(cancelled) => cancelled,
        }
    }

    /// Stop this run's query: interrupt it if it is running, else keep it
    /// from starting. Never touches another call's query.
    fn interrupt(&self) {
        let mut state = self.lock();
        state.stopped = true;
        if state.running {
            self.handle.interrupt();
        }
    }
}

/// Interrupts its query when dropped, unless disarmed once the query has
/// finished.
struct InterruptOnDrop {
    run: Option<QueryRun>,
}

impl InterruptOnDrop {
    fn disarm(&mut self) {
        self.run = None;
    }
}

impl Drop for InterruptOnDrop {
    fn drop(&mut self) {
        if let Some(run) = self.run.take() {
            run.interrupt();
        }
    }
}

/// Whether `e` is the call context cutting a call short.
fn cut_short(e: &FaucetError) -> bool {
    matches!(
        e,
        FaucetError::Timeout { .. } | FaucetError::Cancelled { .. }
    )
}

/// Open a DuckDB connection honouring the config's path and access mode.
fn open(config: &DuckdbSourceConfig) -> Result<Connection, FaucetError> {
    let path = config.resolved_path();
    let mode = if config.read_only {
        AccessMode::ReadOnly
    } else {
        AccessMode::ReadWrite
    };
    let flags = Config::default()
        .access_mode(mode)
        .map_err(|e| FaucetError::Config(format!("duckdb config: {e}")))?;
    let conn = if path == ":memory:" {
        Connection::open_in_memory_with_flags(flags)
    } else {
        Connection::open_with_flags(path, flags)
    };
    let conn =
        conn.map_err(|e| FaucetError::Config(format!("DuckDB open failed ({path}): {e}")))?;
    if config.sandbox {
        sandbox(&conn)?;
    }
    Ok(conn)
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

impl DuckdbSource {
    /// Create a new DuckDB source, opening (and reusing) one connection.
    pub async fn new(config: DuckdbSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        if columnar_ignored(&config) {
            tracing::warn!(
                "duckdb source: `columnar: true` is ignored because this build lacks the `arrow` feature; reading rows"
            );
        }
        let cfg = config.clone();
        let conn = tokio::task::spawn_blocking(move || open(&cfg))
            .await
            .map_err(|e| FaucetError::Source(format!("duckdb open task panicked: {e}")))??;
        let interrupt = conn.interrupt_handle();
        Ok(Self {
            config,
            conn: Arc::new(Mutex::new(conn)),
            interrupt,
            calls: faucet_core::CallSlot::new(faucet_core::CallContext::new().without_timeout()),
        })
    }

    /// The one read loop of both reads: `scalar` lets the reader emit scalar
    /// batches (decided in the reader before its first send).
    fn read_pages<'a>(
        &'a self,
        context: &HashMap<String, Value>,
        scalar: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<ReadItem, FaucetError>> + Send + 'a>> {
        let conn = self.conn.clone();
        let (query_str, binds) = resolve_query(&self.config, context);
        let batch_size = self.config.batch_size;
        let query_label = self.config.query.clone();
        let (tx, mut rx) = mpsc::channel::<Result<ReadItem, FaucetError>>(4);
        let scalar_ctx: ScalarCtx = (cfg!(feature = "arrow") && scalar).then(|| self.calls.get());

        let run = QueryRun::new(self.interrupt.clone());
        let reader_run = run.clone();
        let non_finite = faucet_core::fidelity::NonFiniteCounter::current();
        let reader = tokio::task::spawn_blocking(move || {
            faucet_core::fidelity::propagate(&non_finite, || {
                if let Err(e) = stream_blocking(
                    &conn,
                    &query_str,
                    &binds,
                    batch_size,
                    &tx,
                    &reader_run,
                    scalar_ctx,
                ) {
                    let _ = tx.blocking_send(Err(e));
                }
            })
        });

        // Owned by the stream, so dropping the stream — the pipeline stopping
        // at a cancel, `--limit`, a sink error — interrupts a query still
        // running instead of leaving it to hold the connection.
        let guard = InterruptOnDrop {
            run: Some(run.clone()),
        };
        Box::pin(async_stream::try_stream! {
            let mut guard = guard;
            let calls = self.calls.get();
            calls.record("query");
            // A page read from the running query is not a round trip of its own.
            let steps = calls.with_roundtrip_metering(false);
            let mut total = 0usize;
            loop {
                let next = steps
                    .call_once("query", async { Ok(rx.recv().await) })
                    .await
                    .inspect_err(|e| {
                        if cut_short(e) {
                            run.interrupt();
                        }
                    })?;
                let Some(item) = next else { break };
                let page = item?;
                total += match &page {
                    ReadItem::Rows(p) => p.records.len(),
                    #[cfg(feature = "arrow")]
                    ReadItem::Batch(p) => p.num_rows(),
                };
                yield page;
            }
            // The channel also closes when the reader panics; only a reader
            // that returned is a complete result (#789 SQL-42).
            let finished = reader.await;
            guard.disarm();
            finished.map_err(|e| {
                FaucetError::Source(format!("DuckDB reader stopped before the end of the result: {e}"))
            })?;
            tracing::info!(
                rows = total,
                batch_size,
                query = %query_label,
                "DuckDB source stream complete",
            );
        })
    }
}

/// Build the effective SQL query and ordered context-bind values for a given
/// parent context. Returns the literal query when there is no context.
///
/// DuckDB accepts positional `?` placeholders, so the bind-marker formatter
/// ignores the index (mirrors the SQLite source).
fn resolve_query(
    config: &DuckdbSourceConfig,
    context: &HashMap<String, Value>,
) -> (String, Vec<Value>) {
    if context.is_empty() {
        (config.query.clone(), Vec::new())
    } else {
        faucet_core::util::substitute_context_bind_params(&config.query, context, 1, |_| {
            "?".to_string()
        })
    }
}

/// Convert a JSON context value into an owned DuckDB parameter value.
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
        // Arrays/objects have no scalar SQL form — bind their JSON text.
        other => DuckValue::Text(other.to_string()),
    }
}

/// The query as it will run: the user's text with trailing `;` removed, and,
/// when a column needs a text cast, wrapped in a projection applying it.
#[derive(Debug, PartialEq)]
struct Plan {
    sql: String,
    duck_types: Vec<String>,
}

fn trimmed(query: &str) -> &str {
    query.trim_end().trim_end_matches(';').trim_end()
}

/// Build the plan from `DESCRIBE`'s `(name, type)` rows. Two result columns
/// sharing a name are refused: a JSON row holds one value per name.
fn plan_from_description(query: &str, columns: &[(String, String)]) -> Result<Plan, FaucetError> {
    let mut seen = std::collections::HashSet::new();
    for (name, _) in columns {
        if !seen.insert(name.as_str()) {
            return Err(duplicate_column(name));
        }
    }
    let query = trimmed(query);
    // Each column's cast target (lossy leaves, nested ones included, as
    // VARCHAR); a type text the parser cannot read fails the read instead of
    // exporting it through the lossy default (R221).
    let mut targets = Vec::with_capacity(columns.len());
    for (name, t) in columns {
        targets.push(crate::typecast::text_cast_target(t).map_err(|e| {
            FaucetError::Source(format!(
                "DuckDB column {name:?} has type `{t}`, which faucet could not interpret ({e}); \
                 cast it to a plain type in the query"
            ))
        })?);
    }
    let duck_types = columns.iter().map(|(_, t)| t.clone()).collect();
    if targets.iter().all(Option::is_none) {
        return Ok(Plan {
            sql: query.to_string(),
            duck_types,
        });
    }
    let projection = columns
        .iter()
        .zip(&targets)
        .map(|((name, _), target)| {
            let q = faucet_core::util::quote_ident(name);
            match target {
                Some(target) => format!("CAST({q} AS {target}) AS {q}"),
                None => q,
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    Ok(Plan {
        sql: format!("SELECT {projection} FROM (\n{query}\n) AS __faucet_q"),
        duck_types: columns
            .iter()
            .zip(targets)
            .map(|((_, t), target)| target.unwrap_or_else(|| t.clone()))
            .collect(),
    })
}

fn duplicate_column(name: &str) -> FaucetError {
    FaucetError::Source(format!(
        "DuckDB query returns two columns named {name:?}; alias them \
         (`SELECT a.{name} AS a_{name}, b.{name} AS b_{name} …`) so neither is lost"
    ))
}

fn source_err(what: &str) -> impl Fn(duckdb::Error) -> FaucetError + '_ {
    move |e| FaucetError::Source(format!("DuckDB {what} failed: {e}"))
}

/// `DESCRIBE` the query to learn each column's DuckDB type. `None` when the
/// statement cannot be described (a `PRAGMA`, `CALL`, …).
fn describe(conn: &Connection, query: &str, params: &[DuckValue]) -> Option<Vec<(String, String)>> {
    let mut stmt = conn.prepare(&format!("DESCRIBE {}", trimmed(query))).ok()?;
    let batches: Vec<_> = stmt
        .query_arrow(duckdb::params_from_iter(params.iter().cloned()))
        .ok()?
        .collect();
    let mut out = Vec::new();
    for batch in batches {
        let names = batch.column(0).as_any().downcast_ref::<StringArray>()?;
        let types = batch.column(1).as_any().downcast_ref::<StringArray>()?;
        for i in 0..batch.num_rows() {
            out.push((names.value(i).to_string(), types.value(i).to_string()));
        }
    }
    Some(out)
}

/// The column types of `query` read with `typeof(COLUMNS(*))` over one row of
/// typed nulls: the fallback when `DESCRIBE` cannot plan it (e.g. bound
/// parameters). The query itself returns no rows here, so it is not run twice.
fn describe_by_typeof(
    conn: &Connection,
    query: &str,
    params: &[DuckValue],
) -> Option<Vec<(String, String)>> {
    let mut stmt = conn
        .prepare(&format!(
            "SELECT typeof(COLUMNS(* EXCLUDE (__faucet_one))) FROM \
             (SELECT * FROM (\n{}\n) AS __faucet_t LIMIT 0) AS __faucet_e \
             RIGHT JOIN (SELECT 1 AS __faucet_one) AS __faucet_o ON true",
            trimmed(query)
        ))
        .ok()?;
    let batches: Vec<_> = stmt
        .query_arrow(duckdb::params_from_iter(params.iter().cloned()))
        .ok()?
        .collect();
    let schema = stmt.schema();
    let row = batches.iter().find(|b| b.num_rows() > 0);
    let mut out = Vec::with_capacity(schema.fields().len());
    for (i, field) in schema.fields().iter().enumerate() {
        let ty = match row {
            Some(batch) => batch
                .column(i)
                .as_any()
                .downcast_ref::<StringArray>()?
                .value(0)
                .to_string(),
            None => String::new(),
        };
        out.push((field.name().clone(), ty));
    }
    Some(out)
}

/// Run `query`, handing each Arrow batch (with the DuckDB type of each column,
/// empty when the statement could not be described) to `sink`. Results stream
/// chunk by chunk (`duckdb_execute_prepared_streaming`), so memory stays
/// bounded; only a statement that cannot be wrapped for the schema probe (a
/// `PRAGMA`, `SHOW`, …) falls back to a materialized result. `sink` returns
/// `false` to stop early.
fn run_query(
    conn: &Connection,
    run: &QueryRun,
    query: &str,
    binds: &[Value],
    mut sink: impl FnMut(&RecordBatch, &[String]) -> Result<bool, FaucetError>,
) -> Result<(), FaucetError> {
    run.ensure_live()?;
    let params: Vec<DuckValue> = binds.iter().map(json_to_duck).collect();
    let described = describe(conn, query, &params).or_else(|| {
        // A stopped run must not start the second probe.
        (!run.is_stopped())
            .then(|| describe_by_typeof(conn, query, &params))
            .flatten()
    });
    run.ensure_live()?;
    let plan = match described {
        Some(columns) => plan_from_description(query, &columns)?,
        None => {
            tracing::warn!(
                "DuckDB could not describe the query's column types, so UHUGEINT, BIT, \
                 BIGNUM and TIMETZ columns are not cast to text and may lose information; \
                 cast them to VARCHAR in the query"
            );
            Plan {
                sql: trimmed(query).to_string(),
                duck_types: Vec::new(),
            }
        }
    };
    let bound = || duckdb::params_from_iter(params.iter().cloned());

    let schema = conn
        .prepare(&format!(
            "SELECT * FROM (\n{}\n) AS __faucet_probe LIMIT 0",
            plan.sql
        ))
        .and_then(|mut probe| {
            let _ = probe.query_arrow(bound())?.count();
            Ok(probe.schema())
        });

    run.ensure_live()?;
    let mut stmt = conn
        .prepare(&plan.sql)
        .map_err(source_err("prepare"))
        .map_err(|e| run.map_err(e))?;
    match schema {
        Ok(schema) => {
            check_unique(schema.fields().iter().map(|f| f.name().as_str()))?;
            let stream = stmt
                .stream_arrow(bound())
                .map_err(source_err("query"))
                .map_err(|e| run.map_err(e))?;
            for batch in guarded(stream) {
                if !sink(&batch?, &plan.duck_types)? {
                    break;
                }
            }
        }
        Err(_) => {
            let arrow = stmt
                .query_arrow(bound())
                .map_err(source_err("query"))
                .map_err(|e| run.map_err(e))?;
            let mut checked = false;
            for batch in guarded(arrow) {
                let batch = batch?;
                if !checked {
                    check_unique(batch.schema().fields().iter().map(|f| f.name().as_str()))?;
                    checked = true;
                }
                if !sink(&batch, &plan.duck_types)? {
                    break;
                }
            }
        }
    }
    Ok(())
}

fn check_unique<'a>(names: impl Iterator<Item = &'a str>) -> Result<(), FaucetError> {
    let mut seen = std::collections::HashSet::new();
    for name in names {
        if !seen.insert(name) {
            return Err(duplicate_column(name));
        }
    }
    Ok(())
}

/// Iterate batches, turning a driver panic (it `expect`s inside the FFI
/// import) into an error so a failed read never looks like the end of the
/// result.
fn guarded<I: Iterator<Item = RecordBatch>>(
    mut iter: I,
) -> impl Iterator<Item = Result<RecordBatch, FaucetError>> {
    let mut failed = false;
    std::iter::from_fn(move || {
        if failed {
            return None;
        }
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| iter.next())) {
            Ok(next) => next.map(Ok),
            Err(_) => {
                failed = true;
                Some(Err(FaucetError::Source(
                    "DuckDB result chunk could not be decoded; CAST unusual columns to \
                     VARCHAR in the query"
                        .into(),
                )))
            }
        }
    })
}

/// Run the query on the blocking thread and drain every row into a `Vec`
/// (used by `fetch_with_context`).
fn collect_blocking(
    conn: &Arc<Mutex<Connection>>,
    query: &str,
    binds: &[Value],
    run: &QueryRun,
) -> Result<Vec<Value>, FaucetError> {
    let guard = conn
        .lock()
        .map_err(|_| FaucetError::Source("duckdb connection mutex poisoned".into()))?;
    let mut out = Vec::new();
    run.run(|| {
        run_query(&guard, run, query, binds, |batch, duck_types| {
            out.extend(convert::batch_to_values(batch, duck_types)?);
            Ok(true)
        })
    })?;
    Ok(out)
}

/// One page read from the running query: rows, or (the opt-in scalar columnar
/// read, #1191) a scalar Arrow batch equal to the rows it replaces.
enum ReadItem {
    Rows(StreamPage),
    #[cfg(feature = "arrow")]
    Batch(faucet_core::columnar::ColumnarPage),
}

#[cfg(feature = "arrow")]
impl From<faucet_core::columnar::ScalarReadPage> for ReadItem {
    fn from(page: faucet_core::columnar::ScalarReadPage) -> Self {
        match page {
            faucet_core::columnar::ScalarReadPage::Rows(page) => Self::Rows(page),
            faucet_core::columnar::ScalarReadPage::Batch(page) => Self::Batch(page),
        }
    }
}

type ReadTx = mpsc::Sender<Result<ReadItem, FaucetError>>;

/// What the reader needs to read scalar batches (a call context for the
/// fallback metric); `None` reads rows.
type ScalarCtx = Option<faucet_core::CallContext>;

/// Run the query on the blocking thread, sending bounded pages over `tx`.
fn stream_blocking(
    conn: &Arc<Mutex<Connection>>,
    query: &str,
    binds: &[Value],
    batch_size: usize,
    tx: &ReadTx,
    run: &QueryRun,
    scalar: ScalarCtx,
) -> Result<(), FaucetError> {
    let guard = conn
        .lock()
        .map_err(|_| FaucetError::Source("duckdb connection mutex poisoned".into()))?;
    let chunk = if batch_size == 0 {
        usize::MAX
    } else {
        batch_size
    };
    let cap = if batch_size == 0 { 1024 } else { batch_size };
    let mut buffer: Vec<Value> = Vec::with_capacity(cap);
    let mut open = true;
    #[cfg(feature = "arrow")]
    let mut reader = scalar.map(|calls| crate::columnar::Reader::new(batch_size, calls));
    #[cfg(not(feature = "arrow"))]
    let _ = scalar;
    run.run(|| {
        run_query(&guard, run, query, binds, |batch, duck_types| {
            #[cfg(feature = "arrow")]
            if let Some(reader) = reader.as_mut() {
                for page in reader.feed(batch, duck_types)? {
                    // Receiver dropped (stream cancelled) → stop cleanly.
                    if tx.blocking_send(Ok(ReadItem::from(page))).is_err() {
                        open = false;
                        return Ok(false);
                    }
                    #[cfg(test)]
                    test_hooks::maybe_panic(query);
                }
                return Ok(true);
            }
            for row in convert::batch_to_values(batch, duck_types)? {
                buffer.push(row);
                if buffer.len() >= chunk {
                    let page = std::mem::replace(&mut buffer, Vec::with_capacity(cap));
                    // Receiver dropped (stream cancelled) → stop cleanly.
                    if tx
                        .blocking_send(Ok(ReadItem::Rows(StreamPage {
                            records: page,
                            bookmark: None,
                        })))
                        .is_err()
                    {
                        open = false;
                        return Ok(false);
                    }
                }
            }
            Ok(true)
        })
    })?;
    #[cfg(feature = "arrow")]
    if open
        && let Some(reader) = reader.as_mut()
        && let Some(page) = reader.finish()?
        && tx.blocking_send(Ok(ReadItem::from(page))).is_err()
    {
        open = false;
    }
    if open && !buffer.is_empty() {
        let _ = tx.blocking_send(Ok(ReadItem::Rows(StreamPage {
            records: buffer,
            bookmark: None,
        })));
    }
    Ok(())
}

/// The logical type of a column of DuckDB type `ty`, as this source renders
/// it (#955): nested types are JSON, the types read through text are text.
fn declared_type(ty: &str) -> faucet_core::LogicalType {
    use faucet_core::LogicalType as L;
    let upper = ty.trim().to_ascii_uppercase();
    if upper.ends_with(']')
        || ["STRUCT", "MAP", "UNION", "LIST"]
            .iter()
            .any(|p| upper.starts_with(p))
    {
        return L::Json;
    }
    match upper.as_str() {
        "UHUGEINT" | "BIT" | "BIGNUM" | "VARINT" | "TIMETZ" | "TIME WITH TIME ZONE" => L::String,
        "TIMESTAMP_S" | "TIMESTAMP_MS" | "TIMESTAMP_NS" => L::Timestamp { tz: false },
        _ => L::from_sql_type(ty, None, None).unwrap_or(L::String),
    }
}

/// Whether `columnar: true` is set in a build that cannot honour it (no
/// `arrow` feature), so the constructor can warn instead of dropping it silently.
fn columnar_ignored(config: &DuckdbSourceConfig) -> bool {
    !cfg!(feature = "arrow") && config.columnar
}

#[async_trait]
impl faucet_core::Source for DuckdbSource {
    fn capabilities(&self) -> faucet_core::Capabilities {
        faucet_core::Capabilities::of_source(self)
            .to_builder()
            .declared_columns(true)
            .scalar_columnar(
                cfg!(feature = "arrow") && self.config.columnar && self.config.batch_size != 0,
            )
            .build()
    }

    /// The query's columns from its `DESCRIBE` (#955); `None` for a statement
    /// DuckDB cannot describe.
    async fn declared_columns(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Option<faucet_core::DeclaredColumns>, FaucetError> {
        let conn = self.conn.clone();
        let (query, binds) = resolve_query(&self.config, context);
        let task = tokio::task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|_| FaucetError::Source("duckdb connection mutex poisoned".into()))?;
            let params: Vec<DuckValue> = binds.iter().map(json_to_duck).collect();
            Ok::<_, FaucetError>(
                describe(&guard, &query, &params)
                    .or_else(|| describe_by_typeof(&guard, &query, &params)),
            )
        });
        let described = self
            .calls
            .call_once("describe", async {
                task.await.map_err(|e| {
                    FaucetError::Source(format!("duckdb describe task panicked: {e}"))
                })?
            })
            .await?;
        Ok(described.map(|cols| {
            faucet_core::DeclaredColumns::new(
                cols.iter().map(|(name, ty)| {
                    faucet_core::DeclaredColumn::new(name, declared_type(ty), true)
                }),
            )
        }))
    }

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
        let conn = self.conn.clone();
        let (query_str, binds) = resolve_query(&self.config, context);
        let query_label = self.config.query.clone();
        let run = QueryRun::new(self.interrupt.clone());
        let reader = run.clone();
        // The decode runs on a blocking thread, outside the run's task-local
        // non-finite counter: carry it over so NaN/Inf are attributed (R163).
        let non_finite = faucet_core::fidelity::NonFiniteCounter::current();
        let task = tokio::task::spawn_blocking(move || {
            faucet_core::fidelity::propagate(&non_finite, || {
                collect_blocking(&conn, &query_str, &binds, &reader)
            })
        });
        let records = self
            .calls
            .call_once("query", async {
                task.await
                    .map_err(|e| FaucetError::Source(format!("duckdb query task panicked: {e}")))?
            })
            .await
            .inspect_err(|e| {
                if cut_short(e) {
                    run.interrupt();
                }
            })?;
        tracing::info!(
            rows = records.len(),
            query = %query_label,
            "DuckDB source fetch complete"
        );
        Ok(records)
    }

    /// Stream rows in bounded-memory pages. A blocking task holds the
    /// connection and pushes each finished page over a small channel; the async
    /// side never holds more than a couple of pages at once.
    ///
    /// The trait-level `batch_size` argument is ignored in favour of the config
    /// field (the user-facing knob). `batch_size = 0` drains the whole result
    /// into a single page. This is a full-query source with no incremental
    /// mode, so every page carries `bookmark: None`.
    fn stream_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        Box::pin(self.read_pages(context, false).map(|page| match page? {
            ReadItem::Rows(page) => Ok(page),
            #[cfg(feature = "arrow")]
            ReadItem::Batch(_) => unreachable!("row read cannot emit scalar batches"),
        }))
    }

    /// The opt-in scalar columnar read (`columnar: true`, #1191): the same
    /// statement, read into scalar Arrow batches equal to the rows
    /// [`stream_pages`](faucet_core::Source::stream_pages) emits (values, key order, page
    /// boundaries, non-finite count); a statement or chunk that cannot be held
    /// exactly is read on rows.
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

        match ScalarGate::decide(self.config.columnar, self.config.batch_size, false) {
            Gate::Off => None,
            Gate::Rows(reason) => {
                crate::columnar::note_fallback(
                    &self.calls.get(),
                    reason,
                    "the read cannot be scalar batches",
                );
                None
            }
            Gate::Scalar => Some(Box::pin(self.read_pages(context, true).map(|page| {
                page.map(|page| match page {
                    ReadItem::Rows(page) => ScalarReadPage::Rows(page),
                    ReadItem::Batch(page) => ScalarReadPage::Batch(page),
                })
            })) as faucet_core::columnar::ScalarRead<'a>),
        }
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(DuckdbSourceConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "duckdb"
    }

    fn dataset_uri(&self) -> String {
        format!(
            "duckdb://{}?query={}",
            self.config.resolved_path(),
            self.config.query
        )
    }
}

/// Test-only fault injection: a reader panic after a page was yielded.
#[cfg(test)]
mod test_hooks {
    use std::sync::Mutex;

    static PANIC_FOR: Mutex<Option<String>> = Mutex::new(None);

    pub(super) fn arm(query: &str) {
        *PANIC_FOR.lock().unwrap() = Some(query.to_owned());
    }

    pub(super) fn maybe_panic(query: &str) {
        let mut armed = PANIC_FOR.lock().unwrap();
        if armed.as_deref() == Some(query) {
            *armed = None;
            drop(armed);
            panic!("injected reader panic");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use faucet_core::Source;
    use serde_json::json;

    async fn memory_source(setup: &str, query: &str) -> DuckdbSource {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(":memory:", query))
            .await
            .unwrap();
        source
            .conn
            .lock()
            .unwrap()
            .execute_batch(setup)
            .expect("seed");
        source
    }

    #[tokio::test]
    async fn fetch_scalar_row() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(
            ":memory:",
            "SELECT 1 AS val, 'hello' AS msg, true AS flag, 2.5 AS score",
        ))
        .await
        .unwrap();
        let records = source.fetch_all().await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0]["val"], 1);
        assert_eq!(records[0]["msg"], "hello");
        assert_eq!(records[0]["flag"], true);
        assert_eq!(records[0]["score"], "2.5", "a DECIMAL literal stays exact");
        assert_eq!(source.connector_name(), "duckdb");
    }

    #[tokio::test]
    async fn fetch_from_table() {
        let source = memory_source(
            "CREATE TABLE items (id INTEGER, name TEXT); \
             INSERT INTO items VALUES (1, 'Alice'), (2, 'Bob');",
            "SELECT * FROM items ORDER BY id",
        )
        .await;
        let records = source.fetch_all().await.unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["id"], 1);
        assert_eq!(records[1]["name"], "Bob");
    }

    #[tokio::test]
    async fn blob_column_decodes_to_base64() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(
            ":memory:",
            "SELECT '\\x00\\xFF'::BLOB AS data",
        ))
        .await
        .unwrap();
        let records = source.fetch_all().await.unwrap();
        assert_eq!(records[0]["data"], "AP8=");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_fetch_cut_by_the_deadline_interrupts_the_query() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(
            ":memory:",
            "SELECT count(*) AS n FROM range(1000000000000) a",
        ))
        .await
        .unwrap();
        source.set_roundtrip_recorder(std::sync::Arc::new(
            faucet_core::observability::RoundtripRecorder::new(
                faucet_core::observability::RoundtripSide::Source,
                "p",
                "r",
                "duckdb",
            ),
        ));
        source
            .set_call_context(faucet_core::CallContext::new().with_deadline(
                tokio::time::Instant::now() + std::time::Duration::from_millis(100),
            ));
        let started = std::time::Instant::now();
        assert!(matches!(
            source.fetch_all().await,
            Err(FaucetError::Timeout { .. })
        ));
        assert!(started.elapsed() < std::time::Duration::from_secs(30));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_the_stream_interrupts_the_running_query() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(
            ":memory:",
            "SELECT count(*) AS n FROM range(1000000000000) a",
        ))
        .await
        .unwrap();
        let ctx = HashMap::new();
        {
            let mut stream = source.stream_pages(&ctx, 0);
            let first = tokio::time::timeout(
                std::time::Duration::from_millis(200),
                futures::StreamExt::next(&mut stream),
            )
            .await;
            assert!(first.is_err(), "the query is still running");
        }
        // The abandoned query stops and releases the connection, which then
        // runs the next query normally.
        let conn = source.conn.clone();
        let next = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            tokio::task::spawn_blocking(move || {
                let conn = conn.lock().unwrap();
                conn.query_row("SELECT 41 + 1", [], |r| r.get::<_, i64>(0))
            }),
        )
        .await
        .expect("the connection was released")
        .unwrap()
        .unwrap();
        assert_eq!(next, 42);
    }

    /// A reader that panics after a Batch page was yielded is a failed read,
    /// never a clean end (#789 SQL-42 on the scalar path).
    #[cfg(feature = "arrow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_panic_after_a_batch_page_fails_the_scalar_read() {
        let query = "SELECT i::BIGINT AS id FROM range(5000) r(i) /* panic-after-batch */";
        let source = DuckdbSource::new(
            DuckdbSourceConfig::new(":memory:", query)
                .with_batch_size(1000)
                .with_columnar(true),
        )
        .await
        .unwrap();
        test_hooks::arm(query);
        let ctx = HashMap::new();
        let mut stream = source.stream_scalar_pages(&ctx, 0).expect("scalar read");
        let mut batches = 0;
        let mut failure = None;
        while let Some(item) = futures::StreamExt::next(&mut stream).await {
            match item {
                Ok(faucet_core::columnar::ScalarReadPage::Batch(_)) => batches += 1,
                Ok(_) => {}
                Err(e) => {
                    failure = Some(e.to_string());
                    break;
                }
            }
        }
        assert!(batches >= 1, "a batch page was yielded before the panic");
        let message = failure.expect("the panic is a failed read, not a clean end");
        assert!(
            message.contains("reader stopped before the end of the result"),
            "{message}"
        );
    }

    #[cfg(feature = "arrow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_a_scalar_read_after_its_first_batch_interrupts_the_query() {
        let source = DuckdbSource::new(
            DuckdbSourceConfig::new(
                ":memory:",
                "SELECT i::BIGINT AS id FROM range(1000000000000) r(i)",
            )
            .with_batch_size(1000)
            .with_columnar(true),
        )
        .await
        .unwrap();
        let ctx = HashMap::new();
        {
            let mut stream = source.stream_scalar_pages(&ctx, 0).expect("scalar read");
            let first = tokio::time::timeout(
                std::time::Duration::from_secs(60),
                futures::StreamExt::next(&mut stream),
            )
            .await
            .expect("the first page arrives")
            .expect("a page")
            .expect("ok");
            assert!(matches!(
                first,
                faucet_core::columnar::ScalarReadPage::Batch(_)
            ));
        }
        let conn = source.conn.clone();
        let next = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            tokio::task::spawn_blocking(move || {
                let conn = conn.lock().unwrap();
                conn.query_row("SELECT 41 + 1", [], |r| r.get::<_, i64>(0))
            }),
        )
        .await
        .expect("the abandoned scalar read was interrupted and released the connection")
        .unwrap()
        .unwrap();
        assert_eq!(next, 42);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::disallowed_methods)] // test pacing: let the reader settle / start
    async fn interrupting_a_finished_run_leaves_the_next_query_alone() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(":memory:", "SELECT 1 AS n"))
            .await
            .unwrap();
        let ctx = HashMap::new();
        // Read the only page, then drop the stream before its final poll:
        // the reader is done, so the guard must not interrupt anything.
        {
            let mut stream = source.stream_pages(&ctx, 0);
            let page = futures::StreamExt::next(&mut stream)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(page.records.len(), 1);
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        // A query another call runs on the shared connection is not stopped
        // by a finished run's interrupt.
        let finished = QueryRun::new(source.interrupt.clone());
        finished.run(|| Ok(())).unwrap();
        let conn = source.conn.clone();
        let other = QueryRun::new(source.interrupt.clone());
        let task = tokio::task::spawn_blocking(move || {
            collect_blocking(
                &conn,
                "SELECT count(*) AS n FROM range(20000000)",
                &[],
                &other,
            )
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        finished.interrupt();
        let rows = task.await.unwrap().unwrap();
        assert_eq!(rows[0]["n"], json!(20000000));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_interrupted_before_it_starts_is_skipped() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(":memory:", "SELECT 1"))
            .await
            .unwrap();
        let run = QueryRun::new(source.interrupt.clone());
        run.interrupt();
        let err = collect_blocking(&source.conn, "SELECT 1", &[], &run).unwrap_err();
        assert!(matches!(err, FaucetError::Cancelled { .. }), "{err}");
        let next = QueryRun::new(source.interrupt.clone());
        assert_eq!(
            collect_blocking(&source.conn, "SELECT 1 AS n", &[], &next).unwrap()[0]["n"],
            json!(1)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stop_between_statements_ends_the_work_before_any_probe_runs() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(":memory:", "SELECT 1"))
            .await
            .unwrap();
        let run = QueryRun::new(source.interrupt.clone());
        // `run_query` is entered directly (not through `QueryRun::run`), the
        // way a stop can land between the probes of one call.
        run.interrupt();
        let guard = source.conn.lock().unwrap();
        let mut sunk = 0;
        let err = run_query(&guard, &run, "SELECT 1 AS n", &[], |_, _| {
            sunk += 1;
            Ok(true)
        })
        .unwrap_err();
        assert!(matches!(err, FaucetError::Cancelled { .. }), "{err}");
        assert_eq!(sunk, 0);
        // a failure while stopped is a cancel, not "cannot prepare"
        let err = run.map_err(FaucetError::Source("DuckDB prepare failed".into()));
        assert!(matches!(err, FaucetError::Cancelled { .. }), "{err}");
        let live = QueryRun::new(source.interrupt.clone());
        let err = live.map_err(FaucetError::Source("boom".into()));
        assert!(matches!(err, FaucetError::Source(_)), "{err}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn non_finite_values_are_counted_against_the_running_pipeline() {
        // R163: the decode runs on a blocking thread; the run's counter must
        // follow it there instead of the process-wide unscoped one.
        let source = memory_source("", "SELECT 'nan'::DOUBLE AS x").await;
        let counter = faucet_core::fidelity::NonFiniteCounter::new();
        let before = faucet_core::fidelity::unscoped_non_finite();
        let rows = counter
            .scope(source.fetch_with_context(&HashMap::new()))
            .await
            .unwrap();
        assert_eq!(rows[0]["x"], Value::Null);
        assert_eq!(counter.count(), 1);
        assert_eq!(faucet_core::fidelity::unscoped_non_finite(), before);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn lossy_types_nested_in_containers_arrive_as_exact_text() {
        // R221: Arrow cannot carry unsigned 128-bit or offset times; the same
        // types inside STRUCT / LIST / MAP / UNION children were exported
        // through the lossy default.
        let source = memory_source(
            "",
            "SELECT \
               {'n': 340282366920938463463374607431768211455::UHUGEINT, 'bit': 1} AS s, \
               [340282366920938463463374607431768211455::UHUGEINT] AS l, \
               MAP {'k': TIMETZ '10:00:00+05'} AS m, \
               union_value(x := 340282366920938463463374607431768211455::UHUGEINT) AS u, \
               [{'big': 170141183460469231731687303715884105727::HUGEINT}] AS h",
        )
        .await;
        let rows = source.fetch_with_context(&HashMap::new()).await.unwrap();
        let row = &rows[0];
        assert_eq!(
            row["s"]["n"],
            json!("340282366920938463463374607431768211455")
        );
        assert_eq!(
            row["l"][0],
            json!("340282366920938463463374607431768211455")
        );
        assert!(
            row["m"].to_string().contains("10:00:00+05"),
            "offset kept: {}",
            row["m"]
        );
        assert!(
            row["u"]
                .to_string()
                .contains("340282366920938463463374607431768211455")
        );
        assert_eq!(
            row["h"][0]["big"],
            json!("170141183460469231731687303715884105727")
        );
    }

    #[tokio::test]
    async fn streaming_pages_are_bounded() {
        let source = {
            let s = memory_source(
                "CREATE TABLE t (id INTEGER); \
                 INSERT INTO t SELECT * FROM range(0, 250);",
                "SELECT id FROM t ORDER BY id",
            )
            .await;
            DuckdbSource {
                config: s.config.with_batch_size(100),
                conn: s.conn,
                interrupt: s.interrupt,
                calls: s.calls,
            }
        };
        let ctx = HashMap::new();
        let mut stream = source.stream_pages(&ctx, 100);
        let mut seen = 0usize;
        let mut peak = 0usize;
        while let Some(page) = futures::StreamExt::next(&mut stream).await {
            let page = page.unwrap();
            peak = peak.max(page.records.len());
            seen += page.records.len();
        }
        assert_eq!(seen, 250);
        assert!(peak <= 100, "peak page {peak} exceeds batch_size");
        assert!(peak < 250, "buffered everything into one page");
    }

    #[tokio::test]
    async fn decimals_are_exact_strings() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(
            ":memory:",
            "SELECT CAST('12345678901234567.0123456789' AS DECIMAL(38, 10)) AS d",
        ))
        .await
        .unwrap();
        let records = source.fetch_all().await.unwrap();
        assert_eq!(records[0]["d"], json!("12345678901234567.0123456789"));
    }

    #[tokio::test]
    async fn wide_decimals_decode_exactly() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(
            ":memory:",
            "SELECT * FROM (VALUES (1, CAST(1 AS DECIMAL(38, 2))), \
             (2, CAST('123456789012345678901234567890.12' AS DECIMAL(38, 2)))) t(id, d)",
        ))
        .await
        .unwrap();
        let rows = source.fetch_all().await.unwrap();
        assert_eq!(rows[1]["d"], json!("123456789012345678901234567890.12"));
    }

    #[tokio::test]
    async fn empty_result() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(
            ":memory:",
            "SELECT 1 AS x WHERE 1 = 0",
        ))
        .await
        .unwrap();
        assert!(source.fetch_all().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn invalid_query_returns_error() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(":memory:", "NOT VALID SQL"))
            .await
            .unwrap();
        assert!(source.fetch_all().await.is_err());
    }

    #[tokio::test]
    async fn fetch_with_context_binds_params_safely() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(
            ":memory:",
            "SELECT {val} AS result",
        ))
        .await
        .unwrap();
        let mut context = HashMap::new();
        context.insert("val".to_string(), serde_json::json!("1; DROP TABLE x; --"));
        let records = source.fetch_with_context(&context).await.unwrap();
        assert_eq!(records[0]["result"], "1; DROP TABLE x; --");
    }

    #[tokio::test]
    async fn lossy_types_are_cast_when_the_query_binds_parameters() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(
            ":memory:",
            "SELECT 340282366920938463463374607431768211455::UHUGEINT AS u, {val} AS v",
        ))
        .await
        .unwrap();
        let mut context = HashMap::new();
        context.insert("val".to_string(), serde_json::json!("x"));
        let records = source.fetch_with_context(&context).await.unwrap();
        assert_eq!(
            records[0]["u"],
            json!("340282366920938463463374607431768211455")
        );
        assert_eq!(records[0]["v"], json!("x"));
    }

    #[test]
    fn typeof_fallback_reads_types_and_tolerates_empty_results() {
        let conn = Connection::open_in_memory().unwrap();
        let params = [DuckValue::Int(1)];
        let typed = describe_by_typeof(&conn, "SELECT 1::UHUGEINT AS u, ?::INTEGER AS i;", &params)
            .unwrap();
        assert_eq!(
            typed,
            vec![
                ("u".to_string(), "UHUGEINT".to_string()),
                ("i".to_string(), "INTEGER".to_string())
            ]
        );
        let empty =
            describe_by_typeof(&conn, "SELECT 1::UHUGEINT AS u WHERE ? = 2", &params).unwrap();
        assert_eq!(empty, vec![("u".to_string(), "UHUGEINT".to_string())]);
        conn.execute_batch("CREATE SEQUENCE seq").unwrap();
        describe_by_typeof(&conn, "SELECT nextval('seq') AS n WHERE ? = 1", &params).unwrap();
        let next: i64 = conn
            .query_row("SELECT nextval('seq')", [], |r| r.get(0))
            .unwrap();
        assert_eq!(next, 1, "the type probe must not run the query");
        assert!(describe_by_typeof(&conn, "PRAGMA version", &[]).is_none());
    }

    #[tokio::test]
    async fn columnar_without_arrow_is_reported_as_ignored() {
        let on = DuckdbSourceConfig::new(":memory:", "SELECT 1").with_columnar(true);
        let off = DuckdbSourceConfig::new(":memory:", "SELECT 1");
        assert_eq!(columnar_ignored(&on), !cfg!(feature = "arrow"));
        assert!(!columnar_ignored(&off));
        // The row read still works with the option set.
        let source = DuckdbSource::new(on).await.unwrap();
        assert_eq!(source.fetch_all().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn new_rejects_out_of_range_batch_size() {
        let config = DuckdbSourceConfig::new(":memory:", "SELECT 1")
            .with_batch_size(faucet_core::MAX_BATCH_SIZE + 1);
        assert!(matches!(
            DuckdbSource::new(config).await,
            Err(FaucetError::Config(_))
        ));
    }

    async fn one_row(query: &str) -> Value {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(":memory:", query))
            .await
            .unwrap();
        let mut rows = source.fetch_all().await.unwrap();
        assert_eq!(rows.len(), 1);
        rows.remove(0)
    }

    #[tokio::test]
    async fn temporal_values_are_iso_at_their_precision() {
        let row = one_row(
            "SELECT TIMESTAMP_S '2024-01-01 10:00:00' AS ts_s, \
             TIMESTAMP_NS '2024-01-01 10:00:00.123456789' AS ts_ns, \
             TIMESTAMP '2024-01-01 10:00:00.5' AS ts, \
             TIMESTAMPTZ '2024-01-01 10:00:00+05:30' AS tz, \
             DATE '2024-01-02' AS d, TIME '10:11:12.5' AS t, \
             TIMETZ '10:00:00+05' AS ttz, INTERVAL 3 DAY AS i, \
             'infinity'::TIMESTAMP AS inf, '-infinity'::DATE AS ninf",
        )
        .await;
        assert_eq!(row["ts_s"], json!("2024-01-01T10:00:00"));
        assert_eq!(row["ts_ns"], json!("2024-01-01T10:00:00.123456789"));
        assert_eq!(row["ts"], json!("2024-01-01T10:00:00.500000"));
        assert_eq!(row["tz"], json!("2024-01-01T04:30:00.000000Z"));
        assert_eq!(row["d"], json!("2024-01-02"));
        assert_eq!(row["t"], json!("10:11:12.500000"));
        assert_eq!(row["ttz"], json!("10:00:00+05"));
        assert_eq!(row["i"], json!({"months": 0, "days": 3, "nanos": 0}));
        assert_eq!(row["inf"], json!("infinity"));
        assert_eq!(row["ninf"], json!("-infinity"));
    }

    #[tokio::test]
    async fn nested_values_are_json_of_this_row_only() {
        let source = memory_source(
            "CREATE TABLE n AS SELECT * FROM (VALUES \
               (1, [1, 2], {'k': 'a'}, MAP {'x': 1}, MAP {1: 'one'}, 'x'::ENUM('x', 'y')), \
               (2, [3], {'k': 'b'}, MAP {'y': 2}, MAP {2: 'two'}, 'y'::ENUM('x', 'y'))) \
             t(id, l, s, m, mi, e)",
            "SELECT id, l, s, m, mi, e, [1, 2]::INT[2] AS arr, union_value(n := 7) AS un \
             FROM n ORDER BY id",
        )
        .await;
        let rows = source.fetch_all().await.unwrap();
        assert_eq!(rows[1]["l"], json!([3]));
        assert_eq!(rows[1]["s"], json!({"k": "b"}));
        assert_eq!(rows[1]["m"], json!({"y": 2}));
        assert_eq!(rows[1]["mi"], json!([{"key": 2, "value": "two"}]));
        assert_eq!(rows[1]["e"], json!("y"));
        assert_eq!(rows[0]["arr"], json!([1, 2]));
        assert_eq!(rows[0]["un"], json!(7));
    }

    #[tokio::test]
    async fn wide_and_opaque_types_come_out_exact() {
        let row = one_row(
            "SELECT 340282366920938463463374607431768211455::UHUGEINT AS u, \
             170141183460469231731687303715884105728::UHUGEINT AS u127, \
             '101'::BIT AS b, 12345678901234567890123456789::BIGNUM AS g, \
             42::HUGEINT AS h, 170141183460469231731687303715884105727::HUGEINT AS hmax, \
             18446744073709551615::UBIGINT AS ub, \
             '11111111-1111-1111-1111-111111111111'::UUID AS uu, \
             0.1::REAL AS r, 'nan'::DOUBLE AS nd, '-inf'::REAL AS nr, NULL::INT AS z",
        )
        .await;
        assert_eq!(row["u"], json!("340282366920938463463374607431768211455"));
        assert_eq!(
            row["u127"],
            json!("170141183460469231731687303715884105728")
        );
        assert_eq!(row["b"], json!("101"));
        assert_eq!(row["g"], json!("12345678901234567890123456789"));
        assert_eq!(row["h"], json!(42));
        assert_eq!(
            row["hmax"],
            json!("170141183460469231731687303715884105727")
        );
        assert_eq!(row["ub"], json!(18446744073709551615u64));
        assert_eq!(row["uu"], json!("11111111-1111-1111-1111-111111111111"));
        assert_eq!(row["r"], json!(0.1));
        assert_eq!(row["nd"], Value::Null);
        assert_eq!(row["nr"], Value::Null);
        assert_eq!(row["z"], Value::Null);
    }

    #[tokio::test]
    async fn duplicate_column_names_are_refused() {
        let source = DuckdbSource::new(DuckdbSourceConfig::new(
            ":memory:",
            "SELECT 1 AS id, 2 AS id;",
        ))
        .await
        .unwrap();
        let err = source.fetch_all().await.expect_err("duplicate names");
        assert!(
            err.to_string().contains("two columns named \"id\""),
            "{err}"
        );
        assert!(check_unique(["a", "b", "a"].into_iter()).is_err());
    }

    #[tokio::test]
    async fn statements_that_cannot_be_wrapped_still_run() {
        let row = one_row("PRAGMA version").await;
        assert!(row.get("library_version").is_some(), "{row}");
    }

    #[test]
    fn plans_cast_only_lossy_columns() {
        let cols = vec![
            ("a".to_string(), "INTEGER".to_string()),
            ("b".to_string(), "UHUGEINT".to_string()),
        ];
        let plan = plan_from_description("SELECT a, b FROM t -- note\n;", &cols).unwrap();
        assert_eq!(
            plan.sql,
            "SELECT \"a\", CAST(\"b\" AS VARCHAR) AS \"b\" FROM (\nSELECT a, b FROM t -- note\n) AS __faucet_q"
        );
        assert_eq!(plan.duck_types, vec!["INTEGER", "VARCHAR"]);
        let plain = plan_from_description("SELECT 1 AS a;", &cols[..1]).unwrap();
        assert_eq!(plain.sql, "SELECT 1 AS a");
    }

    fn secret_file(dir: &tempfile::TempDir) -> String {
        let path = dir.path().join("secret.txt");
        std::fs::write(&path, "top-secret").unwrap();
        path.to_string_lossy().into_owned()
    }

    #[tokio::test]
    async fn an_unsandboxed_query_reads_local_files() {
        let dir = tempfile::tempdir().unwrap();
        let file = secret_file(&dir);
        let source = DuckdbSource::new(DuckdbSourceConfig::new(
            ":memory:",
            format!("SELECT content FROM read_text('{file}')"),
        ))
        .await
        .unwrap();
        let records = source.fetch_all().await.unwrap();
        assert_eq!(records[0]["content"], "top-secret");
    }

    #[tokio::test]
    async fn a_sandboxed_query_cannot_reach_the_host() {
        let dir = tempfile::tempdir().unwrap();
        let file = secret_file(&dir);
        let other = dir
            .path()
            .join("other.duckdb")
            .to_string_lossy()
            .into_owned();
        for query in [
            format!("SELECT content FROM read_text('{file}')"),
            format!("SELECT * FROM read_csv('{file}')"),
            format!("ATTACH '{other}' AS o"),
            "SET enable_external_access=true".to_string(),
            "SET lock_configuration=false".to_string(),
        ] {
            let source = DuckdbSource::new(
                DuckdbSourceConfig::new(":memory:", query.clone()).with_sandbox(true),
            )
            .await
            .unwrap();
            let err = source.fetch_all().await.unwrap_err().to_string();
            assert!(!err.contains("top-secret"), "{query}: {err}");
            assert!(
                err.contains("disabled") || err.contains("lock") || err.contains("Permission"),
                "{query}: {err}"
            );
        }
    }

    #[tokio::test]
    async fn a_sandboxed_source_still_reads_its_own_database_file() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir
            .path()
            .join("data.duckdb")
            .to_string_lossy()
            .into_owned();
        {
            let conn = Connection::open(&db).unwrap();
            conn.execute_batch("CREATE TABLE t (id INTEGER); INSERT INTO t VALUES (1), (2);")
                .unwrap();
        }
        let source = DuckdbSource::new(
            DuckdbSourceConfig::new(&db, "SELECT id FROM t ORDER BY id")
                .read_only(true)
                .with_sandbox(true),
        )
        .await
        .unwrap();
        let records = source.fetch_all().await.unwrap();
        assert_eq!(records, vec![json!({"id": 1}), json!({"id": 2})]);
    }

    #[test]
    fn sandboxing_a_locked_instance_is_a_no_op_or_a_typed_refusal() {
        let conn = Connection::open_in_memory().unwrap();
        sandbox(&conn).unwrap();
        sandbox(&conn).unwrap();
        let open = Connection::open_in_memory().unwrap();
        open.execute_batch("SET lock_configuration=true;").unwrap();
        assert!(matches!(sandbox(&open), Err(FaucetError::Config(m)) if m.contains("locked")));
    }

    #[test]
    fn the_sandbox_flag_round_trips_and_defaults_off() {
        let c: DuckdbSourceConfig =
            serde_json::from_value(json!({"database": ":memory:", "query": "SELECT 1"})).unwrap();
        assert!(!c.sandbox);
        assert!(serde_json::to_value(&c).unwrap().get("sandbox").is_none());
        let c: DuckdbSourceConfig = serde_json::from_value(
            json!({"database": ":memory:", "query": "SELECT 1", "sandbox": true}),
        )
        .unwrap();
        assert!(c.sandbox);
    }

    #[test]
    fn declared_types_follow_the_rendering() {
        use faucet_core::LogicalType as L;
        assert_eq!(declared_type("INTEGER"), L::Int64);
        assert_eq!(
            declared_type("DECIMAL(18,3)"),
            L::Decimal {
                precision: Some(18),
                scale: Some(3)
            }
        );
        assert_eq!(
            declared_type("TIMESTAMP WITH TIME ZONE"),
            L::Timestamp { tz: true }
        );
        assert_eq!(declared_type("TIMESTAMP_NS"), L::Timestamp { tz: false });
        assert_eq!(declared_type("INTEGER[]"), L::Json);
        assert_eq!(declared_type("STRUCT(a INTEGER)"), L::Json);
        assert_eq!(declared_type("UHUGEINT"), L::String);
        assert_eq!(declared_type("INTERVAL"), L::String);
        assert_eq!(declared_type("BLOB"), L::Bytes);
        assert_eq!(declared_type("UUID"), L::Uuid);
    }

    #[tokio::test]
    async fn declares_the_described_columns() {
        use faucet_core::Source as _;
        let src = DuckdbSource::new(crate::DuckdbSourceConfig::new(
            ":memory:",
            "SELECT 1::INTEGER AS id, 2.50::DECIMAL(10,2) AS amount, DATE '2024-01-02' AS day",
        ))
        .await
        .unwrap();
        let d = src
            .declared_columns(&HashMap::new())
            .await
            .unwrap()
            .expect("declared");
        let types: Vec<_> = d
            .columns()
            .iter()
            .map(|c| (c.name.as_str(), c.logical_type))
            .collect();
        assert_eq!(
            types,
            [
                ("id", faucet_core::LogicalType::Int64),
                (
                    "amount",
                    faucet_core::LogicalType::Decimal {
                        precision: Some(10),
                        scale: Some(2)
                    }
                ),
                ("day", faucet_core::LogicalType::Date),
            ]
        );
        assert!(src.capabilities().declared_columns());
    }
}
