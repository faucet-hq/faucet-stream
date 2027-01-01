//! The compiled SQL transform: owns the DuckDB connection and runs each page.

use crate::compile::{
    FileStamp, Reloadable, build_connection, validate_query, validate_statement_count,
};
use crate::config::SqlTransformConfig;
use crate::shovel::{
    ABSENT_MARKER, encode_empty_structs, infer_schema, json_to_record_batch, mark_absent_fields,
    record_batches_to_json, refuse_case_collisions, schema_eq, strip_absent_fields,
    unmark_absent_fields,
};
use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use duckdb::Connection;
use duckdb::vtab::arrow::arrow_recordbatch_to_query_params;
use faucet_core::stage::TransformStage;
use faucet_core::{CancellationToken, FaucetError};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const MAX_OUTPUT_BUFFER_BYTES: usize = 64 * 1024 * 1024;

struct State {
    conn: Connection,
    query: String,
    reloadables: Vec<Reloadable>,
    cached_schema: Option<SchemaRef>,
    preserve_absence: bool,
    pages_seen: u64,
    aggregates: Option<bool>,
    warned: bool,
}

/// A compiled SQL transform. One DuckDB connection, reused across the row's pages.
pub struct SqlTransform {
    state: Arc<Mutex<State>>,
}

impl std::fmt::Debug for SqlTransform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("SqlTransform");
        match self.state.lock() {
            Ok(st) => d.field("query", &st.query),
            Err(e) => d.field("query", &e.into_inner().query),
        };
        d.finish_non_exhaustive()
    }
}

impl SqlTransform {
    /// Build the connection, load reference relations, and validate the query.
    pub fn compile(cfg: &SqlTransformConfig) -> Result<Self, FaucetError> {
        validate_statement_count(&cfg.query)?;
        let (conn, reloadables) = build_connection(cfg)?;
        validate_query(&conn, &cfg.query)?;
        Ok(Self {
            state: Arc::new(Mutex::new(State {
                conn,
                query: cfg.query.clone(),
                reloadables,
                cached_schema: None,
                preserve_absence: preserves_absence(&cfg.query)
                    && crate::absence::marker_unobservable(&cfg.query),
                pages_seen: 0,
                aggregates: None,
                warned: false,
            })),
        })
    }

    /// Consume into a page-level `Value` transform stage.
    pub fn into_page_stage(self) -> TransformStage {
        let state = self.state;
        TransformStage::PageFn(Arc::new(move |records: Vec<Value>| {
            run_page(&state, |state| execute_page(state, records))
        }))
    }

    /// Consume into a `Value` page stage **plus** an Arrow `RecordBatch → Record
    /// Batch` form that shares the same DuckDB connection (#375). The CLI passes
    /// the batch fn to `TransformingSource::new_with_batches`, so a `parquet →
    /// sql → parquet` chain runs Arrow end-to-end (no `Value` materialization)
    /// while any other chain keeps using the `Value` page stage.
    pub fn into_columnar_stage(self) -> (TransformStage, faucet_core::stage::PageFnBatchBox) {
        let rows_state = self.state.clone();
        let batch_state = self.state;
        let stage = TransformStage::PageFn(Arc::new(move |records: Vec<Value>| {
            run_page(&rows_state, |state| execute_page(state, records))
        }));
        let batch: faucet_core::stage::PageFnBatchBox = Arc::new(move |batch: RecordBatch| {
            run_page(&batch_state, |state| execute_batch(state, batch))
        });
        (stage, batch)
    }
}

fn check_cancel(cancel: Option<&CancellationToken>) -> Result<(), FaucetError> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(FaucetError::Cancelled {
            operation: "sql transform page".into(),
        });
    }
    Ok(())
}

fn run_page<T>(
    state: &Mutex<State>,
    run: impl FnOnce(&mut State) -> Result<T, FaucetError>,
) -> Result<T, FaucetError> {
    let cancel = faucet_core::stage::page_job_cancellation();
    let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
    check_cancel(cancel.as_ref())?;
    let _interrupt = cancel
        .as_ref()
        .map(|cancel| PageInterrupt::start(&state.conn, cancel.clone()));
    let result = run(&mut state);
    check_cancel(cancel.as_ref())?;
    result
}

struct PageInterrupt {
    active: Arc<Mutex<bool>>,
    watch: tokio::task::JoinHandle<()>,
}

impl PageInterrupt {
    fn start(conn: &Connection, cancel: CancellationToken) -> Self {
        let active = Arc::new(Mutex::new(true));
        let watched = active.clone();
        let handle = conn.interrupt_handle();
        let watch = tokio::spawn(async move {
            cancel.cancelled().await;
            let mut attempts = tokio::time::interval(Duration::from_millis(10));
            attempts.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                attempts.tick().await;
                let active = watched.lock().unwrap_or_else(|e| e.into_inner());
                if !*active {
                    break;
                }
                handle.interrupt();
            }
        });
        Self { active, watch }
    }
}

impl Drop for PageInterrupt {
    fn drop(&mut self) {
        *self.active.lock().unwrap_or_else(|e| e.into_inner()) = false;
        self.watch.abort();
    }
}

/// Register `batch` into DuckDB and run the query, returning the raw Arrow
/// result batches. Shared by the `Value` path ([`execute_page`]) and the
/// columnar path ([`execute_batch`]) so both use the same #372 chunked
/// registration and the same per-page aggregation-warning state.
fn run_query_batches(st: &mut State, batch: RecordBatch) -> Result<Vec<RecordBatch>, FaucetError> {
    check_cancel(faucet_core::stage::page_job_cancellation().as_ref())?;
    reload_relations(st)?;
    // DuckDB's arrow vtab copies each arrow array into a `DataChunk` whose
    // capacity is `STANDARD_VECTOR_SIZE` (2048); handing it a single batch with
    // more rows than that aborts the process (#372). `register_batch_chunked`
    // slices to <=2048 rows into one `batch` relation, so query semantics are
    // unchanged.
    let limit = batch.num_rows().max(faucet_core::MAX_BATCH_SIZE);
    register_batch_chunked(st, batch)?;

    // First-page aggregation detection (now that `batch` exists).
    if st.aggregates.is_none() {
        st.aggregates = Some(plan_has_aggregate(&st.conn, &st.query));
    }
    st.pages_seen += 1;
    if st.pages_seen >= 2 && st.aggregates == Some(true) && !st.warned {
        st.warned = true;
        tracing::warn!(
            target: "faucet::transform::sql",
            "sql transform with aggregation received multiple pages; aggregation is \
             per-page — set batch_size: 0 for global aggregation"
        );
    }

    let mut stmt = st
        .conn
        .prepare(&st.query)
        .map_err(|e| FaucetError::Transform(format!("sql transform: prepare: {e}")))?;
    collect_output(
        stmt.query_arrow([])
            .map_err(|e| FaucetError::Transform(format!("sql transform: execute: {e}")))?,
        limit,
        MAX_OUTPUT_BUFFER_BYTES,
    )
}

fn collect_output(
    batches: impl IntoIterator<Item = RecordBatch>,
    row_limit: usize,
    byte_limit: usize,
) -> Result<Vec<RecordBatch>, FaucetError> {
    let mut rows = 0usize;
    let mut bytes = 0usize;
    let mut output = Vec::new();
    for batch in batches {
        rows = rows.saturating_add(batch.num_rows());
        if rows > row_limit {
            return Err(FaucetError::BudgetExceeded {
                budget: "sql transform output rows".into(),
                limit: row_limit as u64,
                actual: rows as u64,
            });
        }
        bytes = bytes.saturating_add(batch.get_array_memory_size());
        if bytes > byte_limit {
            return Err(FaucetError::BudgetExceeded {
                budget: "sql transform Arrow output bytes".into(),
                limit: byte_limit as u64,
                actual: bytes as u64,
            });
        }
        output.push(batch);
    }
    Ok(output)
}

fn preserves_absence(query: &str) -> bool {
    let equality_keywords = ["distinct", "group", "union", "intersect", "except", "pivot"];
    !query
        .split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .any(|word| {
            equality_keywords
                .iter()
                .any(|keyword| word.eq_ignore_ascii_case(keyword))
        })
}

fn execute_page(st: &mut State, mut records: Vec<Value>) -> Result<Vec<Value>, FaucetError> {
    if records.is_empty() {
        return Ok(Vec::new());
    }
    // Schema cache: infer once per page, reuse the cached schema on a match,
    // otherwise adopt the freshly inferred one (first page or drift).
    let inferred = infer_schema(&records)?;
    refuse_case_collisions(&inferred)?;
    let mut fresh = encode_empty_structs(inferred);
    let unmarked = fresh.clone();
    let marked = st.preserve_absence && mark_absent_fields(&mut records, &fresh);
    if marked {
        let mut fields: Vec<_> = fresh.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(ABSENT_MARKER, DataType::Utf8, true)));
        fresh = Arc::new(Schema::new(fields));
    }
    let schema = match &st.cached_schema {
        Some(s) if schema_eq(s, &fresh) => s.clone(),
        _ => {
            st.cached_schema = Some(fresh.clone());
            fresh
        }
    };
    let batch = json_to_record_batch(&records, schema)?;
    let mut marked = marked;
    let batches = match run_query_batches(st, batch) {
        Ok(b) => b,
        // The marker column changes `batch`'s shape, which a set operation
        // against another relation refuses: run the page without it (#862 M-013).
        Err(e @ (FaucetError::BudgetExceeded { .. } | FaucetError::Cancelled { .. })) => {
            return Err(e);
        }
        Err(_) if marked => {
            check_cancel(faucet_core::stage::page_job_cancellation().as_ref())?;
            unmark_absent_fields(&mut records);
            marked = false;
            st.pages_seen = st.pages_seen.saturating_sub(1);
            run_query_batches(st, json_to_record_batch(&records, unmarked)?)?
        }
        Err(e) => return Err(e),
    };
    let mut rows = record_batches_to_json(&batches)?;
    if marked {
        strip_absent_fields(&mut rows);
    }
    Ok(rows)
}

/// The columnar analogue of [`execute_page`]: feed an Arrow `RecordBatch`
/// straight to DuckDB and return the result as one `RecordBatch`, with no
/// `Value` materialization on either side.
fn execute_batch(st: &mut State, batch: RecordBatch) -> Result<RecordBatch, FaucetError> {
    if batch.num_rows() == 0 {
        // Empty page: pass through unchanged (the sink skips 0-row batches).
        return Ok(batch);
    }
    refuse_case_collisions(batch.schema_ref())?;
    let batches = run_query_batches(st, batch)?;
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(std::sync::Arc::new(
            arrow::datatypes::Schema::empty(),
        )));
    }
    let schema = batches[0].schema();
    arrow::compute::concat_batches(&schema, &batches)
        .map_err(|e| FaucetError::Transform(format!("sql transform: concat result batches: {e}")))
}

/// DuckDB's fixed vector size — the maximum rows a single arrow array may carry
/// into the arrow vtab without tripping the capacity assertion (#372).
const DUCKDB_VECTOR_SIZE: usize = 2048;

/// Register `batch` as the temp table `batch`, splitting it into <=2048-row
/// slices so an oversized page never aborts the process (#372). The first slice
/// CREATEs the table, the rest INSERT into it — all landing in one relation, so
/// the downstream query is unaffected. `RecordBatch::slice` is zero-copy.
fn register_batch_chunked(st: &mut State, batch: RecordBatch) -> Result<(), FaucetError> {
    let total = batch.num_rows();
    let mut offset = 0;
    let mut first = true;
    // `execute_page` already returned early on empty input, but guard anyway so
    // a zero-row batch still CREATEs an empty `batch` table (matching the prior
    // single-CREATE behaviour) rather than leaving a stale one.
    loop {
        let len = (total - offset).min(DUCKDB_VECTOR_SIZE);
        let slice = batch.slice(offset, len);
        let params = arrow_recordbatch_to_query_params(slice);
        let sql = if first {
            "CREATE OR REPLACE TEMP TABLE batch AS SELECT * FROM arrow(?, ?)"
        } else {
            "INSERT INTO batch SELECT * FROM arrow(?, ?)"
        };
        st.conn
            .execute(sql, params)
            .map_err(|e| FaucetError::Transform(format!("sql transform: register batch: {e}")))?;
        first = false;
        offset += len;
        if offset >= total {
            break;
        }
    }
    Ok(())
}

/// A file whose mtime is at least this old is taken as fully written.
const RELOAD_SETTLE: std::time::Duration = std::time::Duration::from_secs(1);
/// Gap between the two stats taken of a recently modified file.
const RELOAD_RECHECK: std::time::Duration = std::time::Duration::from_millis(100);

/// Whether a changed file can be read: its mtime is old enough, or a second
/// stat taken a moment later saw the same file stamp.
fn settled(
    first: &FileStamp,
    now: std::time::SystemTime,
    recheck: impl FnOnce() -> std::io::Result<FileStamp>,
) -> std::io::Result<bool> {
    let age = now.duration_since(first.modified).unwrap_or_default();
    Ok(age >= RELOAD_SETTLE || recheck()? == *first)
}

#[allow(clippy::disallowed_methods)] // reload polling on a blocking thread
fn reload_relations(st: &mut State) -> Result<(), FaucetError> {
    for r in st.reloadables.iter_mut() {
        let stamp = r.stamp().map_err(|e| reload_error(r, e))?;
        if stamp == r.last_stamp {
            continue;
        }
        if !settled(&stamp, std::time::SystemTime::now(), || {
            std::thread::sleep(RELOAD_RECHECK);
            r.stamp()
        })
        .map_err(|e| reload_error(r, e))?
        {
            tracing::debug!(
                target: "faucet::transform::sql",
                relation = %r.name,
                "reference file is still being written; reloading on a later page"
            );
            continue;
        }
        let tx = st.conn.transaction().map_err(|e| reload_error(r, e))?;
        tx.execute_batch(&r.statement())
            .map_err(|e| reload_error(r, e))?;
        if r.stamp().map_err(|e| reload_error(r, e))? != stamp {
            tx.rollback().map_err(|e| reload_error(r, e))?;
            continue;
        }
        tx.commit().map_err(|e| reload_error(r, e))?;
        r.last_stamp = stamp;
    }
    Ok(())
}

fn reload_error(relation: &Reloadable, error: impl std::fmt::Display) -> FaucetError {
    FaucetError::Transform(format!(
        "sql transform: reload '{}': {error}",
        relation.name
    ))
}

fn plan_has_aggregate(conn: &Connection, query: &str) -> bool {
    let explain = format!("EXPLAIN {query}");
    let mut found = false;
    if let Ok(mut stmt) = conn.prepare(&explain)
        && let Ok(rows) = stmt.query_map([], |row| row.get::<_, String>(1))
    {
        for r in rows.flatten() {
            let u = r.to_uppercase();
            if u.contains("AGGREGATE") || u.contains("GROUP_BY") || u.contains("WINDOW") {
                found = true;
                break;
            }
        }
    }
    found
}

#[cfg(test)]
mod tests {
    fn run_rows(query: &str, rows: Vec<Value>) -> Vec<Value> {
        let cfg = crate::SqlTransformConfig {
            query: query.into(),
            relations: vec![],
            memory_limit: None,
            threads: None,
        };
        let t = SqlTransform::compile(&cfg).unwrap();
        let mut st = t.state.lock().unwrap();
        execute_page(&mut st, rows).unwrap()
    }

    #[test]
    fn whole_row_expressions_never_see_the_absence_marker() {
        let page = || vec![json!({"id": 1, "n": "a"}), json!({"id": 2})];
        let out = run_rows("SELECT CAST(b AS VARCHAR) AS payload FROM batch b", page());
        for row in &out {
            let text = row.to_string();
            assert!(!text.contains("__faucet_absent"), "{text}");
        }
        // The hash equals the hash of the same query over a page with explicit
        // nulls: no marker-tainted value.
        let hashed = run_rows("SELECT md5(CAST(b AS VARCHAR)) AS h FROM batch b", page());
        let explicit = run_rows(
            "SELECT md5(CAST(b AS VARCHAR)) AS h FROM batch b",
            vec![json!({"id": 1, "n": "a"}), json!({"id": 2, "n": null})],
        );
        assert_eq!(hashed, explicit);
    }

    #[test]
    fn a_plain_select_still_drops_absent_keys() {
        let out = run_rows(
            "SELECT * FROM batch",
            vec![json!({"id": 1, "n": "a"}), json!({"id": 2})],
        );
        assert_eq!(out, vec![json!({"id": 1, "n": "a"}), json!({"id": 2})]);
    }

    #[test]
    fn a_columnar_batch_with_case_colliding_columns_is_refused() {
        use arrow::array::Int64Array;
        use arrow::datatypes::{DataType, Field, Schema};
        let schema = Arc::new(Schema::new(vec![
            Field::new("Id", DataType::Int64, true),
            Field::new("id", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![2])),
            ],
        )
        .unwrap();
        let cfg = crate::SqlTransformConfig {
            query: "SELECT * FROM batch".into(),
            relations: vec![],
            memory_limit: None,
            threads: None,
        };
        let t = SqlTransform::compile(&cfg).unwrap();
        let mut st = t.state.lock().unwrap();
        let err = execute_batch(&mut st, batch).unwrap_err();
        assert!(matches!(err, FaucetError::Transform(_)), "{err:?}");
    }

    use super::*;
    use crate::config::SqlTransformConfig;
    use faucet_core::stage::{apply_stages_to_page, compile_stage};
    use serde_json::json;

    #[tokio::test]
    async fn an_interrupted_query_leaves_the_connection_usable() {
        let cancel = CancellationToken::new();
        let worker_cancel = cancel.clone();
        let (started, ready) = tokio::sync::oneshot::channel();
        let page = tokio::task::spawn_blocking(move || {
            let conn = Connection::open_in_memory().unwrap();
            conn.execute_batch("SET threads = 1").unwrap();
            let interrupt = PageInterrupt::start(&conn, worker_cancel);
            started.send(()).unwrap();
            let result = conn.query_row(
                "SELECT sum(i % 17) FROM range(500000000) AS t(i)",
                [],
                |row| row.get::<_, i64>(0),
            );
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("interrupt")
            );
            drop(interrupt);
            let next = conn
                .query_row("SELECT 42", [], |row| row.get::<_, i64>(0))
                .unwrap();
            assert_eq!(next, 42);
        });
        ready.await.unwrap();
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(5), page)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn result_collection_bounds_rows_across_batches() {
        let input = [json!({"id": 1}), json!({"id": 2})];
        let batch = json_to_record_batch(&input, infer_schema(&input).unwrap()).unwrap();
        let error = collect_output([batch.clone(), batch], 3, usize::MAX).unwrap_err();
        assert!(matches!(
            error,
            FaucetError::BudgetExceeded {
                limit: 3,
                actual: 4,
                ..
            }
        ));
    }

    #[test]
    fn wide_result_collection_bounds_buffer_bytes() {
        let input = [json!({"data": "wide".repeat(1024)})];
        let batch = json_to_record_batch(&input, infer_schema(&input).unwrap()).unwrap();
        let limit = batch.get_array_memory_size();
        let error = collect_output([batch.clone(), batch], 3, limit).unwrap_err();
        assert!(
            matches!(error, FaucetError::BudgetExceeded { budget, actual, .. }
            if budget == "sql transform Arrow output bytes" && actual == 2 * limit as u64)
        );
    }

    fn run(query: &str, rows: Vec<Value>) -> Vec<Value> {
        let cfg = SqlTransformConfig {
            query: query.into(),
            relations: vec![],
            memory_limit: None,
            threads: Some(1),
        };
        let stage = compile_stage(&SqlTransform::compile(&cfg).unwrap().into_page_stage()).unwrap();
        apply_stages_to_page(rows, std::slice::from_ref(&stage)).unwrap()
    }

    // #372: a page larger than DuckDB's 2048-row vector size used to abort the
    // whole process inside the arrow vtab. After chunked registration it must
    // pass through cleanly.
    #[test]
    fn large_page_passthrough_does_not_abort() {
        let rows: Vec<Value> = (0..10_000).map(|i| json!({"id": i, "v": i * 2})).collect();
        let out = run("SELECT * FROM batch", rows);
        assert_eq!(out.len(), 10_000, "every row of a >2048-row page survives");
        // Spot-check a row past the first vector boundary.
        assert_eq!(out[5_000]["id"], json!(5_000));
    }

    // Chunked registration lands every slice in one `batch` relation, so a
    // GROUP BY still aggregates over the whole page, not per-2048-chunk.
    #[test]
    fn large_page_aggregate_is_global_over_the_whole_page() {
        let rows: Vec<Value> = (0..5_000).map(|i| json!({"k": i % 4, "v": 1})).collect();
        let out = run(
            "SELECT k, COUNT(*) AS n FROM batch GROUP BY k ORDER BY k",
            rows,
        );
        assert_eq!(out.len(), 4, "one group per key");
        let total: i64 = out.iter().map(|r| r["n"].as_i64().unwrap()).sum();
        assert_eq!(total, 5_000, "every row counted exactly once across chunks");
        for r in &out {
            assert_eq!(r["n"], json!(1_250), "5000 rows / 4 keys = 1250 each");
        }
    }

    #[test]
    fn a_changed_file_reloads_only_once_it_is_stable() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let fresh = FileStamp::read(file.path()).unwrap();
        let now = fresh.modified;
        assert!(settled(&fresh, now, || FileStamp::read(file.path())).unwrap());

        file.as_file().set_len(20).unwrap();
        file.as_file().set_modified(now).unwrap();
        assert!(!settled(&fresh, now, || FileStamp::read(file.path())).unwrap());
        assert!(settled(&fresh, now, || Err(std::io::ErrorKind::NotFound.into())).is_err());
        assert!(settled(&fresh, now + RELOAD_SETTLE, || panic!("old file")).unwrap());
    }

    #[test]
    fn decimals_and_hugeints_survive_exactly() {
        let out = run(
            "SELECT CAST('1234567890123456789012345678.0123456789' AS DECIMAL(38,10)) AS big, \
                    CAST(12.34 AS DECIMAL(10,2)) AS small, \
                    CAST(170141183460469231731687303715884105727 AS HUGEINT) AS huge, \
                    SUM(v) AS total \
             FROM batch",
            vec![json!({"v": 1}), json!({"v": 2})],
        );
        assert_eq!(
            out[0]["big"],
            json!("1234567890123456789012345678.0123456789")
        );
        assert_eq!(out[0]["small"], json!(12.34));
        assert_eq!(
            out[0]["huge"],
            json!("170141183460469231731687303715884105727")
        );
        assert_eq!(out[0]["total"], json!(3));
    }

    #[test]
    fn a_field_that_is_always_empty_object_round_trips() {
        let out = run(
            "SELECT * FROM batch ORDER BY id",
            vec![
                json!({"id": 1, "metadata": {}, "nested": {"inner": {}}, "list": [{}]}),
                json!({"id": 2, "metadata": {}, "nested": {"inner": {}}, "list": []}),
            ],
        );
        assert_eq!(out[0]["metadata"], json!({}));
        assert_eq!(out[0]["nested"], json!({"inner": {}}));
        assert_eq!(out[0]["list"], json!([{}]));
        assert_eq!(out[1]["id"], json!(2));
    }

    #[test]
    fn empty_objects_keep_their_type_under_sql_aliases() {
        let out = run(
            "SELECT batch.metadata AS renamed, '{}' AS metadata FROM batch ORDER BY id",
            vec![
                json!({"id": 1, "metadata": {}}),
                json!({"id": 2, "metadata": null}),
            ],
        );
        assert_eq!(
            out,
            vec![
                json!({"renamed": {}, "metadata": "{}"}),
                json!({"renamed": null, "metadata": "{}"}),
            ]
        );
    }

    #[test]
    fn grouped_queries_are_marked_as_aggregates() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE batch AS SELECT 1 AS k, 2 AS v")
            .unwrap();
        assert!(plan_has_aggregate(
            &conn,
            "SELECT k, SUM(v) FROM batch GROUP BY k"
        ));
        assert!(!plan_has_aggregate(&conn, "SELECT k, v FROM batch"));
    }

    #[test]
    fn keys_differing_only_by_case_are_refused() {
        let cfg = SqlTransformConfig {
            query: "SELECT * FROM batch".into(),
            relations: vec![],
            memory_limit: None,
            threads: Some(1),
        };
        let stage = compile_stage(&SqlTransform::compile(&cfg).unwrap().into_page_stage()).unwrap();
        let err = apply_stages_to_page(vec![json!({"a": 1, "A": 2})], std::slice::from_ref(&stage))
            .unwrap_err();
        assert!(
            format!("{err}").contains("differ only by letter case"),
            "{err}"
        );
        let err = apply_stages_to_page(
            vec![json!({"o": {"k": 1, "K": 2}})],
            std::slice::from_ref(&stage),
        )
        .unwrap_err();
        assert!(format!("{err}").contains("'o.k'"), "{err}");
    }

    // The <=2048 fast path (single CREATE) is unchanged.
    #[test]
    fn small_page_still_works() {
        let out = run(
            "SELECT id FROM batch WHERE id >= 1 ORDER BY id",
            vec![json!({"id": 0}), json!({"id": 1}), json!({"id": 2})],
        );
        assert_eq!(out.len(), 2);
        assert_eq!(out[0]["id"], json!(1));
    }

    /// The columnar (#375) form: `into_columnar_stage` yields a `RecordBatch →
    /// RecordBatch` fn; feed a batch straight in and get one back, no `Value`.
    fn batch_fn(query: &str) -> faucet_core::stage::PageFnBatchBox {
        let cfg = SqlTransformConfig {
            query: query.into(),
            relations: vec![],
            memory_limit: None,
            threads: Some(1),
        };
        let (stage, batch) = SqlTransform::compile(&cfg).unwrap().into_columnar_stage();
        // The row form is a plain page stage; the batch form is what we test.
        assert!(matches!(stage, TransformStage::PageFn(_)));
        batch
    }

    #[test]
    fn columnar_batch_fn_transforms_record_batch() {
        let bf = batch_fn("SELECT id, v * 2 AS doubled FROM batch WHERE id >= 1 ORDER BY id");
        let input = faucet_core::columnar::values_to_record_batch_inferred(&[
            json!({"id": 0, "v": 5}),
            json!({"id": 1, "v": 10}),
            json!({"id": 2, "v": 20}),
        ])
        .unwrap();
        let out = bf(input).unwrap();
        let rows = faucet_core::columnar::record_batch_to_values(&out).unwrap();
        assert_eq!(rows.len(), 2, "WHERE id >= 1 keeps two rows");
        assert_eq!(rows[0]["id"], json!(1));
        assert_eq!(rows[0]["doubled"], json!(20));
        assert_eq!(rows[1]["doubled"], json!(40));
    }

    // #372 on the columnar path: a >2048-row inbound batch must not abort.
    #[test]
    fn columnar_batch_fn_handles_large_batch() {
        let bf = batch_fn("SELECT * FROM batch");
        let recs: Vec<Value> = (0..5_000).map(|i| json!({"id": i})).collect();
        let input = faucet_core::columnar::values_to_record_batch_inferred(&recs).unwrap();
        let out = bf(input).unwrap();
        assert_eq!(out.num_rows(), 5_000);
    }
}
