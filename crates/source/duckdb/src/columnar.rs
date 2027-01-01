//! The opt-in scalar columnar read (`columnar: true`, #1191).
//!
//! DuckDB already returns Arrow, so the batches are built from the engine's own
//! arrays, not from per-cell pushes: each 2048-row chunk is *conformed* to the
//! scalar kinds ([`faucet_core::columnar::scalar::ScalarKind`]) the row path's
//! schema inference gives the same values, sliced into pages of exactly
//! `batch_size` rows (the row path cuts its pages across chunk boundaries the
//! same way) and joined with `concat`.
//!
//! The contract is the shared one: `record_batch_to_values` of an emitted batch
//! equals, value for value and key for key, the records the row path emits for
//! the same rows, with the same non-finite count. Anything a batch cannot hold
//! under it is read as rows: the statement as a whole when a column has no exact
//! scalar kind (decided from the post-cast DuckDB types before the first send),
//! or, when a chunk surprises the conform step, that chunk and the rest of the
//! statement (the in-flight partial page is converted back, exactly, and
//! completed as a rows page to the same `batch_size` boundary).
//!
//! Non-finite values are counted **once**, at the one conform that produces the
//! stored null: a chunk is conformed check-then-count (a local tally applied to
//! the run counter only when the whole chunk conformed). A chunk that fails is
//! rendered from the original, unscrubbed batch by the row path's converter,
//! which counts it once.

use crate::convert;
use duckdb::arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, Int64Array, NullArray, StringBuilder,
};
use duckdb::arrow::compute::{concat, max};
use duckdb::arrow::datatypes::{
    DataType, Field, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, Schema,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use duckdb::arrow::record_batch::RecordBatch;
use faucet_core::columnar::scalar::{Reason, ScalarKind, ScalarPager, ScalarSchema};
use faucet_core::columnar::{ColumnarPage, ScalarReadPage};
use faucet_core::{CallContext, FaucetError};
use serde_json::Value;
use std::sync::Arc;

/// The duckdb Arrow major must be the workspace's: a page built here is handed
/// to the pipeline as `faucet_core`'s batch type. A drift fails to compile.
#[allow(dead_code)]
fn arrow_type_identity(batch: RecordBatch) -> ColumnarPage {
    ColumnarPage::new(batch, None)
}

/// The scalar kind a (post-cast) DuckDB type is read as, or `None` when its
/// values are not one exact scalar shape (`HUGEINT`/`UHUGEINT` as a number or
/// text depending on size, `INTERVAL`, nested types, `UNION`, anything unknown).
pub(crate) fn scalar_kind(duck_type: &str) -> Option<ScalarKind> {
    let t = duck_type.trim().to_ascii_uppercase();
    match t.as_str() {
        "BOOLEAN" | "BOOL" => Some(ScalarKind::Bool),
        "TINYINT" | "SMALLINT" | "INTEGER" | "BIGINT" | "UTINYINT" | "USMALLINT" | "UINTEGER" => {
            Some(ScalarKind::Int)
        }
        "UBIGINT" => Some(ScalarKind::U64),
        "DOUBLE" | "FLOAT" => Some(ScalarKind::Float),
        // Rendered as text by the row path: text, exact decimals, binary
        // (base64), temporal values, UUIDs and enum labels.
        "VARCHAR"
        | "BLOB"
        | "DATE"
        | "TIME"
        | "UUID"
        | "TIMESTAMP"
        | "TIMESTAMP_S"
        | "TIMESTAMP_MS"
        | "TIMESTAMP_NS"
        | "TIMESTAMP WITH TIME ZONE" => Some(ScalarKind::Text),
        // `)` must close the type: `DECIMAL(18,3)[]` / `ENUM('a')[3]` are lists
        // and array types, not scalars.
        _ if (t.starts_with("DECIMAL(") || t.starts_with("ENUM(")) && t.ends_with(')') => {
            Some(ScalarKind::Text)
        }
        _ => None,
    }
}

/// The kind of a column when the statement could not be described (no DuckDB
/// types): only plain Arrow types, conservatively (a `Decimal128(_, 0)` may be
/// a `HUGEINT`, which the row path renders by its DuckDB type).
fn arrow_kind(data_type: &DataType) -> Option<ScalarKind> {
    match data_type {
        DataType::Boolean => Some(ScalarKind::Bool),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => Some(ScalarKind::Int),
        DataType::UInt64 => Some(ScalarKind::U64),
        DataType::Float32 | DataType::Float64 => Some(ScalarKind::Float),
        DataType::Utf8 => Some(ScalarKind::Text),
        _ => None,
    }
}

/// The statement's scalar plan: names, kinds, the DuckDB type hints the row
/// path's converter takes, and the Arrow column order (the order
/// `serde_json::Map` iterates).
struct ScalarPlan {
    names: Vec<String>,
    kinds: Vec<ScalarKind>,
    hints: Vec<String>,
    order: Vec<usize>,
}

impl ScalarPlan {
    /// Decide from the first chunk's schema and the statement's DuckDB types
    /// (empty when it could not be described).
    fn new(duck_types: &[String], batch: &RecordBatch) -> Result<Self, Reason> {
        let schema = batch.schema();
        let hinted = duck_types.len() == schema.fields().len();
        let mut kinds = Vec::with_capacity(schema.fields().len());
        for (i, field) in schema.fields().iter().enumerate() {
            let kind = if hinted {
                scalar_kind(&duck_types[i])
            } else {
                arrow_kind(field.data_type())
            };
            kinds.push(kind.ok_or(if hinted {
                Reason::UnsupportedType
            } else {
                Reason::DescribeFailed
            })?);
        }
        let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        // Empty and repeated (exact-case) names are refused here, as for every
        // scalar read.
        ScalarSchema::new(names.clone(), kinds.clone()).ok_or(Reason::EmptyColumns)?;
        let mut order: Vec<usize> = (0..names.len()).collect();
        if !faucet_core::columnar::scalar::map_preserves_order() {
            order.sort_by(|a, b| names[*a].cmp(&names[*b]));
        }
        let hints = if hinted {
            duck_types.to_vec()
        } else {
            vec![String::new(); names.len()]
        };
        Ok(Self {
            names,
            kinds,
            hints,
            order,
        })
    }
}

fn prim_to_i64<S, T>(array: &ArrayRef) -> ArrayRef
where
    S: duckdb::arrow::datatypes::ArrowPrimitiveType<Native = T>,
    T: Into<i64> + Copy,
{
    Arc::new(
        array
            .as_primitive::<S>()
            .unary::<_, Int64Type>(|v| v.into()),
    )
}

/// One integer column as `Int64` (nulls kept), or `None` for another type.
fn int_column(array: &ArrayRef) -> Option<ArrayRef> {
    Some(match array.data_type() {
        DataType::Int64 => array.clone(),
        DataType::Int8 => prim_to_i64::<Int8Type, i8>(array),
        DataType::Int16 => prim_to_i64::<Int16Type, i16>(array),
        DataType::Int32 => prim_to_i64::<Int32Type, i32>(array),
        DataType::UInt8 => prim_to_i64::<UInt8Type, u8>(array),
        DataType::UInt16 => prim_to_i64::<UInt16Type, u16>(array),
        DataType::UInt32 => prim_to_i64::<UInt32Type, u32>(array),
        _ => return None,
    })
}

/// One float column as `Float64`, a non-finite cell scrubbed to null and
/// tallied (not counted: the caller counts when the whole chunk conformed).
fn float_column(array: &ArrayRef, tally: &mut u64) -> Option<ArrayRef> {
    match array.data_type() {
        DataType::Float64 => {
            let a = array.as_primitive::<Float64Type>();
            let bad = a
                .values()
                .iter()
                .enumerate()
                .any(|(i, v)| !v.is_finite() && a.is_valid(i));
            if !bad {
                return Some(array.clone());
            }
            let out: Float64Array = a
                .iter()
                .map(|v| match v {
                    Some(v) if v.is_finite() => Some(v),
                    Some(_) => {
                        *tally += 1;
                        None
                    }
                    None => None,
                })
                .collect();
            Some(Arc::new(out))
        }
        DataType::Float32 => {
            let a = array.as_primitive::<Float32Type>();
            let mut shape_ok = true;
            let out: Float64Array = a
                .iter()
                .map(|v| match v {
                    Some(v) if v.is_finite() => {
                        // Finite: `float32` does not count, so it is the row
                        // path's own rendering.
                        match faucet_core::fidelity::float32(v) {
                            Value::Number(n) => n.as_f64(),
                            _ => {
                                shape_ok = false;
                                None
                            }
                        }
                    }
                    Some(_) => {
                        *tally += 1;
                        None
                    }
                    None => None,
                })
                .collect();
            shape_ok.then(|| Arc::new(out) as ArrayRef)
        }
        _ => None,
    }
}

/// One text column as `Utf8`: the engine's own array when it is one, else the
/// row path's converter's strings (decimals, temporal values, base64, ...).
fn text_column(array: &ArrayRef, hint: &str) -> Result<ArrayRef, Reason> {
    if matches!(array.data_type(), DataType::Utf8) {
        return Ok(array.clone());
    }
    let values = convert::array_to_values(array, hint).map_err(|_| Reason::Backend)?;
    let mut bytes = 0usize;
    for v in &values {
        match v {
            Value::String(s) => bytes += s.len(),
            Value::Null => {}
            _ => return Err(Reason::CellSurprise),
        }
    }
    if bytes >= i32::MAX as usize {
        return Err(Reason::TextTooLarge);
    }
    let mut b = StringBuilder::with_capacity(values.len(), bytes);
    for v in &values {
        match v {
            Value::String(s) => b.append_value(s),
            _ => b.append_null(),
        }
    }
    Ok(Arc::new(b.finish()))
}

/// Conform one chunk's columns (source order) to their kinds. Returns the
/// columns and the non-finite tally, applied by the caller only on success.
fn conform(plan: &ScalarPlan, batch: &RecordBatch) -> Result<(Vec<ArrayRef>, u64), Reason> {
    let schema = batch.schema();
    if schema.fields().len() != plan.names.len()
        || schema
            .fields()
            .iter()
            .zip(&plan.names)
            .any(|(f, n)| f.name() != n)
    {
        return Err(Reason::Backend);
    }
    let mut tally = 0u64;
    let mut out = Vec::with_capacity(plan.names.len());
    for (i, array) in batch.columns().iter().enumerate() {
        let column = match plan.kinds[i] {
            ScalarKind::Bool => {
                matches!(array.data_type(), DataType::Boolean).then(|| array.clone())
            }
            ScalarKind::Int => int_column(array),
            ScalarKind::U64 => matches!(array.data_type(), DataType::UInt64).then(|| array.clone()),
            ScalarKind::Float => float_column(array, &mut tally),
            ScalarKind::Text => Some(text_column(array, &plan.hints[i])?),
            _ => None,
        };
        out.push(column.ok_or(Reason::CellSurprise)?);
    }
    Ok((out, tally))
}

/// The page's batch: columns joined, an all-null column a `NullArray` (the row
/// path infers `Null` for it), a `UBIGINT` column `Int64` unless a value is
/// above `i64::MAX` (the row path's per-page rule), columns in map order.
fn page_batch(plan: &ScalarPlan, pending: &[Vec<ArrayRef>]) -> Result<RecordBatch, Reason> {
    let mut columns = Vec::with_capacity(plan.names.len());
    for i in 0..plan.names.len() {
        let parts: Vec<&dyn Array> = pending.iter().map(|p| p[i].as_ref()).collect();
        let joined: ArrayRef = if parts.len() == 1 {
            pending[0][i].clone()
        } else {
            concat(&parts).map_err(|_| Reason::TextTooLarge)?
        };
        let column: ArrayRef = if joined.null_count() == joined.len() {
            Arc::new(NullArray::new(joined.len()))
        } else if plan.kinds[i] == ScalarKind::U64 {
            let a = joined.as_primitive::<UInt64Type>();
            if max(a).is_some_and(|m| m <= i64::MAX as u64) {
                let narrowed: Int64Array = a.unary(|v| v as i64);
                Arc::new(narrowed)
            } else {
                joined
            }
        } else {
            joined
        };
        columns.push(column);
    }
    let fields: Vec<Field> = plan
        .order
        .iter()
        .map(|&i| Field::new(&plan.names[i], columns[i].data_type().clone(), true))
        .collect();
    let arrays: Vec<ArrayRef> = plan.order.iter().map(|&i| columns[i].clone()).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|_| Reason::Backend)
}

/// The row path's records for already conformed columns (source order); exact
/// by the contract and counting nothing (a conformed column has no non-finite).
fn values_of(plan: &ScalarPlan, columns: &[ArrayRef]) -> Result<Vec<Value>, FaucetError> {
    let fields: Vec<Field> = plan
        .names
        .iter()
        .zip(columns)
        .map(|(n, c)| Field::new(n, c.data_type().clone(), true))
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns.to_vec())
        .map_err(|e| FaucetError::Source(format!("DuckDB columnar read: {e}")))?;
    faucet_core::columnar::record_batch_to_values(&batch)
}

/// The scalar state: conformed slices of the page in progress.
struct State {
    plan: ScalarPlan,
    chunk: usize,
    pending: Vec<Vec<ArrayRef>>,
    pending_rows: usize,
}

/// The outcome of one chunk.
struct Pushed {
    pages: Vec<RecordBatch>,
    /// Set when the read demotes to rows: why, and the records of every row
    /// not yet emitted (the in-flight partial page, then the rest of the chunk).
    demoted: Option<(Reason, Vec<Value>)>,
}

impl State {
    fn new(plan: ScalarPlan, batch_size: usize) -> Self {
        Self {
            plan,
            chunk: batch_size.max(1),
            pending: Vec::new(),
            pending_rows: 0,
        }
    }

    /// The in-flight partial page as records, leaving nothing pending.
    fn drain_values(&mut self) -> Result<Vec<Value>, FaucetError> {
        let mut records = Vec::with_capacity(self.pending_rows);
        for piece in std::mem::take(&mut self.pending) {
            records.extend(values_of(&self.plan, &piece)?);
        }
        self.pending_rows = 0;
        Ok(records)
    }

    fn push(&mut self, batch: &RecordBatch) -> Result<Pushed, FaucetError> {
        let n = batch.num_rows();
        let (columns, tally) = match conform(&self.plan, batch) {
            Ok(done) => done,
            Err(reason) => {
                // Not conformed, not counted: the row path's converter renders
                // the original batch and counts it once.
                let mut records = self.drain_values()?;
                records.extend(convert::batch_to_values(batch, &self.plan.hints)?);
                return Ok(Pushed {
                    pages: Vec::new(),
                    demoted: Some((reason, records)),
                });
            }
        };
        for _ in 0..tally {
            faucet_core::fidelity::record_non_finite();
        }
        let mut pages = Vec::new();
        let mut offset = 0;
        while offset < n {
            let take = (n - offset).min(self.chunk - self.pending_rows);
            self.pending
                .push(columns.iter().map(|c| c.slice(offset, take)).collect());
            self.pending_rows += take;
            offset += take;
            if self.pending_rows == self.chunk {
                match page_batch(&self.plan, &self.pending) {
                    Ok(page) => {
                        pages.push(page);
                        self.pending.clear();
                        self.pending_rows = 0;
                    }
                    Err(reason) => {
                        let mut records = self.drain_values()?;
                        if offset < n {
                            let rest: Vec<ArrayRef> = columns
                                .iter()
                                .map(|c| c.slice(offset, n - offset))
                                .collect();
                            records.extend(values_of(&self.plan, &rest)?);
                        }
                        return Ok(Pushed {
                            pages,
                            demoted: Some((reason, records)),
                        });
                    }
                }
            }
        }
        Ok(Pushed {
            pages,
            demoted: None,
        })
    }
}

enum Mode {
    Undecided,
    Scalar(State),
    Rows(ScalarPager),
}

/// The one reader of a scalar read: decides on the first chunk (before the first
/// send), then builds batches, or reads rows through the shared rows pager.
pub(crate) struct Reader {
    batch_size: usize,
    calls: CallContext,
    mode: Mode,
}

/// Count and log a scalar read served on rows.
pub(crate) fn note_fallback(calls: &CallContext, reason: Reason, detail: &str) {
    calls.scalar_fallback(reason.as_str());
    faucet_core::columnar::scalar::log_fallback_once(calls, "duckdb", reason, detail);
}

fn batch_page(batch: RecordBatch) -> ScalarReadPage {
    ScalarReadPage::Batch(ColumnarPage::new(batch, None))
}

impl Reader {
    pub(crate) fn new(batch_size: usize, calls: CallContext) -> Self {
        Self {
            batch_size,
            calls,
            mode: Mode::Undecided,
        }
    }

    /// Turn the scalar state into a rows pager holding `records`, returning
    /// the rows pages they complete.
    fn demote(
        &mut self,
        reason: Reason,
        records: Vec<Value>,
        pages: &mut Vec<ScalarReadPage>,
    ) -> Result<(), FaucetError> {
        self.calls.scalar_fallback(reason.as_str());
        tracing::info!(
            reason = reason.as_str(),
            "DuckDB columnar read demoted to rows for the rest of the statement"
        );
        let mut pager = ScalarPager::rows(self.batch_size);
        for record in records {
            if let Some(page) = pager.push_record(record)? {
                pages.push(page);
            }
        }
        self.mode = Mode::Rows(pager);
        Ok(())
    }

    /// Feed one chunk; returns the pages it completes.
    pub(crate) fn feed(
        &mut self,
        batch: &RecordBatch,
        duck_types: &[String],
    ) -> Result<Vec<ScalarReadPage>, FaucetError> {
        if batch.num_rows() == 0 {
            return Ok(Vec::new());
        }
        if matches!(self.mode, Mode::Undecided) {
            self.mode = match ScalarPlan::new(duck_types, batch) {
                Ok(plan) => Mode::Scalar(State::new(plan, self.batch_size)),
                Err(reason) => {
                    note_fallback(
                        &self.calls,
                        reason,
                        "the statement has a column with no exact scalar kind",
                    );
                    Mode::Rows(ScalarPager::rows(self.batch_size))
                }
            };
        }
        let mut pages = Vec::new();
        match &mut self.mode {
            Mode::Scalar(state) => {
                let pushed = state.push(batch)?;
                pages.extend(pushed.pages.into_iter().map(batch_page));
                if let Some((reason, records)) = pushed.demoted {
                    self.demote(reason, records, &mut pages)?;
                }
            }
            Mode::Rows(pager) => {
                for record in convert::batch_to_values(batch, duck_types)? {
                    if let Some(page) = pager.push_record(record)? {
                        pages.push(page);
                    }
                }
            }
            Mode::Undecided => {}
        }
        Ok(pages)
    }

    /// The final partial page, if any. Never an empty page.
    pub(crate) fn finish(&mut self) -> Result<Option<ScalarReadPage>, FaucetError> {
        match &mut self.mode {
            Mode::Undecided => Ok(None),
            Mode::Rows(pager) => pager.finish(),
            Mode::Scalar(state) => {
                if state.pending_rows == 0 {
                    return Ok(None);
                }
                match page_batch(&state.plan, &state.pending) {
                    Ok(page) => Ok(Some(batch_page(page))),
                    Err(reason) => {
                        let records = state.drain_values()?;
                        let mut pages = Vec::new();
                        self.demote(reason, records, &mut pages)?;
                        match &mut self.mode {
                            Mode::Rows(pager) => pager.finish(),
                            _ => Ok(None),
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use duckdb::arrow::array::{BooleanArray, Float32Array, Int32Array, StringArray, UInt64Array};
    use serde_json::json;

    fn calls() -> CallContext {
        CallContext::new()
    }

    #[test]
    fn duck_types_map_to_kinds() {
        for (t, k) in [
            ("BOOLEAN", Some(ScalarKind::Bool)),
            ("TINYINT", Some(ScalarKind::Int)),
            ("SMALLINT", Some(ScalarKind::Int)),
            ("INTEGER", Some(ScalarKind::Int)),
            ("BIGINT", Some(ScalarKind::Int)),
            ("UTINYINT", Some(ScalarKind::Int)),
            ("USMALLINT", Some(ScalarKind::Int)),
            ("UINTEGER", Some(ScalarKind::Int)),
            ("UBIGINT", Some(ScalarKind::U64)),
            ("DOUBLE", Some(ScalarKind::Float)),
            ("FLOAT", Some(ScalarKind::Float)),
            ("VARCHAR", Some(ScalarKind::Text)),
            ("DECIMAL(18,3)", Some(ScalarKind::Text)),
            ("DECIMAL(38,0)", Some(ScalarKind::Text)),
            ("BLOB", Some(ScalarKind::Text)),
            ("DATE", Some(ScalarKind::Text)),
            ("TIME", Some(ScalarKind::Text)),
            ("UUID", Some(ScalarKind::Text)),
            ("TIMESTAMP", Some(ScalarKind::Text)),
            ("TIMESTAMP_NS", Some(ScalarKind::Text)),
            ("TIMESTAMP WITH TIME ZONE", Some(ScalarKind::Text)),
            ("ENUM('a', 'b')", Some(ScalarKind::Text)),
            ("DECIMAL(18,3)[]", None),
            ("DECIMAL(18,3)[3]", None),
            ("ENUM('a')[]", None),
            ("HUGEINT", None),
            ("UHUGEINT", None),
            ("INTERVAL", None),
            ("INTEGER[]", None),
            ("STRUCT(a INTEGER)", None),
            ("MAP(VARCHAR, INTEGER)", None),
            ("UNION(a INTEGER)", None),
            ("SOMETHING NEW", None),
        ] {
            assert_eq!(scalar_kind(t), k, "{t}");
        }
    }

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
            .collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            columns.into_iter().map(|(_, a)| a).collect(),
        )
        .unwrap()
    }

    fn types(t: &[&str]) -> Vec<String> {
        t.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn conform_scrubs_and_tallies_non_finite_without_counting() {
        let b = batch(vec![
            (
                "d",
                Arc::new(Float64Array::from(vec![Some(1.5), Some(f64::NAN), None])) as ArrayRef,
            ),
            (
                "f",
                Arc::new(Float32Array::from(vec![
                    Some(0.1f32),
                    Some(f32::INFINITY),
                    None,
                ])) as ArrayRef,
            ),
        ]);
        let plan = ScalarPlan::new(&types(&["DOUBLE", "FLOAT"]), &b).unwrap();
        let (cols, tally) = conform(&plan, &b).unwrap();
        assert_eq!(tally, 2);
        let d = cols[0].as_primitive::<Float64Type>();
        assert_eq!(d.value(0), 1.5);
        assert!(d.is_null(1) && d.is_null(2));
        let f = cols[1].as_primitive::<Float64Type>();
        assert_eq!(f.value(0), 0.1, "a FLOAT keeps its shortest decimal");
        assert!(f.is_null(1));
    }

    #[test]
    fn a_chunk_of_another_arrow_type_is_a_surprise() {
        let first = batch(vec![("a", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]);
        let plan = ScalarPlan::new(&types(&["INTEGER"]), &first).unwrap();
        let other = batch(vec![(
            "a",
            Arc::new(StringArray::from(vec!["x"])) as ArrayRef,
        )]);
        assert_eq!(conform(&plan, &other).err(), Some(Reason::CellSurprise));
    }

    #[test]
    fn unsupported_types_and_missing_describe_read_rows() {
        let b = batch(vec![("a", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]);
        assert_eq!(
            ScalarPlan::new(&types(&["HUGEINT"]), &b).err(),
            Some(Reason::UnsupportedType)
        );
        // No DESCRIBE: only plain Arrow types are read as batches.
        assert!(ScalarPlan::new(&[], &b).is_ok());
        let dec = batch(vec![(
            "a",
            Arc::new(
                duckdb::arrow::array::Decimal128Array::from(vec![1i128])
                    .with_precision_and_scale(38, 0)
                    .unwrap(),
            ) as ArrayRef,
        )]);
        assert_eq!(
            ScalarPlan::new(&[], &dec).err(),
            Some(Reason::DescribeFailed)
        );
    }

    #[test]
    fn pages_cut_across_chunk_boundaries_at_batch_size() {
        let mut reader = Reader::new(3, calls());
        let t = types(&["INTEGER", "VARCHAR"]);
        let chunk = |range: std::ops::Range<i32>| {
            batch(vec![
                (
                    "n",
                    Arc::new(Int32Array::from_iter_values(range.clone())) as ArrayRef,
                ),
                (
                    "s",
                    Arc::new(StringArray::from_iter_values(
                        range.map(|v| format!("v{v}")),
                    )) as ArrayRef,
                ),
            ])
        };
        let mut sizes = Vec::new();
        for page in reader.feed(&chunk(0..2), &t).unwrap() {
            sizes.push(page_rows(&page));
        }
        for page in reader.feed(&chunk(2..7), &t).unwrap() {
            sizes.push(page_rows(&page));
        }
        if let Some(page) = reader.finish().unwrap() {
            sizes.push(page_rows(&page));
        }
        assert_eq!(sizes, vec![3, 3, 1]);
    }

    fn page_rows(page: &ScalarReadPage) -> usize {
        match page {
            ScalarReadPage::Batch(p) => p.num_rows(),
            ScalarReadPage::Rows(p) => p.records.len(),
        }
    }

    #[test]
    fn an_all_null_column_is_a_null_array_and_ubigint_narrows_per_page() {
        let mut reader = Reader::new(2, calls());
        let t = types(&["UBIGINT", "BOOLEAN"]);
        let first = batch(vec![
            ("u", Arc::new(UInt64Array::from(vec![1u64, 2])) as ArrayRef),
            (
                "b",
                Arc::new(BooleanArray::from(vec![None, None])) as ArrayRef,
            ),
        ]);
        let second = batch(vec![
            (
                "u",
                Arc::new(UInt64Array::from(vec![u64::MAX, 3])) as ArrayRef,
            ),
            (
                "b",
                Arc::new(BooleanArray::from(vec![Some(true), None])) as ArrayRef,
            ),
        ]);
        let mut pages = reader.feed(&first, &t).unwrap();
        pages.extend(reader.feed(&second, &t).unwrap());
        let types_of = |p: &ScalarReadPage| match p {
            ScalarReadPage::Batch(p) => p
                .batch
                .schema()
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect::<Vec<_>>(),
            ScalarReadPage::Rows(_) => panic!("rows"),
        };
        let a = types_of(&pages[0]);
        let b = types_of(&pages[1]);
        assert!(a.contains(&("u".into(), DataType::Int64)));
        assert!(a.contains(&("b".into(), DataType::Null)));
        assert!(b.contains(&("u".into(), DataType::UInt64)));
        assert!(b.contains(&("b".into(), DataType::Boolean)));
    }

    #[test]
    fn a_surprising_chunk_demotes_and_keeps_the_page_boundary() {
        let mut reader = Reader::new(3, calls());
        let t = types(&["INTEGER"]);
        let good = batch(vec![(
            "a",
            Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
        )]);
        assert!(reader.feed(&good, &t).unwrap().is_empty());
        // The second chunk arrives as text: the in-flight page is converted
        // back and completed as a rows page at the same boundary.
        let odd = batch(vec![(
            "a",
            Arc::new(StringArray::from(vec!["x", "y"])) as ArrayRef,
        )]);
        let pages = reader.feed(&odd, &t).unwrap();
        assert_eq!(pages.len(), 1);
        match &pages[0] {
            ScalarReadPage::Rows(p) => assert_eq!(
                p.records,
                vec![json!({"a": 1}), json!({"a": 2}), json!({"a": "x"})]
            ),
            ScalarReadPage::Batch(_) => panic!("expected rows"),
        }
        match reader.finish().unwrap() {
            Some(ScalarReadPage::Rows(p)) => assert_eq!(p.records, vec![json!({"a": "y"})]),
            _ => panic!("expected the remaining rows page"),
        }
    }

    #[test]
    fn a_surprise_after_a_non_finite_column_counts_each_value_once() {
        // The float column holds NaN / Inf; the text column then surprises
        // (an Int32 array where VARCHAR was planned). The chunk is converted
        // from the original batch, so the count is exactly the batch's own.
        let first = batch(vec![
            ("f", Arc::new(Float64Array::from(vec![1.5])) as ArrayRef),
            ("s", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
        ]);
        let t = types(&["DOUBLE", "VARCHAR"]);
        let odd = batch(vec![
            (
                "f",
                Arc::new(Float64Array::from(vec![f64::NAN, 2.5, f64::INFINITY])) as ArrayRef,
            ),
            ("s", Arc::new(Int32Array::from(vec![1, 2, 3])) as ArrayRef),
        ]);
        let counter = faucet_core::fidelity::NonFiniteCounter::new();
        let pages = counter.scope_sync(|| {
            let mut reader = Reader::new(100, calls());
            assert!(reader.feed(&first, &t).unwrap().is_empty());
            assert!(reader.feed(&odd, &t).unwrap().is_empty());
            reader.finish().unwrap()
        });
        let expected_counter = faucet_core::fidelity::NonFiniteCounter::new();
        let expected = expected_counter.scope_sync(|| convert::batch_to_values(&odd, &t).unwrap());
        assert_eq!(counter.count(), expected_counter.count());
        assert_eq!(counter.count(), 2);
        match pages {
            Some(ScalarReadPage::Rows(p)) => {
                assert_eq!(p.records.len(), 4);
                assert_eq!(p.records[0], json!({"f": 1.5, "s": "a"}));
                assert_eq!(&p.records[1..], &expected[..]);
            }
            _ => panic!("expected the rows page"),
        }
    }

    #[test]
    fn a_failed_page_join_demotes_without_losing_or_repeating_rows() {
        // A pending slice of another array type makes the join fail at the
        // page boundary (reason TextTooLarge); the in-flight rows and the rest
        // of the chunk must come back as records exactly once.
        let first = batch(vec![("a", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]);
        let plan = ScalarPlan::new(&types(&["INTEGER"]), &first).unwrap();
        let mut state = State::new(plan, 2);
        state
            .pending
            .push(vec![Arc::new(StringArray::from(vec!["x"])) as ArrayRef]);
        state.pending_rows = 1;
        let chunk = batch(vec![(
            "a",
            Arc::new(Int32Array::from(vec![7, 8, 9])) as ArrayRef,
        )]);
        let pushed = state.push(&chunk).unwrap();
        assert!(pushed.pages.is_empty());
        let (reason, records) = pushed.demoted.expect("demoted");
        assert_eq!(reason, Reason::TextTooLarge);
        assert_eq!(
            records,
            vec![
                json!({"a": "x"}),
                json!({"a": 7}),
                json!({"a": 8}),
                json!({"a": 9})
            ],
            "the pending row, the chunk row that filled the page (7), then the rest of the chunk (8, 9): every row once"
        );
        assert_eq!(state.pending_rows, 0);
        assert!(state.pending.is_empty());
    }

    #[test]
    fn a_failed_final_page_join_demotes_in_finish() {
        let first = batch(vec![("a", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]);
        let plan = ScalarPlan::new(&types(&["INTEGER"]), &first).unwrap();
        let mut state = State::new(plan, 10);
        state
            .pending
            .push(vec![Arc::new(StringArray::from(vec!["x"])) as ArrayRef]);
        state
            .pending
            .push(vec![Arc::new(Int64Array::from(vec![2])) as ArrayRef]);
        state.pending_rows = 2;
        let mut reader = Reader::new(10, calls());
        reader.mode = Mode::Scalar(state);
        match reader.finish().unwrap() {
            Some(ScalarReadPage::Rows(p)) => {
                assert_eq!(p.records, vec![json!({"a": "x"}), json!({"a": 2})]);
            }
            _ => panic!("expected the final rows page"),
        }
        assert!(matches!(reader.mode, Mode::Rows(_)));
        assert!(reader.finish().unwrap().is_none(), "nothing left to emit");
    }

    #[test]
    fn a_float32_chunk_conforms_to_the_rows_rendering() {
        let b = batch(vec![(
            "f",
            Arc::new(Float32Array::from(vec![Some(0.1f32), None, Some(3.0)])) as ArrayRef,
        )]);
        let plan = ScalarPlan::new(&types(&["FLOAT"]), &b).unwrap();
        let (cols, tally) = conform(&plan, &b).unwrap();
        assert_eq!(tally, 0);
        let f = cols[0].as_primitive::<Float64Type>();
        assert_eq!((f.value(0), f.is_null(1), f.value(2)), (0.1, true, 3.0));
    }
}
