//! Scalar Arrow batches for the opt-in columnar read of SQL sources (#1191).
//!
//! A source that sets `columnar: true` reads a statement into [`ScalarBatch`]es
//! instead of `Value` records when, and only when, that cannot change a single
//! value, type, key or page boundary the row read would have produced:
//!
//! * **(a)** [`record_batch_to_values`](super::record_batch_to_values) of a
//!   scalar batch equals, value for value and key for key (in key order), the
//!   records the row read emits for the same rows, with the same non-finite
//!   count;
//! * **(b)** a scalar batch carries only `Boolean`, `Int64`, `UInt64`,
//!   `Float64`, `Utf8` (and `Null` for a column holding only nulls), each
//!   column typed as the row path's schema inference types the same page, in
//!   the row path's column order;
//! * **(c)** page boundaries equal the row path's: a page is cut at
//!   `batch_size` rows, the last page is the remainder, and no empty page is
//!   emitted.
//!
//! Anything a batch cannot hold under that contract is read as rows. The
//! decision is made per statement before the first row ([`ScalarGate`] and the
//! source's own description check) or, after a cell surprises the builder,
//! per statement from that row on ([`ScalarPager`] *demotes*): the in-flight
//! partial page is converted back to records with [`ScalarBatch::into_parts`]
//! (exact by (a)), completed as a rows page to the same `batch_size`
//! boundary, and the rest of the statement is rows. Nothing is coerced.
//!
//! Every source keeps one read loop; the pager is the one decide /
//! accumulate / demote state machine they all share.

use super::{ColumnarPage, ScalarReadPage};
use crate::{FaucetError, StreamPage};
use arrow::array::{
    Array, ArrayBuilder, ArrayRef, BooleanBuilder, Float64Builder, Int64Array, Int64Builder,
    NullArray, RecordBatch, StringBuilder, UInt64Builder,
};
use arrow::datatypes::{DataType, Field, Schema};
use serde_json::{Map, Number, Value};
use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock};

/// The Arrow column a source column is read into. The kind is fixed by the
/// backend type the statement's description reports, never by a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ScalarKind {
    /// `Boolean`.
    Bool,
    /// `Int64`: every integer the backend can hold in 64 signed bits.
    Int,
    /// A 64-bit unsigned integer. Its Arrow type is chosen **per page** when
    /// the page is finished: `Int64` when every value is at most `i64::MAX`,
    /// `UInt64` otherwise, as the row path's schema inference does.
    U64,
    /// `Float64`. Accepts only a finite `f64` a decoder already produced
    /// through `fidelity::float64` / `float32`; an integer-valued number is a
    /// surprise (the row path would infer `Int64` for it).
    Float,
    /// `Utf8`: text and every value a connector renders as text (exact
    /// decimals, timestamps, dates, UUIDs, base64 binary).
    Text,
    /// The type is not known from the description (SQLite): fixed by the first
    /// non-null cell **of the page**, reset at each page boundary.
    Infer,
}

/// Why a read is served on rows. A closed set: it is the `reason` label of
/// `faucet_source_scalar_fallback_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Reason {
    /// `replication: incremental`: the bookmark needs the row decoder.
    Incremental,
    /// `batch_size: 0` asks for one page, which a batch cannot bound.
    BatchSizeZero,
    /// A column's type has no exact scalar kind (nested, decimal-as-number,
    /// binary, 32-bit float, ...).
    UnsupportedType,
    /// The statement could not be described, so its types are unknown.
    DescribeFailed,
    /// The statement returned no columns, or two with the same name.
    EmptyColumns,
    /// The crate was built without the `arrow` feature.
    NoArrowFeature,
    /// The backend cannot give a typed decode for this read.
    Backend,
    /// A cell was outside what its column's kind holds exactly.
    CellSurprise,
    /// A text cell would overflow an Arrow string column.
    TextTooLarge,
    /// The pipeline has a transform chain on the source, which needs `Value`s.
    PipelineTransforms,
    /// The pipeline has a DLQ, which needs per-row outcomes.
    PipelineDlq,
    /// The pipeline runs a governance pass (masking, quality, contract, drift,
    /// policy, budget, profiling, metadata columns) or a resilience / adaptive
    /// policy.
    PipelineGovernance,
    /// The write mode (upsert, delete, overwrite, cleanup, exactly-once) takes
    /// a path that needs rows.
    WriteMode,
    /// The sink does not accept scalar batches.
    SinkNotColumnar,
}

impl Reason {
    /// The metric label.
    pub fn as_str(self) -> &'static str {
        match self {
            Reason::Incremental => "incremental",
            Reason::BatchSizeZero => "batch_size_zero",
            Reason::UnsupportedType => "unsupported_type",
            Reason::DescribeFailed => "describe_failed",
            Reason::EmptyColumns => "empty_columns",
            Reason::NoArrowFeature => "no_arrow_feature",
            Reason::Backend => "backend",
            Reason::CellSurprise => "cell_surprise",
            Reason::TextTooLarge => "text_too_large",
            Reason::PipelineTransforms => "pipeline_transforms",
            Reason::PipelineDlq => "pipeline_dlq",
            Reason::PipelineGovernance => "pipeline_governance",
            Reason::WriteMode => "write_mode",
            Reason::SinkNotColumnar => "sink_not_columnar",
        }
    }
}

/// Why the pipeline itself (not the source) serves a read that asked for
/// `columnar: true` on rows: the first pipeline feature that rules scalar
/// batches out, else the sink that does not accept them. `None` when the
/// pipeline lets the read go columnar.
pub(crate) fn pipeline_fallback_reason(
    features: &[crate::compat::Feature],
    sink_accepts_scalar_batches: bool,
) -> Option<Reason> {
    use crate::compat::Feature as F;
    if let Some(f) = features.first() {
        return Some(match f {
            F::Transforms => Reason::PipelineTransforms,
            F::DlqPropagate | F::DlqAll | F::DlqPerRowSink => Reason::PipelineDlq,
            F::KeyedWrites | F::Overwrite | F::GroupedOverwrite | F::Cleanup | F::ExactlyOnce => {
                Reason::WriteMode
            }
            _ => Reason::PipelineGovernance,
        });
    }
    (!sink_accepts_scalar_batches).then_some(Reason::SinkNotColumnar)
}

/// The config-only part of the scalar decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gate {
    /// `columnar` is off: nothing to decide, nothing to report.
    Off,
    /// The read may start as scalar batches (the description still decides).
    Scalar,
    /// The read is served on rows for this reason.
    Rows(Reason),
}

/// The decision every source makes first, from its config alone.
#[derive(Debug, Clone, Copy)]
pub struct ScalarGate;

impl ScalarGate {
    /// `columnar` is the config switch (default off), `batch_size` the
    /// source's, `incremental` whether the read keeps a bookmark.
    pub fn decide(columnar: bool, batch_size: usize, incremental: bool) -> Gate {
        if !columnar {
            Gate::Off
        } else if batch_size == 0 {
            Gate::Rows(Reason::BatchSizeZero)
        } else if incremental {
            Gate::Rows(Reason::Incremental)
        } else {
            Gate::Scalar
        }
    }
}

/// Most distinct fallback keys remembered; beyond it a new one is logged at
/// debug (a long-lived server must not grow the set without bound).
const MAX_FALLBACK_KEYS: usize = 10_000;

type FallbackKey = (String, String, &'static str, &'static str);

/// Whether a fallback key was seen before, bounded by `cap`.
#[derive(Debug, PartialEq, Eq)]
enum Sighting {
    First,
    Repeat,
    Full,
}

fn sight(seen: &mut HashSet<FallbackKey>, key: FallbackKey, cap: usize) -> Sighting {
    if seen.contains(&key) {
        Sighting::Repeat
    } else if seen.len() >= cap {
        Sighting::Full
    } else {
        seen.insert(key);
        Sighting::First
    }
}

/// Log a fallback once per (pipeline, row, connector, reason) for the life of
/// the process, so a later pipeline in `serve` / `schedule` still logs its
/// own; repeats are only counted (`faucet_source_scalar_fallback_total`).
pub fn log_fallback_once(
    calls: &crate::CallContext,
    connector: &'static str,
    reason: Reason,
    detail: &str,
) {
    static SEEN: OnceLock<Mutex<HashSet<FallbackKey>>> = OnceLock::new();
    let (pipeline, row) = calls.scope();
    let key = (pipeline.clone(), row.clone(), connector, reason.as_str());
    let seen = SEEN.get_or_init(|| Mutex::new(HashSet::new()));
    let verdict = seen
        .lock()
        .map(|mut s| sight(&mut s, key, MAX_FALLBACK_KEYS))
        .unwrap_or(Sighting::Repeat);
    match verdict {
        Sighting::First => tracing::info!(
            pipeline = %pipeline,
            row = %row,
            connector,
            reason = reason.as_str(),
            detail,
            "columnar: true is served on the row path"
        ),
        Sighting::Full => tracing::debug!(
            pipeline = %pipeline,
            row = %row,
            connector,
            reason = reason.as_str(),
            detail,
            "columnar: true is served on the row path"
        ),
        Sighting::Repeat => {}
    }
}

/// Whether `serde_json::Map` iterates in insertion order (feature
/// `preserve_order`) rather than sorted. The row path's records, and so the
/// schema the file sink infers from them, follow the map's order, so scalar
/// batches must too. The answer is process-global and sound because cargo
/// unifies `serde_json`'s features per build; `faucet-conformance`'s lane
/// assertion compares it with `FAUCET_EXPECT_PRESERVE_ORDER`.
pub fn map_preserves_order() -> bool {
    static PRESERVES: OnceLock<bool> = OnceLock::new();
    *PRESERVES.get_or_init(|| {
        let mut m = Map::new();
        m.insert("b".to_owned(), Value::Null);
        m.insert("a".to_owned(), Value::Null);
        m.keys().next().map(String::as_str) == Some("b")
    })
}

/// The columns of a scalar read: names and kinds in **source** order, plus the
/// Arrow column order they produce (the order `serde_json::Map` iterates).
#[derive(Debug, Clone)]
pub struct ScalarSchema {
    names: Vec<String>,
    kinds: Vec<ScalarKind>,
    /// `order[p]` = the source index of Arrow column `p`.
    order: Vec<usize>,
    /// `pos[i]` = the Arrow column of source index `i`.
    pos: Vec<usize>,
}

impl ScalarSchema {
    /// `None` for no columns, a name/kind count mismatch, or a repeated name
    /// (exact case): the row path's map would collapse it, so such a result is
    /// read on rows.
    pub fn new(names: Vec<String>, kinds: Vec<ScalarKind>) -> Option<Self> {
        if names.is_empty() || names.len() != kinds.len() {
            return None;
        }
        let mut seen = HashSet::with_capacity(names.len());
        if !names.iter().all(|n| seen.insert(n.as_str())) {
            return None;
        }
        let mut order: Vec<usize> = (0..names.len()).collect();
        if !map_preserves_order() {
            order.sort_by(|a, b| names[*a].cmp(&names[*b]));
        }
        let mut pos = vec![0; names.len()];
        for (p, i) in order.iter().enumerate() {
            pos[*i] = p;
        }
        Some(Self {
            names,
            kinds,
            order,
            pos,
        })
    }

    /// The column names, in source order.
    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// The column kinds, in source order.
    pub fn kinds(&self) -> &[ScalarKind] {
        &self.kinds
    }

    /// How many columns.
    pub fn len(&self) -> usize {
        self.names.len()
    }

    /// Whether there are no columns (never true for a built schema).
    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }
}

/// One cell, in the shape a decoder has it.
#[derive(Debug, Clone)]
pub enum Cell<'a> {
    /// SQL NULL.
    Null,
    /// A boolean.
    Bool(bool),
    /// A signed integer.
    Int(i64),
    /// An unsigned 64-bit integer.
    U64(u64),
    /// A finite float, already through `fidelity`.
    Float(f64),
    /// Text, already rendered.
    Text(&'a str),
    /// A decoded value (the row path's own).
    Value(Value),
}

impl Cell<'_> {
    /// The row path's value for this cell. A non-finite float (a decoder bug:
    /// it must scrub through `fidelity` first) becomes `null`, uncounted.
    pub fn to_value(&self) -> Value {
        match self {
            Cell::Null => Value::Null,
            Cell::Bool(v) => Value::Bool(*v),
            Cell::Int(v) => Value::from(*v),
            Cell::U64(v) => Value::from(*v),
            Cell::Float(v) => Number::from_f64(*v).map_or(Value::Null, Value::Number),
            Cell::Text(v) => Value::String((*v).to_owned()),
            Cell::Value(v) => v.clone(),
        }
    }
}

/// The result of one typed push.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum Push {
    /// The cell is in the batch.
    Ok,
    /// The column cannot hold this cell exactly; nothing was pushed.
    Surprise(Reason),
}

enum Col {
    Bool(BooleanBuilder),
    Int(Int64Builder),
    U64(UInt64Builder, u64),
    Float(Float64Builder),
    Text(StringBuilder),
    /// An `Infer` column that has seen only nulls so far this page.
    Pending(usize),
}

impl Col {
    fn new(kind: ScalarKind, capacity: usize) -> Self {
        match kind {
            ScalarKind::Bool => Col::Bool(BooleanBuilder::with_capacity(capacity)),
            ScalarKind::Int => Col::Int(Int64Builder::with_capacity(capacity)),
            ScalarKind::U64 => Col::U64(UInt64Builder::with_capacity(capacity), 0),
            ScalarKind::Float => Col::Float(Float64Builder::with_capacity(capacity)),
            ScalarKind::Text => Col::Text(StringBuilder::with_capacity(capacity, capacity)),
            ScalarKind::Infer => Col::Pending(0),
        }
    }

    fn len(&self) -> usize {
        match self {
            Col::Bool(b) => b.len(),
            Col::Int(b) => b.len(),
            Col::U64(b, _) => b.len(),
            Col::Float(b) => b.len(),
            Col::Text(b) => b.len(),
            Col::Pending(n) => *n,
        }
    }

    fn push_null(&mut self) {
        match self {
            Col::Bool(b) => b.append_null(),
            Col::Int(b) => b.append_null(),
            Col::U64(b, _) => b.append_null(),
            Col::Float(b) => b.append_null(),
            Col::Text(b) => b.append_null(),
            Col::Pending(n) => *n += 1,
        }
    }

    /// Replace a pending column by a typed one holding its nulls.
    fn fix(&mut self, kind: ScalarKind) {
        if let Col::Pending(n) = *self {
            let mut col = Col::new(kind, n.max(1));
            for _ in 0..n {
                col.push_null();
            }
            *self = col;
        }
    }

    fn push_bool(&mut self, v: bool) -> Push {
        self.fix(ScalarKind::Bool);
        match self {
            Col::Bool(b) => {
                b.append_value(v);
                Push::Ok
            }
            _ => Push::Surprise(Reason::CellSurprise),
        }
    }

    fn push_i64(&mut self, v: i64) -> Push {
        self.fix(ScalarKind::Int);
        match self {
            Col::Int(b) => {
                b.append_value(v);
                Push::Ok
            }
            Col::U64(b, max) if v >= 0 => {
                b.append_value(v as u64);
                *max = (*max).max(v as u64);
                Push::Ok
            }
            _ => Push::Surprise(Reason::CellSurprise),
        }
    }

    fn push_u64(&mut self, v: u64) -> Push {
        if let Col::Pending(_) = self {
            // An inferred column is `Int64` unless it sees a float or text.
            if i64::try_from(v).is_err() {
                return Push::Surprise(Reason::CellSurprise);
            }
            self.fix(ScalarKind::Int);
        }
        match self {
            Col::U64(b, max) => {
                b.append_value(v);
                *max = (*max).max(v);
                Push::Ok
            }
            Col::Int(b) => match i64::try_from(v) {
                Ok(v) => {
                    b.append_value(v);
                    Push::Ok
                }
                Err(_) => Push::Surprise(Reason::CellSurprise),
            },
            _ => Push::Surprise(Reason::CellSurprise),
        }
    }

    fn push_f64(&mut self, v: f64) -> Push {
        if !v.is_finite() {
            return Push::Surprise(Reason::CellSurprise);
        }
        self.fix(ScalarKind::Float);
        match self {
            Col::Float(b) => {
                b.append_value(v);
                Push::Ok
            }
            _ => Push::Surprise(Reason::CellSurprise),
        }
    }

    fn push_str(&mut self, v: &str, cap: usize) -> Push {
        self.fix(ScalarKind::Text);
        match self {
            Col::Text(b) => {
                if b.values_slice().len().saturating_add(v.len()) > cap {
                    return Push::Surprise(Reason::TextTooLarge);
                }
                b.append_value(v);
                Push::Ok
            }
            _ => Push::Surprise(Reason::CellSurprise),
        }
    }

    /// The column as an Arrow array typed as the row path types it.
    fn finish(&mut self, kind: ScalarKind) -> ArrayRef {
        let array: ArrayRef = match self {
            Col::Bool(b) => Arc::new(b.finish()),
            Col::Int(b) => Arc::new(b.finish()),
            Col::U64(b, max) => {
                let array = b.finish();
                let narrow = *max <= i64::MAX as u64;
                *max = 0;
                if narrow {
                    Arc::new(
                        array
                            .iter()
                            .map(|v| v.map(|v| v as i64))
                            .collect::<Int64Array>(),
                    )
                } else {
                    Arc::new(array)
                }
            }
            Col::Float(b) => Arc::new(b.finish()),
            Col::Text(b) => Arc::new(b.finish()),
            Col::Pending(n) => Arc::new(NullArray::new(*n)),
        };
        if kind == ScalarKind::Infer {
            *self = Col::Pending(0);
        }
        // A column that held only nulls is typed `Null` by the row path.
        if array.null_count() == array.len() {
            Arc::new(NullArray::new(array.len()))
        } else {
            array
        }
    }

    /// The column's cells as the row path's values (exact for every kind).
    fn into_values(self) -> Vec<Value> {
        fn opt<T>(v: Option<T>, f: impl FnOnce(T) -> Value) -> Value {
            v.map_or(Value::Null, f)
        }
        match self {
            Col::Bool(mut b) => b.finish().iter().map(|v| opt(v, Value::Bool)).collect(),
            Col::Int(mut b) => b.finish().iter().map(|v| opt(v, Value::from)).collect(),
            Col::U64(mut b, _) => b.finish().iter().map(|v| opt(v, Value::from)).collect(),
            Col::Float(mut b) => b
                .finish()
                .iter()
                .map(|v| {
                    opt(v, |f| {
                        Number::from_f64(f).map_or(Value::Null, Value::Number)
                    })
                })
                .collect(),
            Col::Text(mut b) => b
                .finish()
                .iter()
                .map(|v| opt(v, |s| Value::String(s.to_owned())))
                .collect(),
            Col::Pending(n) => vec![Value::Null; n],
        }
    }
}

/// The columns of one page under construction. Cells are pushed with typed
/// methods (no allocation); [`end_row`](Self::end_row) completes a row.
///
/// A text column holds at most `i32::MAX` bytes per page (Arrow `Utf8`). A cell
/// that would pass it demotes the page to rows ([`Reason::TextTooLarge`]); the
/// demotion converts the page in flight to records while its builders are still
/// alive. The conversion is column by column, each column dropped as soon as
/// its values are in the records, so the peak is the records plus the column
/// being converted (not two full copies of the page); text is bounded by the
/// cap. The rest of the statement continues as rows.
pub struct ScalarBatch {
    schema: Arc<ScalarSchema>,
    cols: Vec<Col>,
    rows: usize,
    text_cap: usize,
}

impl ScalarBatch {
    /// Lower the per-page text cap. For tests of the text-too-large demotion;
    /// never set in production.
    #[doc(hidden)]
    #[must_use]
    pub fn with_text_cap(mut self, cap: usize) -> Self {
        self.text_cap = cap;
        self
    }

    /// A batch for `schema`, sized for about `capacity` rows (capped).
    pub fn new(schema: Arc<ScalarSchema>, capacity: usize) -> Self {
        let capacity = capacity.min(1024);
        let cols = schema
            .order
            .iter()
            .map(|source| Col::new(schema.kinds[*source], capacity))
            .collect();
        Self {
            schema,
            cols,
            rows: 0,
            text_cap: i32::MAX as usize,
        }
    }

    /// Completed rows.
    pub fn rows(&self) -> usize {
        self.rows
    }

    fn col(&mut self, idx: usize) -> Option<&mut Col> {
        let pos = *self.schema.pos.get(idx)?;
        self.cols.get_mut(pos)
    }

    /// Push SQL NULL into column `idx` (source order).
    pub fn push_null(&mut self, idx: usize) -> Push {
        match self.col(idx) {
            Some(col) => {
                col.push_null();
                Push::Ok
            }
            None => Push::Surprise(Reason::CellSurprise),
        }
    }

    /// Push a boolean.
    pub fn push_bool(&mut self, idx: usize, v: bool) -> Push {
        self.col(idx)
            .map_or(Push::Surprise(Reason::CellSurprise), |c| c.push_bool(v))
    }

    /// Push a signed integer (an `Int` column, or a `U64` column when `v >= 0`).
    pub fn push_i64(&mut self, idx: usize, v: i64) -> Push {
        self.col(idx)
            .map_or(Push::Surprise(Reason::CellSurprise), |c| c.push_i64(v))
    }

    /// Push an unsigned integer (a `U64` column, or an `Int` column when it
    /// fits `i64`).
    pub fn push_u64(&mut self, idx: usize, v: u64) -> Push {
        self.col(idx)
            .map_or(Push::Surprise(Reason::CellSurprise), |c| c.push_u64(v))
    }

    /// Push a finite float.
    pub fn push_f64(&mut self, idx: usize, v: f64) -> Push {
        self.col(idx)
            .map_or(Push::Surprise(Reason::CellSurprise), |c| c.push_f64(v))
    }

    /// Push text.
    pub fn push_str(&mut self, idx: usize, v: &str) -> Push {
        let cap = self.text_cap;
        self.col(idx)
            .map_or(Push::Surprise(Reason::CellSurprise), |c| c.push_str(v, cap))
    }

    /// Push a [`Cell`]. A `Value` that is a number is taken as the row path
    /// would type it: an `i64` is an integer, a `u64` beyond `i64` unsigned,
    /// anything else a float; arrays and objects are a surprise.
    pub fn push(&mut self, idx: usize, cell: &Cell<'_>) -> Push {
        match cell {
            Cell::Null => self.push_null(idx),
            Cell::Bool(v) => self.push_bool(idx, *v),
            Cell::Int(v) => self.push_i64(idx, *v),
            Cell::U64(v) => self.push_u64(idx, *v),
            Cell::Float(v) => self.push_f64(idx, *v),
            Cell::Text(v) => self.push_str(idx, v),
            Cell::Value(v) => match v {
                Value::Null => self.push_null(idx),
                Value::Bool(v) => self.push_bool(idx, *v),
                Value::String(v) => self.push_str(idx, v),
                Value::Number(n) => {
                    if let Some(i) = n.as_i64() {
                        self.push_i64(idx, i)
                    } else if let Some(u) = n.as_u64() {
                        self.push_u64(idx, u)
                    } else {
                        n.as_f64()
                            .map_or(Push::Surprise(Reason::CellSurprise), |f| {
                                self.push_f64(idx, f)
                            })
                    }
                }
                Value::Array(_) | Value::Object(_) => Push::Surprise(Reason::CellSurprise),
            },
        }
    }

    /// Complete the row whose cells were just pushed.
    pub fn end_row(&mut self) {
        self.rows += 1;
    }

    /// The page as a record batch, resetting the builders for the next page.
    /// Refuses a page with no row, or with a half-pushed row.
    pub fn finish(&mut self) -> Result<RecordBatch, FaucetError> {
        if self.rows == 0 {
            return Err(FaucetError::Source(
                "scalar batch: finish on a page with no rows".into(),
            ));
        }
        if self.cols.iter().any(|c| c.len() != self.rows) {
            return Err(FaucetError::Source(
                "scalar batch: finish with a half-pushed row".into(),
            ));
        }
        let mut arrays = Vec::with_capacity(self.cols.len());
        let mut fields = Vec::with_capacity(self.cols.len());
        for (p, col) in self.cols.iter_mut().enumerate() {
            let source = self.schema.order[p];
            let array = col.finish(self.schema.kinds[source]);
            fields.push(Field::new(
                &self.schema.names[source],
                array.data_type().clone(),
                true,
            ));
            arrays.push(array);
        }
        self.rows = 0;
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map_err(|e| FaucetError::Source(format!("scalar batch: {e}")))
    }

    /// Convert the page back to the row path's records: the completed rows and
    /// the cells already pushed for the row in progress (source order, a
    /// prefix of the columns). Exact for every kind.
    pub fn into_parts(self) -> (Vec<Value>, Map<String, Value>) {
        let Self {
            schema, cols, rows, ..
        } = self;
        // Convert one column at a time, in source order, dropping each column
        // as soon as its values are moved into the records: the peak is the
        // records plus a single column, never two full copies of the page.
        // Inserting column by column keeps every record's key order the
        // source's, which is what the row path produces.
        let mut slots: Vec<Option<Col>> = cols.into_iter().map(Some).collect();
        let mut records: Vec<Map<String, Value>> = (0..rows).map(|_| Map::new()).collect();
        let mut partial = Map::new();
        for (idx, name) in schema.names.iter().enumerate() {
            let Some(col) = slots[schema.pos[idx]].take() else {
                continue;
            };
            let mut values = col.into_values().into_iter();
            for record in &mut records {
                record.insert(name.clone(), values.next().unwrap_or(Value::Null));
            }
            if let Some(value) = values.next() {
                partial.insert(name.clone(), value);
            }
        }
        let records = records.into_iter().map(Value::Object).collect();
        (records, partial)
    }
}

/// One demotion, reported once to the source that caused it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Demotion {
    /// Rows completed in the page when it happened.
    pub row: usize,
    /// The column whose cell the batch could not hold.
    pub column: String,
    /// Why.
    pub reason: Reason,
}

enum State {
    Scalar(ScalarBatch),
    Rows {
        records: Vec<Value>,
        partial: Map<String, Value>,
    },
}

/// The one decide / accumulate / demote loop. A source feeds it cells (scalar
/// mode) or records (rows mode) and forwards the pages it returns.
///
/// Cuts a page only at `batch_size` rows and flushes the remainder at the end
/// ([`finish`](Self::finish)); never emits an empty page. Emitted pages carry
/// no bookmark: a read that keeps one is not scalar ([`Reason::Incremental`]).
pub struct ScalarPager {
    schema: Option<Arc<ScalarSchema>>,
    chunk: usize,
    capacity: usize,
    state: State,
}

impl ScalarPager {
    /// A pager that starts as scalar batches over `schema`.
    pub fn scalar(schema: ScalarSchema, batch_size: usize) -> Self {
        let schema = Arc::new(schema);
        let chunk = if batch_size == 0 {
            usize::MAX
        } else {
            batch_size
        };
        Self {
            chunk,
            capacity: batch_size,
            state: State::Scalar(ScalarBatch::new(Arc::clone(&schema), batch_size)),
            schema: Some(schema),
        }
    }

    /// Lower the per-page text cap (see [`ScalarBatch::with_text_cap`]). For
    /// tests; never set in production.
    #[doc(hidden)]
    #[must_use]
    pub fn with_text_cap(mut self, cap: usize) -> Self {
        if let State::Scalar(batch) = std::mem::replace(
            &mut self.state,
            State::Rows {
                records: Vec::new(),
                partial: Map::new(),
            },
        ) {
            self.state = State::Scalar(batch.with_text_cap(cap));
        }
        self
    }

    /// A pager that is rows from the start: a plain `Vec<Value>` buffer cut at
    /// `batch_size` (`0` = never).
    pub fn rows(batch_size: usize) -> Self {
        Self {
            schema: None,
            chunk: if batch_size == 0 {
                usize::MAX
            } else {
                batch_size
            },
            capacity: batch_size,
            state: State::Rows {
                records: Vec::with_capacity(batch_size.min(1024)),
                partial: Map::new(),
            },
        }
    }

    /// Whether the pager is still building scalar batches.
    pub fn is_scalar(&self) -> bool {
        matches!(self.state, State::Scalar(_))
    }

    /// Feed one cell of the row in progress, column `idx` in source order.
    /// Returns the demotion when this cell caused one.
    pub fn cell(&mut self, idx: usize, cell: Cell<'_>) -> Result<Option<Demotion>, FaucetError> {
        match &mut self.state {
            State::Scalar(batch) => match batch.push(idx, &cell) {
                Push::Ok => Ok(None),
                Push::Surprise(reason) => Ok(Some(self.demote(idx, &cell, reason)?)),
            },
            State::Rows { partial, .. } => {
                let name = self
                    .schema
                    .as_ref()
                    .and_then(|s| s.names.get(idx))
                    .ok_or_else(|| {
                        FaucetError::Source(format!("scalar pager: no column at index {idx}"))
                    })?;
                partial.insert(name.clone(), cell.to_value());
                Ok(None)
            }
        }
    }

    fn demote(
        &mut self,
        idx: usize,
        cell: &Cell<'_>,
        reason: Reason,
    ) -> Result<Demotion, FaucetError> {
        let schema = self
            .schema
            .as_ref()
            .ok_or_else(|| FaucetError::Source("scalar pager: no schema".into()))?;
        let name = schema.names.get(idx).cloned().ok_or_else(|| {
            FaucetError::Source(format!("scalar pager: no column at index {idx}"))
        })?;
        let placeholder = State::Rows {
            records: Vec::new(),
            partial: Map::new(),
        };
        let State::Scalar(batch) = std::mem::replace(&mut self.state, placeholder) else {
            return Err(FaucetError::Source("scalar pager: demote of rows".into()));
        };
        let (records, mut partial) = batch.into_parts();
        partial.insert(name.clone(), cell.to_value());
        let row = records.len();
        self.state = State::Rows { records, partial };
        Ok(Demotion {
            row,
            column: name,
            reason,
        })
    }

    /// Demote at a row boundary, for a surprise that is not about a cell (the
    /// statement's columns changed under the plan). The page in progress is
    /// converted back to records exactly as for a cell demotion. A no-op
    /// returning `None` when the pager is already rows.
    pub fn demote_at_row_boundary(
        &mut self,
        reason: Reason,
    ) -> Result<Option<Demotion>, FaucetError> {
        let placeholder = State::Rows {
            records: Vec::new(),
            partial: Map::new(),
        };
        match std::mem::replace(&mut self.state, placeholder) {
            State::Scalar(batch) => {
                let (records, partial) = batch.into_parts();
                if !partial.is_empty() {
                    return Err(FaucetError::Source(format!(
                        "scalar pager: demoted in the middle of a row ({} cell(s) already read); \
                         the page cannot be converted to records",
                        partial.len()
                    )));
                }
                let row = records.len();
                self.state = State::Rows { records, partial };
                Ok(Some(Demotion {
                    row,
                    column: String::new(),
                    reason,
                }))
            }
            rows => {
                self.state = rows;
                Ok(None)
            }
        }
    }

    /// Complete the row whose cells were fed with [`cell`](Self::cell). Returns
    /// a page when the row filled it.
    pub fn end_row(&mut self) -> Result<Option<ScalarReadPage>, FaucetError> {
        match &mut self.state {
            State::Scalar(batch) => {
                batch.end_row();
                if batch.rows() >= self.chunk {
                    return Ok(Some(batch_page(batch)?));
                }
                Ok(None)
            }
            State::Rows { records, partial } => {
                if !partial.is_empty() {
                    records.push(Value::Object(std::mem::take(partial)));
                }
                Ok(self.cut_rows())
            }
        }
    }

    /// Add a complete record in rows mode. A source calls this once the
    /// pager has demoted (or was built with [`rows`](Self::rows)), decoding the
    /// row exactly as its row path does. Returns a page when it filled one.
    /// In scalar mode it is a misuse and an error.
    pub fn push_record(&mut self, record: Value) -> Result<Option<ScalarReadPage>, FaucetError> {
        match &mut self.state {
            State::Rows { records, .. } => {
                records.push(record);
                Ok(self.cut_rows())
            }
            State::Scalar(_) => Err(FaucetError::Source(
                "scalar pager: a record was pushed while building scalar batches".into(),
            )),
        }
    }

    fn cut_rows(&mut self) -> Option<ScalarReadPage> {
        let State::Rows { records, .. } = &mut self.state else {
            return None;
        };
        if records.len() < self.chunk {
            return None;
        }
        let page = std::mem::replace(records, Vec::with_capacity(self.capacity.min(1024)));
        Some(ScalarReadPage::Rows(StreamPage {
            records: page,
            bookmark: None,
        }))
    }

    /// Rows of the page in progress.
    pub fn pending(&self) -> usize {
        match &self.state {
            State::Scalar(batch) => batch.rows(),
            State::Rows { records, .. } => records.len(),
        }
    }

    /// The final partial page, if any. Never an empty page.
    pub fn finish(&mut self) -> Result<Option<ScalarReadPage>, FaucetError> {
        match &mut self.state {
            State::Scalar(batch) => {
                if batch.rows() == 0 {
                    Ok(None)
                } else {
                    Ok(Some(batch_page(batch)?))
                }
            }
            State::Rows { records, partial } => {
                if !partial.is_empty() {
                    records.push(Value::Object(std::mem::take(partial)));
                }
                if records.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(ScalarReadPage::Rows(StreamPage {
                        records: std::mem::take(records),
                        bookmark: None,
                    })))
                }
            }
        }
    }
}

fn batch_page(batch: &mut ScalarBatch) -> Result<ScalarReadPage, FaucetError> {
    Ok(ScalarReadPage::Batch(ColumnarPage::new(
        batch.finish()?,
        None,
    )))
}

/// The Arrow type a [`ScalarKind`] column has once finished, for tests.
#[doc(hidden)]
pub fn kind_type(kind: ScalarKind, max_u64: u64) -> Option<DataType> {
    Some(match kind {
        ScalarKind::Bool => DataType::Boolean,
        ScalarKind::Int => DataType::Int64,
        ScalarKind::U64 if max_u64 <= i64::MAX as u64 => DataType::Int64,
        ScalarKind::U64 => DataType::UInt64,
        ScalarKind::Float => DataType::Float64,
        ScalarKind::Text => DataType::Utf8,
        ScalarKind::Infer => return None,
    })
}

#[cfg(test)]
mod tests;
