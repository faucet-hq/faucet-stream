//! Opt-in Apache Arrow columnar record path (feature `arrow`, RFC 0002 / #375).
//!
//! This is the **escape hatch** described in #324: a columnar representation a
//! connector may produce or consume at the page boundary, *additive* to and
//! coexisting with the default `serde_json::Value` row model. It touches neither
//! [`StreamPage`](crate::StreamPage) nor any existing connector — an Arrow-native
//! source overrides [`Source::stream_batches`](crate::Source::stream_batches) and
//! an Arrow-native sink overrides
//! [`Sink::write_batch_columnar`](crate::Sink::write_batch_columnar); the pipeline
//! uses the columnar path only when **both** sides advertise support (and no
//! `Value`-shaped stage needs to observe the records), so a
//! `parquet → parquet` chain never materializes `Value`.
//!
//! The `RecordBatch ↔ Value` conversions here are the single source of truth for
//! the shim (they match `faucet-transform-sql`'s `shovel` byte-for-byte, incl.
//! `with_explicit_nulls(true)` so an explicit-null field round-trips as
//! `"key": null` rather than being silently dropped — audit #321 H6).

use crate::FaucetError;
use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use serde_json::Value;
use std::sync::Arc;

mod direct;
pub mod scalar;

/// A page of records in **columnar** (Arrow) form, the columnar analogue of
/// [`StreamPage`](crate::StreamPage).
///
/// `bookmark` carries the exact same checkpoint semantics as `StreamPage`:
/// `Some` triggers flush + bookmark-persist after the batch is durably written;
/// most sources emit `Some` only on the final batch, CDC-style sources per
/// committed transaction.
#[derive(Debug, Clone)]
pub struct ColumnarPage {
    /// The record batch to write to the sink for this page.
    pub batch: RecordBatch,
    /// Optional bookmark to checkpoint after this batch is durably written.
    pub bookmark: Option<Value>,
}

impl ColumnarPage {
    /// Construct a columnar page from a batch and optional bookmark.
    pub fn new(batch: RecordBatch, bookmark: Option<Value>) -> Self {
        Self { batch, bookmark }
    }

    /// Number of rows in the batch.
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }
}

/// A source may select scalar batches or rows once for a single read.
pub enum ScalarReadPage {
    /// Values from the ordinary row decoder.
    Rows(crate::StreamPage),
    /// Scalar Arrow columns with the same values and inferred types as rows.
    Batch(ColumnarPage),
}

/// The selected representation must stay consistent throughout this stream.
pub type ScalarRead<'a> = std::pin::Pin<
    Box<dyn futures_core::Stream<Item = Result<ScalarReadPage, FaucetError>> + Send + 'a>,
>;

pub(crate) enum ScalarRoute<'a> {
    /// The read starts with rows: the ordinary row loop runs it.
    Rows(crate::forward::__forward::Pages<'a, crate::StreamPage>),
    /// The read starts with a batch. Batch and rows pages follow in one stream;
    /// once a rows page has been seen a batch is an error (the source demotes
    /// to rows for the rest of the statement and never goes back).
    Batches(crate::forward::__forward::Pages<'a, ScalarReadPage>),
}

/// Poll a scalar read's first page and choose the loop that runs it.
///
/// The first page is polled here, before the pipeline's lag poller and the
/// code after the scalar block, so for every `columnar: true` read the first
/// backend read happens before the lag poll; the batch route does not poll the
/// lag poller (a pre-existing property of the columnar loop). A cancel before
/// the first page ends the read without polling the source.
pub(crate) async fn route_scalar_pages<'a>(
    mut pages: ScalarRead<'a>,
    cancel: Option<&crate::CancellationToken>,
) -> ScalarRoute<'a> {
    use futures::StreamExt as _;

    let first = match cancel {
        Some(cancel) => tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            page = pages.next() => page,
        },
        None => pages.next().await,
    };
    if first.is_none() {
        return ScalarRoute::Rows(Box::pin(futures::stream::empty()));
    }
    let batches = matches!(first, Some(Ok(ScalarReadPage::Batch(_))));
    let pages = futures::stream::iter(first).chain(pages);
    if batches {
        let mut demoted = false;
        ScalarRoute::Batches(Box::pin(pages.map(move |page| {
            let page = page?;
            match &page {
                ScalarReadPage::Rows(_) => demoted = true,
                ScalarReadPage::Batch(_) if demoted => {
                    return Err(FaucetError::Source(
                        "source returned a scalar batch after a rows page".into(),
                    ));
                }
                ScalarReadPage::Batch(_) => {}
            }
            Ok(page)
        })))
    } else {
        ScalarRoute::Rows(Box::pin(pages.map(|page| match page? {
            ScalarReadPage::Rows(page) => Ok(page),
            ScalarReadPage::Batch(_) => Err(FaucetError::Source(
                "source switched to scalar batches after starting a row read".into(),
            )),
        })))
    }
}

/// Drain a scalar read into its pages. For conformance helpers and tests: the
/// pipeline itself streams.
#[doc(hidden)]
pub async fn collect_scalar_read(
    mut read: ScalarRead<'_>,
) -> Result<Vec<ScalarReadPage>, FaucetError> {
    use futures::StreamExt as _;
    let mut pages = Vec::new();
    while let Some(page) = read.next().await {
        pages.push(page?);
    }
    Ok(pages)
}

/// Map any display-able error into a [`FaucetError::Transform`] with context.
fn te<E: std::fmt::Display>(ctx: &str, e: E) -> FaucetError {
    FaucetError::Transform(format!("columnar shim: {ctx}: {e}"))
}

/// Infer an Arrow [`Schema`] from a slice of JSON records (each a JSON object).
///
/// Returns the inferred schema in an [`Arc`]. An empty slice yields a schema
/// with no fields.
pub fn infer_arrow_schema(records: &[Value]) -> Result<SchemaRef, FaucetError> {
    let iter = records.iter().map(Ok::<_, arrow::error::ArrowError>);
    let schema = arrow_json::reader::infer_json_schema_from_iterator(iter)
        .map_err(|e| te("schema inference", e))?;
    refine_wide_integers(&schema, records).map(Arc::new)
}

/// Re-type fields that `arrow-json` widened to `Float64` purely because an
/// integer did not fit `i64`, and refuse the cases that cannot be re-typed.
///
/// `arrow-json` infers `Float64` for any integer outside `i64` range, so a `u64`
/// id such as `18446744073709551615` silently becomes `1.8446744073709552e19` —
/// exact value gone, `Ok` returned (#460). Where every observed value for such a
/// field is a non-negative integer, `UInt64` holds it exactly, so use that.
/// Where no integer type fits (values spanning negative *and* above `i64::MAX`)
/// or the value sits somewhere this pass does not re-type (inside a list), fail
/// with a typed error naming the path rather than approximating it.
///
/// Fields arrow-json typed `Float64` because a value genuinely *is* fractional
/// are left alone, as is a field mixing integers and floats — coercing those to
/// `Float64` is ordinary JSON-number behaviour, not loss of an exact integer.
fn refine_wide_integers(schema: &Schema, records: &[Value]) -> Result<Schema, FaucetError> {
    use arrow::datatypes::{DataType, Field};

    /// Values observed at one field across the page (nulls skipped).
    fn observed<'a>(records: &'a [Value], name: &str) -> Vec<&'a Value> {
        records
            .iter()
            .filter_map(|r| r.get(name))
            .filter(|v| !v.is_null())
            .collect()
    }

    /// Does this number need more than `i64` *and* is it an exact integer?
    fn is_wide_integer(v: &Value) -> bool {
        matches!(v, Value::Number(n) if !n.is_i64() && n.is_u64())
    }

    fn refine_field(field: &Field, values: Vec<&Value>) -> Result<Field, FaucetError> {
        match field.data_type() {
            DataType::Float64 if values.iter().any(|v| is_wide_integer(v)) => {
                // Every value integral and non-negative → UInt64 is exact.
                if values
                    .iter()
                    .all(|v| matches!(v, Value::Number(n) if n.is_u64()))
                {
                    Ok(field.clone().with_data_type(DataType::UInt64))
                } else {
                    Err(FaucetError::Transform(format!(
                        "columnar shim: field {:?} mixes an integer above i64::MAX with values \
                         no unsigned type can hold, so no exact Arrow type fits. Convert it to a \
                         string first (a `cast` transform) — it is not silently widened to a \
                         float because that loses the exact value",
                        field.name()
                    )))
                }
            }
            DataType::Struct(children) => {
                let refined = children
                    .iter()
                    .map(|child| {
                        let child_values = values
                            .iter()
                            .filter_map(|v| v.get(child.name()))
                            .filter(|v| !v.is_null())
                            .collect();
                        refine_field(child, child_values).map(Arc::new)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(field
                    .clone()
                    .with_data_type(DataType::Struct(refined.into())))
            }
            // A wide integer inside a list is not re-typed by this pass; refusing
            // beats writing an approximation nobody asked for.
            _ if contains_wide_integer_in_container(&values) => {
                Err(FaucetError::Transform(format!(
                    "columnar shim: field {:?} contains an integer above i64::MAX inside a list, \
                     which the columnar path cannot represent exactly. Convert those elements to \
                     strings first (a `cast` transform)",
                    field.name()
                )))
            }
            _ => Ok(field.clone()),
        }
    }

    /// Any wide integer nested inside an array (at any depth).
    fn contains_wide_integer_in_container(values: &[&Value]) -> bool {
        values.iter().any(|v| holds_wide_in_list(v))
    }

    fn holds_wide_in_list(v: &Value) -> bool {
        fn walk(v: &Value, in_list: bool) -> bool {
            match v {
                Value::Array(items) => items.iter().any(|i| walk(i, true)),
                Value::Object(map) => map.values().any(|i| walk(i, in_list)),
                other => in_list && is_wide_integer(other),
            }
        }
        walk(v, false)
    }

    fn refine_top(field: &Arc<Field>, records: &[Value]) -> Result<Arc<Field>, FaucetError> {
        let values = || {
            records
                .iter()
                .filter_map(|r| r.get(field.name()))
                .filter(|v| !v.is_null())
        };
        let settled = match field.data_type() {
            DataType::Struct(_) => false,
            DataType::Float64 => !values().any(|v| is_wide_integer(v) || holds_wide_in_list(v)),
            _ => !values().any(holds_wide_in_list),
        };
        if settled {
            return Ok(Arc::clone(field));
        }
        refine_field(field, observed(records, field.name())).map(Arc::new)
    }

    let fields = schema
        .fields()
        .iter()
        .map(|f| refine_top(f, records))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Schema::new(fields).with_metadata(schema.metadata().clone()))
}

#[cfg(feature = "masking")]
pub(crate) fn masked_string_columns(
    schema: &Schema,
    records: &[Value],
    masking: &crate::masking::CompiledMasking,
) -> Vec<String> {
    let checks_values = masking.checks_values();
    schema
        .fields()
        .iter()
        .filter(|f| {
            let t = f.data_type();
            (t.is_numeric() || t.is_temporal() || *t == DataType::Boolean)
                && (masking.rewrites_name(f.name())
                    || (checks_values
                        && records.iter().any(|r| {
                            r.get(f.name())
                                .is_some_and(|v| masking.matches_string_rewrite(f.name(), v))
                        })))
        })
        .map(|f| f.name().clone())
        .collect()
}

/// `schema` without the named top-level columns (shares the `Arc` when none
/// match). Used after `on_drift: ignore` removed fields from a page so the
/// re-encode does not add them back as all-null columns.
pub(crate) fn project_out(schema: &SchemaRef, names: &[String]) -> SchemaRef {
    if names.is_empty() || !schema.fields().iter().any(|f| names.contains(f.name())) {
        return Arc::clone(schema);
    }
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .filter(|f| !names.contains(f.name()))
        .map(|f| f.as_ref().clone())
        .collect();
    Arc::new(Schema::new(fields).with_metadata(schema.metadata().clone()))
}

/// `schema` with the named top-level columns as nullable Utf8.
pub(crate) fn widen_to_utf8(
    schema: &SchemaRef,
    names: &std::collections::BTreeSet<String>,
) -> SchemaRef {
    if !schema.fields().iter().any(|f| names.contains(f.name())) {
        return Arc::clone(schema);
    }
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| {
            if names.contains(f.name()) {
                Field::new(f.name(), DataType::Utf8, true).with_metadata(f.metadata().clone())
            } else {
                f.as_ref().clone()
            }
        })
        .collect();
    Arc::new(Schema::new(fields).with_metadata(schema.metadata().clone()))
}

/// Encode a slice of JSON records into a single [`RecordBatch`] against `schema`.
///
/// Returns an empty batch if `records` is empty. A fractional number bound
/// for an integer column is an error (see [`check_integral`]).
pub fn values_to_record_batch(
    records: &[Value],
    schema: SchemaRef,
) -> Result<RecordBatch, FaucetError> {
    check_integral(records, &schema)?;
    let rehexed = binary_values_cow(records, &schema)?;
    let mut decoder = arrow_json::ReaderBuilder::new(schema.clone())
        .build_decoder()
        .map_err(|e| te("decoder build", e))?;
    match &rehexed {
        Some(cows) => decoder.serialize(cows.as_slice()),
        None => decoder.serialize(records),
    }
    .map_err(|e| te("encode", e))?;
    let mut batches = Vec::new();
    while let Some(b) = decoder.flush().map_err(|e| te("flush", e))? {
        batches.push(b);
    }
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    if batches.len() == 1 {
        return Ok(batches.pop().unwrap());
    }
    arrow::compute::concat_batches(&schema, &batches).map_err(|e| te("concat", e))
}

/// A page converted to Arrow by [`convert_page_or_rows`].
#[derive(Debug)]
#[non_exhaustive]
pub struct ConvertedRows<E> {
    /// The rows that converted, in page order; `None` when none did.
    pub batch: Option<RecordBatch>,
    /// `(page index, error)` of each row that did not convert, ascending.
    pub failed: Vec<(usize, E)>,
}

/// Convert a page for a sink that reports per-row outcomes: the whole page
/// in one call, and row by row only when that fails. Rows that fail alone
/// are listed; the rest are converted together, and that conversion's error
/// (a page past an Arrow size limit, say) is returned as is.
///
/// `convert` must treat each row independently, as a conversion against a
/// fixed schema does ([`values_to_record_batch`]).
pub fn convert_page_or_rows<E>(
    records: &[Value],
    convert: impl Fn(&[Value]) -> Result<RecordBatch, E>,
) -> Result<ConvertedRows<E>, E> {
    if records.is_empty() {
        return Ok(ConvertedRows {
            batch: None,
            failed: Vec::new(),
        });
    }
    if let Ok(batch) = convert(records) {
        return Ok(ConvertedRows {
            batch: Some(batch),
            failed: Vec::new(),
        });
    }
    // The whole page failed. Bisect to the rows that fail alone: a range that
    // converts is good as a whole, so one bad row costs about 2 log n
    // conversions, not one per row. Bisection pays only while failures are
    // rare: a range of `PER_ROW_BELOW` rows or fewer, or any range once the
    // failures found so far are dense, is converted row by row (the same
    // outcome per row, without re-converting ranges that fail again).
    const PER_ROW_BELOW: usize = 16;
    let mut failed = Vec::new();
    let mut good: Vec<&Value> = Vec::with_capacity(records.len());
    let mut ranges = vec![(0, records.len())];
    // Depth-first, lowest range first, so `failed` and `good` stay ascending.
    while let Some((lo, hi)) = ranges.pop() {
        let seen = good.len() + failed.len();
        let dense = failed.len() >= 4 && failed.len() * 8 > seen;
        let range = &records[lo..hi];
        // A range that converts whole is good (one call). Under dense failures
        // the probe is skipped: it would fail again.
        if !dense && hi - lo < records.len() && convert(range).is_ok() {
            good.extend(range);
            continue;
        }
        if hi - lo <= PER_ROW_BELOW || dense {
            for i in lo..hi {
                match convert(&records[i..=i]) {
                    Ok(_) => good.push(&records[i]),
                    Err(e) => failed.push((i, e)),
                }
            }
            continue;
        }
        let mid = lo + (hi - lo) / 2;
        ranges.push((mid, hi));
        ranges.push((lo, mid));
    }
    let batch = if good.is_empty() {
        None
    } else {
        let good: Vec<Value> = good.into_iter().cloned().collect();
        Some(convert(&good)?)
    };
    Ok(ConvertedRows { batch, failed })
}

fn holds_binary(dt: &DataType) -> bool {
    match dt {
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => true,
        DataType::Struct(fields) => fields.iter().any(|f| holds_binary(f.data_type())),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            holds_binary(f.data_type())
        }
        _ => false,
    }
}

#[derive(Clone, Copy)]
enum FieldPath<'a> {
    Root(&'a str),
    Child(&'a FieldPath<'a>, &'a str),
    Item(&'a FieldPath<'a>),
}

impl std::fmt::Display for FieldPath<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Root(name) => f.write_str(name),
            Self::Child(parent, name) => write!(f, "{parent}.{name}"),
            Self::Item(parent) => write!(f, "{parent}[]"),
        }
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(char::from(DIGITS[usize::from(b >> 4)]));
        out.push(char::from(DIGITS[usize::from(b & 0x0f)]));
    }
    out
}

fn uuid_hex(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let hex = |b: &u8| b.is_ascii_hexdigit();
    match bytes.len() {
        32 if bytes.iter().all(hex) => Some(s.to_ascii_lowercase()),
        36 if [8, 13, 18, 23].iter().all(|&i| bytes[i] == b'-')
            && bytes
                .iter()
                .enumerate()
                .all(|(i, b)| matches!(i, 8 | 13 | 18 | 23) || hex(b)) =>
        {
            Some(s.replace('-', "").to_ascii_lowercase())
        }
        _ => None,
    }
}

/// Rewrite the values `records` bind for binary columns of `schema` into the
/// hex arrow-json reads.
///
/// Binary values travel as standard base64 (the canonical rendering,
/// [`crate::fidelity`]). For a `FixedSizeBinary(16)` column (a UUID) a dashed
/// `8-4-4-4-12` UUID or 32 hex digits are also accepted: neither can be the
/// base64 of 16 bytes. Any other string that is not base64 is an error.
/// Returns `None` when `schema` has no binary column, so callers can skip
/// the copy.
pub fn binary_values_for_arrow_json(
    records: &[Value],
    schema: &Schema,
) -> Result<Option<Vec<Value>>, FaucetError> {
    Ok(binary_values_cow(records, schema)?
        .map(|cows| cows.into_iter().map(std::borrow::Cow::into_owned).collect()))
}

/// Whether `rewrite` (below) would touch `value` against `dt`: a string in a
/// binary position, at any depth.
fn touches_binary(value: &Value, dt: &DataType) -> bool {
    match (value, dt) {
        (Value::String(_), dt) => !dt.is_nested() && holds_binary(dt),
        (Value::Object(map), DataType::Struct(fields)) => fields.iter().any(|f| {
            map.get(f.name())
                .is_some_and(|v| touches_binary(v, f.data_type()))
        }),
        (
            Value::Array(items),
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _),
        ) => items.iter().any(|i| touches_binary(i, f.data_type())),
        _ => false,
    }
}

/// [`binary_values_for_arrow_json`] copy-on-write: a record holding no string
/// in a binary position stays borrowed, so a page with no binary values
/// clones nothing. `None` when `schema` has no binary column.
pub fn binary_values_cow<'a>(
    records: &'a [Value],
    schema: &Schema,
) -> Result<Option<Vec<std::borrow::Cow<'a, Value>>>, FaucetError> {
    use base64::Engine as _;
    use std::borrow::Cow;
    fn rewrite(value: &mut Value, dt: &DataType, path: FieldPath<'_>) -> Result<(), FaucetError> {
        match (value, dt) {
            (Value::String(s), DataType::FixedSizeBinary(16)) if uuid_hex(s).is_some() => {
                *s = uuid_hex(s).unwrap_or_default();
                Ok(())
            }
            (Value::String(s), dt) if !dt.is_nested() && holds_binary(dt) => {
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(s.as_bytes())
                    .map_err(|_| {
                        FaucetError::Transform(format!(
                            "columnar shim: field '{path}' holds a string of {} bytes, which is not base64",
                            s.len()
                        ))
                    })?;
                *s = hex_lower(&bytes);
                Ok(())
            }
            (Value::Object(map), DataType::Struct(fields)) => {
                for f in fields {
                    if let Some(v) = map.get_mut(f.name()) {
                        rewrite(v, f.data_type(), FieldPath::Child(&path, f.name()))?;
                    }
                }
                Ok(())
            }
            (
                Value::Array(items),
                DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _),
            ) => {
                for item in items {
                    rewrite(item, f.data_type(), path)?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
    let fields: Vec<&Field> = schema
        .fields()
        .iter()
        .map(|f| f.as_ref())
        .filter(|f| holds_binary(f.data_type()))
        .collect();
    if fields.is_empty() {
        return Ok(None);
    }
    let mut out: Vec<Cow<'a, Value>> = Vec::with_capacity(records.len());
    for record in records {
        let needs = match record {
            Value::Object(map) => fields.iter().any(|f| {
                map.get(f.name())
                    .is_some_and(|v| touches_binary(v, f.data_type()))
            }),
            _ => false,
        };
        if !needs {
            out.push(Cow::Borrowed(record));
            continue;
        }
        let mut owned = record.clone();
        if let Value::Object(map) = &mut owned {
            for f in &fields {
                if let Some(v) = map.get_mut(f.name()) {
                    rewrite(v, f.data_type(), FieldPath::Root(f.name()))?;
                }
            }
        }
        out.push(Cow::Owned(owned));
    }
    Ok(Some(out))
}

/// Refuse a fractional JSON number bound for an integer column of `schema`,
/// at any depth (struct fields, list items, map values).
///
/// arrow-json converts a float into an integer column by truncating it
/// (`3.7` → `3`), so any JSON → Arrow decode against a declared or inferred
/// integer type should run this first. Whole floats (`3.0`) pass.
pub fn check_integral(records: &[Value], schema: &Schema) -> Result<(), FaucetError> {
    use arrow::datatypes::DataType;

    fn map_value(entries: &Field) -> Option<&DataType> {
        match entries.data_type() {
            DataType::Struct(fields) => fields.get(1).map(|f| f.data_type()),
            _ => None,
        }
    }

    fn holds_integer(dt: &DataType) -> bool {
        match dt {
            DataType::Struct(fields) => fields.iter().any(|f| holds_integer(f.data_type())),
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                holds_integer(f.data_type())
            }
            DataType::Map(entries, _) => map_value(entries).is_some_and(holds_integer),
            other => other.is_integer(),
        }
    }

    fn walk(value: &Value, dt: &DataType, path: FieldPath<'_>) -> Result<(), FaucetError> {
        match (value, dt) {
            (Value::Number(n), dt) if dt.is_integer() => {
                if n.as_i64().is_none()
                    && n.as_u64().is_none()
                    && n.as_f64()
                        .is_none_or(|x| x.fract() != 0.0 || !x.is_finite())
                {
                    return Err(FaucetError::Transform(format!(
                        "field '{path}': {n} is not a whole number, but the column is {dt}"
                    )));
                }
                Ok(())
            }
            (Value::Object(map), DataType::Struct(fields)) => {
                for f in fields {
                    if let Some(child) = map.get(f.name()) {
                        walk(child, f.data_type(), FieldPath::Child(&path, f.name()))?;
                    }
                }
                Ok(())
            }
            (
                Value::Array(items),
                DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _),
            ) => {
                for item in items {
                    walk(item, f.data_type(), FieldPath::Item(&path))?;
                }
                Ok(())
            }
            (Value::Object(map), DataType::Map(entries, _)) => {
                if let Some(dt) = map_value(entries).filter(|dt| holds_integer(dt)) {
                    for (key, child) in map {
                        walk(child, dt, FieldPath::Child(&path, key))?;
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    let fields: Vec<_> = schema
        .fields()
        .iter()
        .filter(|f| holds_integer(f.data_type()))
        .collect();
    if fields.is_empty() {
        return Ok(());
    }
    for record in records {
        let Value::Object(map) = record else { continue };
        for f in &fields {
            if let Some(v) = map.get(f.name()) {
                walk(v, f.data_type(), FieldPath::Root(f.name()))?;
            }
        }
    }
    Ok(())
}

/// Convenience: infer the schema from `records` and encode them into a batch.
pub fn values_to_record_batch_inferred(records: &[Value]) -> Result<RecordBatch, FaucetError> {
    let schema = infer_arrow_schema(records)?;
    values_to_record_batch(records, schema)
}

/// Decode a [`RecordBatch`] into JSON objects (one per row).
///
/// A null-valued column is emitted as `"key": null` rather than omitted —
/// without this a `SELECT *`-style identity would silently delete every
/// explicit-null field (audit #321 H6). An empty batch returns an empty `Vec`.
///
/// Values follow the canonical renderings of [`crate::fidelity`]: decimals are
/// exact strings (`"12345678901234567890.12"`) rather than JSON numbers, which
/// `serde_json` would round through `f64`; non-finite floats become a counted
/// `null`; binary columns are base64; timestamps and times carry their unit's
/// native precision, and a zoned timestamp its offset.
///
/// The values are built straight from the Arrow arrays when every column is
/// one of: null, boolean, integers, `Float64`, strings, binary, decimals,
/// timestamps (no zone or a zone that parses), times, dates, structs, lists
/// (list, large list, fixed-size list), maps with string keys, and
/// dictionaries of `Utf8` / `LargeUtf8` values. A null dictionary value (key
/// or value) renders `null` on both paths, for every value type.
/// `Float32` and `Float16` values render through [`crate::fidelity::float32`]
/// on both paths. A batch holding anything else, or nesting deeper than 32
/// levels, is converted whole through `arrow-json` with explicit nulls.
/// Duplicate field names in a JSON object schema are rejected. The choice is made before any
/// value is rendered, so a batch is never converted by both, and the two
/// produce the same values, key order, non-finite count and errors.
pub fn record_batch_to_values(batch: &RecordBatch) -> Result<Vec<Value>, FaucetError> {
    match direct::convert(batch) {
        Some(values) => Ok(values),
        None => record_batch_to_values_json(batch),
    }
}

fn check_json_field_names(fields: &arrow::datatypes::Fields) -> Result<(), FaucetError> {
    let mut seen = std::collections::HashSet::with_capacity(fields.len());
    for field in fields {
        if !seen.insert(field.name()) {
            return Err(FaucetError::Transform(format!(
                "Arrow: duplicate field name '{}'",
                field.name()
            )));
        }
        check_json_child_names(field.data_type())?;
    }
    Ok(())
}

fn check_json_child_names(dt: &DataType) -> Result<(), FaucetError> {
    match dt {
        DataType::Struct(fields) => check_json_field_names(fields),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => check_json_child_names(field.data_type()),
        DataType::Dictionary(_, values) => check_json_child_names(values),
        DataType::Union(fields, _) => {
            for (_, field) in fields.iter() {
                check_json_child_names(field.data_type())?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn record_batch_to_values_json(batch: &RecordBatch) -> Result<Vec<Value>, FaucetError> {
    check_json_field_names(batch.schema_ref().fields())?;
    let mut buf = Vec::with_capacity(batch.get_array_memory_size().min(JSON_HOP_PRESIZE_CAP));
    {
        let mut writer = arrow_json::writer::WriterBuilder::new()
            .with_explicit_nulls(true)
            .with_encoder_factory(Arc::new(ExactEncoderFactory))
            .build::<_, arrow_json::writer::JsonArray>(&mut buf);
        writer.write(batch).map_err(|e| te("json write", e))?;
        writer.finish().map_err(|e| te("json finish", e))?;
    }
    serde_json::from_slice(&buf).map_err(|e| te("json parse", e))
}

const JSON_HOP_PRESIZE_CAP: usize = 64 * 1024 * 1024;

#[derive(Debug)]
struct ExactEncoderFactory;

struct StringEncoder<F: FnMut(usize) -> String>(F);

impl<F: FnMut(usize) -> String> arrow_json::writer::Encoder for StringEncoder<F> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        let text = (self.0)(idx);
        serde_json::to_writer(&mut *out, &text).expect("writing to a Vec cannot fail");
    }
}

// arrow-json skips dictionary value nulls until apache/arrow-rs#12259; delete with its factory arm then (#1115).
struct DictionaryValues<'a> {
    key: direct::KeyAt<'a>,
    nulls: Option<arrow::buffer::NullBuffer>,
    values: arrow_json::writer::NullableEncoder<'a>,
}

impl arrow_json::writer::Encoder for DictionaryValues<'_> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        if self.nulls.as_ref().is_some_and(|nulls| nulls.is_null(idx)) {
            out.extend_from_slice(b"null");
        } else {
            self.values.encode((self.key)(idx), out);
        }
    }
}

struct ValueEncoder<F: FnMut(usize) -> Value>(F);

impl<F: FnMut(usize) -> Value> arrow_json::writer::Encoder for ValueEncoder<F> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        serde_json::to_writer(&mut *out, &(self.0)(idx)).expect("writing to a Vec cannot fail");
    }
}

fn arrow_precision(unit: &arrow::datatypes::TimeUnit) -> crate::fidelity::TimePrecision {
    use crate::fidelity::TimePrecision;
    use arrow::datatypes::TimeUnit;
    match unit {
        TimeUnit::Second => TimePrecision::Seconds,
        TimeUnit::Millisecond => TimePrecision::Millis,
        TimeUnit::Microsecond => TimePrecision::Micros,
        TimeUnit::Nanosecond => TimePrecision::Nanos,
    }
}

/// An epoch offset in `precision` units: an instant in `zone` when the column
/// has one, a local date-time otherwise.
fn timestamp_json(
    v: i64,
    precision: crate::fidelity::TimePrecision,
    zone: Option<&arrow::array::timezone::Tz>,
) -> Value {
    use crate::fidelity::TimePrecision;
    let utc = match precision {
        TimePrecision::Seconds => chrono::DateTime::from_timestamp(v, 0),
        TimePrecision::Millis => chrono::DateTime::from_timestamp_millis(v),
        TimePrecision::Micros => chrono::DateTime::from_timestamp_micros(v),
        _ => Some(chrono::DateTime::from_timestamp_nanos(v)),
    };
    match (utc, zone) {
        (Some(utc), Some(tz)) => crate::fidelity::timestamp(&utc.with_timezone(tz), precision),
        (Some(utc), None) => crate::fidelity::timestamp_naive(&utc.naive_utc(), precision),
        (None, _) => Value::from(v),
    }
}

/// A time of day `v` units after midnight.
fn time_json(v: i64, unit: &arrow::datatypes::TimeUnit) -> Value {
    use arrow::datatypes::TimeUnit;
    let (per_second, nanos_per_unit) = match unit {
        TimeUnit::Second => (1, 1_000_000_000),
        TimeUnit::Millisecond => (1_000, 1_000_000),
        TimeUnit::Microsecond => (1_000_000, 1_000),
        TimeUnit::Nanosecond => (1_000_000_000, 1),
    };
    u32::try_from(v.div_euclid(per_second))
        .ok()
        .zip(u32::try_from(v.rem_euclid(per_second) * nanos_per_unit).ok())
        .and_then(|(s, n)| chrono::NaiveTime::from_num_seconds_from_midnight_opt(s, n))
        .map_or_else(
            || Value::from(v),
            |t| crate::fidelity::time(&t, arrow_precision(unit)),
        )
}

fn nullable<'a>(
    encoder: impl arrow_json::writer::Encoder + 'a,
    array: &'a dyn arrow::array::Array,
) -> arrow_json::writer::NullableEncoder<'a> {
    arrow_json::writer::NullableEncoder::new(Box::new(encoder), array.nulls().cloned())
}

impl arrow_json::writer::EncoderFactory for ExactEncoderFactory {
    fn make_default_encoder<'a>(
        &self,
        field: &'a arrow::datatypes::FieldRef,
        array: &'a dyn arrow::array::Array,
        options: &'a arrow_json::writer::EncoderOptions,
    ) -> Result<Option<arrow_json::writer::NullableEncoder<'a>>, arrow::error::ArrowError> {
        use arrow::array::AsArray;
        use arrow::datatypes::{
            DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, Float16Type,
            Float32Type, Float64Type, Time32MillisecondType, Time32SecondType,
            Time64MicrosecondType, Time64NanosecondType, TimeUnit, TimestampMicrosecondType,
            TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
        };
        let enc = match array.data_type() {
            DataType::Decimal32(..) => {
                let a = array.as_primitive::<Decimal32Type>();
                nullable(StringEncoder(move |i| a.value_as_string(i)), array)
            }
            DataType::Decimal64(..) => {
                let a = array.as_primitive::<Decimal64Type>();
                nullable(StringEncoder(move |i| a.value_as_string(i)), array)
            }
            DataType::Decimal128(..) => {
                let a = array.as_primitive::<Decimal128Type>();
                nullable(StringEncoder(move |i| a.value_as_string(i)), array)
            }
            DataType::Decimal256(..) => {
                let a = array.as_primitive::<Decimal256Type>();
                nullable(StringEncoder(move |i| a.value_as_string(i)), array)
            }
            DataType::Float64 => {
                let a = array.as_primitive::<Float64Type>();
                if a.values().iter().all(|v| v.is_finite()) {
                    return Ok(None);
                }
                nullable(
                    ValueEncoder(move |i| crate::fidelity::float64(a.value(i))),
                    array,
                )
            }
            DataType::Float32 => {
                let a = array.as_primitive::<Float32Type>();
                nullable(
                    ValueEncoder(move |i| crate::fidelity::float32(a.value(i))),
                    array,
                )
            }
            DataType::Float16 => {
                let a = array.as_primitive::<Float16Type>();
                nullable(
                    ValueEncoder(move |i| crate::fidelity::float32(f32::from(a.value(i)))),
                    array,
                )
            }
            DataType::Binary => {
                let a = array.as_binary::<i32>();
                nullable(
                    ValueEncoder(move |i| crate::fidelity::binary(a.value(i))),
                    array,
                )
            }
            DataType::LargeBinary => {
                let a = array.as_binary::<i64>();
                nullable(
                    ValueEncoder(move |i| crate::fidelity::binary(a.value(i))),
                    array,
                )
            }
            DataType::BinaryView => {
                let a = array.as_binary_view();
                nullable(
                    ValueEncoder(move |i| crate::fidelity::binary(a.value(i))),
                    array,
                )
            }
            DataType::FixedSizeBinary(_) => {
                let a = array.as_fixed_size_binary();
                nullable(
                    ValueEncoder(move |i| crate::fidelity::binary(a.value(i))),
                    array,
                )
            }
            DataType::Timestamp(unit, tz) => {
                let zone = match tz {
                    Some(name) => match name.parse::<arrow::array::timezone::Tz>() {
                        Ok(z) => Some(z),
                        Err(_) => return Ok(None),
                    },
                    None => None,
                };
                let precision = arrow_precision(unit);
                let values: Vec<i64> = match unit {
                    TimeUnit::Second => array
                        .as_primitive::<TimestampSecondType>()
                        .values()
                        .to_vec(),
                    TimeUnit::Millisecond => array
                        .as_primitive::<TimestampMillisecondType>()
                        .values()
                        .to_vec(),
                    TimeUnit::Microsecond => array
                        .as_primitive::<TimestampMicrosecondType>()
                        .values()
                        .to_vec(),
                    TimeUnit::Nanosecond => array
                        .as_primitive::<TimestampNanosecondType>()
                        .values()
                        .to_vec(),
                };
                nullable(
                    ValueEncoder(move |i| timestamp_json(values[i], precision, zone.as_ref())),
                    array,
                )
            }
            DataType::Time32(unit) => {
                let unit = *unit;
                let values: Vec<i64> = match unit {
                    TimeUnit::Second => array
                        .as_primitive::<Time32SecondType>()
                        .values()
                        .iter()
                        .map(|v| i64::from(*v))
                        .collect(),
                    _ => array
                        .as_primitive::<Time32MillisecondType>()
                        .values()
                        .iter()
                        .map(|v| i64::from(*v))
                        .collect(),
                };
                nullable(ValueEncoder(move |i| time_json(values[i], &unit)), array)
            }
            DataType::Time64(unit) => {
                let unit = *unit;
                let values: Vec<i64> = match unit {
                    TimeUnit::Nanosecond => array
                        .as_primitive::<Time64NanosecondType>()
                        .values()
                        .to_vec(),
                    _ => array
                        .as_primitive::<Time64MicrosecondType>()
                        .values()
                        .to_vec(),
                };
                nullable(ValueEncoder(move |i| time_json(values[i], &unit)), array)
            }
            DataType::Dictionary(..) => {
                let Some((key, values)) = direct::dictionary_parts(array) else {
                    return Ok(None);
                };
                let nulls = array.logical_nulls();
                let values = arrow_json::writer::make_encoder(field, values, options)?;
                arrow_json::writer::NullableEncoder::new(
                    Box::new(DictionaryValues {
                        key,
                        nulls: nulls.clone(),
                        values,
                    }),
                    nulls,
                )
            }
            _ => return Ok(None),
        };
        Ok(Some(enc))
    }
}

/// Bytes the rows of `batch` occupy — its own slice of each column, so a
/// sliced batch is not charged for the whole parent buffers.
pub(crate) fn batch_slice_bytes(batch: &RecordBatch) -> u64 {
    use arrow::array::Array;
    batch
        .columns()
        .iter()
        .map(|c| {
            c.to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| c.get_array_memory_size()) as u64
        })
        .sum()
}

/// Compare two schemas for field-level equality (name + data-type + nullability).
pub fn schema_eq(a: &Schema, b: &Schema) -> bool {
    a.fields() == b.fields()
}

#[cfg(test)]
mod slice_bytes_tests {
    use super::*;
    use arrow::array::Int64Array;

    #[test]
    fn a_sliced_batch_is_charged_for_its_rows_only() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let col = Arc::new(Int64Array::from_iter_values(0..1000));
        let batch = RecordBatch::try_new(schema, vec![col]).unwrap();
        assert_eq!(batch_slice_bytes(&batch), 8000);
        assert_eq!(batch_slice_bytes(&batch.slice(0, 10)), 80);
        assert!(batch.slice(0, 10).get_array_memory_size() >= 8000);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn project_out_removes_named_columns_and_shares_when_none_match() {
        let schema = Arc::new(
            Schema::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new("extra", DataType::Utf8, true),
            ])
            .with_metadata([("k".to_string(), "v".to_string())].into()),
        );
        let same = project_out(&schema, &["nope".to_string()]);
        assert!(Arc::ptr_eq(&same, &schema));
        let cut = project_out(&schema, &["extra".to_string()]);
        let names: Vec<_> = cut.fields().iter().map(|f| f.name().clone()).collect();
        assert_eq!(names, vec!["id"]);
        assert_eq!(cut.metadata().get("k").map(String::as_str), Some("v"));
        let none = project_out(&schema, &["id".to_string(), "extra".to_string()]);
        assert!(none.fields().is_empty());
    }

    #[test]
    fn a_fractional_number_in_an_integer_column_is_refused() {
        use arrow::datatypes::{DataType, Field, Fields};
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new(
                "s",
                DataType::Struct(Fields::from(vec![Field::new("m", DataType::Int32, true)])),
                true,
            ),
            Field::new(
                "l",
                DataType::List(Arc::new(Field::new("item", DataType::UInt8, true))),
                true,
            ),
            Field::new("f", DataType::Float64, true),
        ]));
        let ok = [
            json!({"n": 3.0, "s": {"m": 2}, "l": [1, 2], "f": 1.5}),
            json!("x"),
        ];
        let batch = values_to_record_batch(&ok[..1], schema.clone()).unwrap();
        assert_eq!(batch.num_rows(), 1);
        check_integral(&ok, &schema).unwrap();
        for (bad, field) in [
            (json!({"n": 3.7}), "n"),
            (json!({"s": {"m": 0.5}}), "s.m"),
            (json!({"l": [1, 2.25]}), "l[]"),
        ] {
            let err = values_to_record_batch(&[bad], schema.clone()).unwrap_err();
            assert!(err.to_string().contains(&format!("'{field}'")), "{err}");
        }
        let floats = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
        check_integral(&[json!({"f": 0.5})], &floats).unwrap();
    }

    #[test]
    fn arrow_map_integer_values_must_be_whole() {
        use arrow::datatypes::Fields;
        let entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Int64, true),
            ])),
            false,
        ));
        let map = Field::new("m", DataType::Map(entries, false), true);
        let schema = Arc::new(Schema::new(vec![
            map.clone(),
            Field::new("s", DataType::Struct(Fields::from(vec![map])), true),
        ]));
        for (bad, path) in [
            (json!({"m": {"key": 3.7}}), "m.key"),
            (json!({"s": {"m": {"key": 3.7}}}), "s.m.key"),
        ] {
            let error = values_to_record_batch(&[bad], schema.clone()).unwrap_err();
            assert!(error.to_string().contains(path), "{error}");
        }
        let batch = values_to_record_batch(
            &[json!({"m": {"key": 3.0}, "s": {"m": {"key": null}}})],
            schema,
        )
        .unwrap();
        assert_eq!(
            record_batch_to_values(&batch).unwrap(),
            vec![json!({"m": {"key": 3}, "s": {"m": {"key": null}}})]
        );
    }

    #[test]
    fn maps_without_integer_values_are_not_walked() {
        use arrow::datatypes::Fields;
        let text_entries = Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Utf8, true),
            ])),
            false,
        ));
        // A map whose entries are not a struct holds no integer values.
        let odd_entries = Arc::new(Field::new("entries", DataType::Int64, false));
        let schema = Schema::new(vec![Field::new(
            "s",
            DataType::Struct(Fields::from(vec![
                Field::new("n", DataType::Int64, true),
                Field::new("text", DataType::Map(text_entries, false), true),
                Field::new("odd", DataType::Map(odd_entries, false), true),
            ])),
            true,
        )]);
        check_integral(
            &[json!({"s": {"n": 1, "text": {"a": 1.5}, "odd": {"a": 2.5}}})],
            &schema,
        )
        .unwrap();
        let err = check_integral(&[json!({"s": {"n": 1.5}})], &schema).unwrap_err();
        assert!(err.to_string().contains("'s.n'"), "{err}");
    }

    #[test]
    fn round_trip_scalars_nulls_nested() {
        let recs = vec![
            json!({"id": 1, "name": "a", "score": 1.5, "ok": true, "tags": ["x", "y"]}),
            json!({"id": 2, "name": null, "score": null, "ok": false, "tags": []}),
        ];
        let batch = values_to_record_batch_inferred(&recs).unwrap();
        assert_eq!(batch.num_rows(), 2);
        let back = record_batch_to_values(&batch).unwrap();
        assert_eq!(back[0]["id"], json!(1));
        assert_eq!(back[0]["tags"], json!(["x", "y"]));
        // #321 H6: an explicit-null field survives the round-trip.
        assert!(back[1].as_object().unwrap().contains_key("name"));
        assert_eq!(back[1]["name"], json!(null));
    }

    #[test]
    fn empty_records_yield_empty_batch_and_back() {
        let schema = infer_arrow_schema(&[json!({"a": 1})]).unwrap();
        let batch = values_to_record_batch(&[], schema).unwrap();
        assert_eq!(batch.num_rows(), 0);
        assert!(record_batch_to_values(&batch).unwrap().is_empty());
    }

    fn decimal_batch() -> RecordBatch {
        use arrow::array::Decimal128Array;
        use arrow::datatypes::{DataType, Field};
        let amounts = Decimal128Array::from(vec![
            Some(12_345_678_901_234_567_890_123_456_789_012_345_678_i128),
            None,
            Some(-1),
        ])
        .with_precision_and_scale(38, 2)
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(38, 2),
            true,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(amounts)]).unwrap()
    }

    #[test]
    fn decimals_survive_as_exact_strings_and_round_trip() {
        let batch = decimal_batch();
        let values = record_batch_to_values(&batch).unwrap();
        assert_eq!(
            values[0]["amount"],
            json!("123456789012345678901234567890123456.78")
        );
        assert_eq!(values[1]["amount"], json!(null));
        assert_eq!(values[2]["amount"], json!("-0.01"));
        let back = values_to_record_batch(&values, batch.schema()).unwrap();
        assert_eq!(back, batch);
    }

    #[test]
    fn nested_decimals_are_exact_too() {
        use arrow::array::{Decimal128Array, ListArray};
        use arrow::buffer::OffsetBuffer;
        use arrow::datatypes::{DataType, Field};
        let item = Arc::new(Field::new("item", DataType::Decimal128(38, 0), true));
        let values = Decimal128Array::from(vec![99_999_999_999_999_999_999_999_i128])
            .with_precision_and_scale(38, 0)
            .unwrap();
        let list = ListArray::new(
            item.clone(),
            OffsetBuffer::from_lengths([1]),
            Arc::new(values),
            None,
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "ids",
            DataType::List(item),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(list)]).unwrap();
        let rows = record_batch_to_values(&batch).unwrap();
        assert_eq!(rows[0]["ids"], json!(["99999999999999999999999"]));
    }

    #[test]
    fn non_finite_floats_become_counted_nulls() {
        use arrow::array::{Float32Array, Float64Array};
        use arrow::datatypes::{DataType, Field};
        let halves = arrow::compute::cast(
            &Float32Array::from(vec![Some(f32::INFINITY), Some(0.5), None, Some(f32::NAN)]),
            &DataType::Float16,
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", DataType::Float64, true),
            Field::new("f", DataType::Float32, true),
            Field::new("h", DataType::Float16, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Float64Array::from(vec![
                    Some(f64::NAN),
                    Some(f64::INFINITY),
                    Some(1.5),
                    None,
                ])),
                Arc::new(Float32Array::from(vec![
                    Some(f32::NEG_INFINITY),
                    Some(0.1),
                    Some(f32::NAN),
                    Some(2.0),
                ])),
                halves,
            ],
        )
        .unwrap();
        let counter = crate::fidelity::NonFiniteCounter::new();
        let rows = counter.scope_sync(|| record_batch_to_values(&batch).unwrap());
        assert_eq!(rows[0]["d"], json!(null));
        assert_eq!(rows[1]["d"], json!(null));
        assert_eq!(rows[2]["d"], json!(1.5));
        assert_eq!(rows[3]["d"], json!(null));
        assert_eq!(rows[0]["f"], json!(null));
        assert_eq!(rows[1]["f"].to_string(), "0.1");
        assert_eq!(rows[2]["f"], json!(null));
        assert_eq!(rows[0]["h"], json!(null));
        assert_eq!(rows[1]["h"], json!(0.5));
        assert_eq!(rows[2]["h"], json!(null));
        assert_eq!(rows[3]["h"], json!(null));
        assert_eq!(counter.count(), 6, "every non-finite value is counted");

        let rows = vec![
            json!({"d": "NaN", "f": 1.0, "h": 1.0}),
            json!({"d": "Infinity", "f": 1.0, "h": 1.0}),
            json!({"d": 1.5, "f": 1.0, "h": 1.0}),
        ];
        let back = values_to_record_batch(&rows, schema).unwrap();
        let d = back
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(d.value(0).is_nan());
        assert_eq!(d.value(1), f64::INFINITY);
        assert_eq!(d.value(2), 1.5);
    }

    #[test]
    fn all_finite_floats_keep_the_default_encoding() {
        let batch = values_to_record_batch_inferred(&[json!({"x": 0.25})]).unwrap();
        assert_eq!(record_batch_to_values(&batch).unwrap()[0]["x"], json!(0.25));
    }

    #[test]
    fn columnar_page_reports_rows() {
        let batch = values_to_record_batch_inferred(&[json!({"a": 1}), json!({"a": 2})]).unwrap();
        let page = ColumnarPage::new(batch, Some(json!({"lsn": 42})));
        assert_eq!(page.num_rows(), 2);
        assert_eq!(page.bookmark, Some(json!({"lsn": 42})));
    }
}

#[cfg(test)]
mod wide_integer_tests {
    use super::*;
    use serde_json::json;

    /// #460: arrow-json types an integer above `i64::MAX` as `Float64`, so
    /// `18446744073709551615` used to come back as `1.8446744073709552e19` with
    /// `Ok`. It must now round-trip exactly.
    #[test]
    fn u64_above_i64_max_round_trips_exactly() {
        let recs = vec![json!({"id": u64::MAX})];
        let back =
            record_batch_to_values(&values_to_record_batch_inferred(&recs).unwrap()).unwrap();
        assert_eq!(back[0]["id"], json!(u64::MAX), "exact value must survive");
        assert!(back[0]["id"].is_u64(), "and stay an integer, not a float");
    }

    #[test]
    fn mixed_small_and_wide_integers_all_survive() {
        let recs = vec![
            json!({"id": 1}),
            json!({"id": u64::MAX}),
            json!({"id": null}),
        ];
        let back =
            record_batch_to_values(&values_to_record_batch_inferred(&recs).unwrap()).unwrap();
        assert_eq!(back[0]["id"], json!(1));
        assert_eq!(back[1]["id"], json!(u64::MAX));
        assert_eq!(back[2]["id"], json!(null));
    }

    #[test]
    fn wide_integer_nested_in_a_struct_survives() {
        let recs = vec![json!({"outer": {"id": u64::MAX, "n": 3}})];
        let back =
            record_batch_to_values(&values_to_record_batch_inferred(&recs).unwrap()).unwrap();
        assert_eq!(back[0]["outer"]["id"], json!(u64::MAX));
        assert_eq!(back[0]["outer"]["n"], json!(3));
    }

    /// Genuine floats, and integer/float mixes, keep their existing behaviour —
    /// coercing those to Float64 is ordinary JSON-number semantics, not loss of
    /// an exact integer.
    #[test]
    fn genuine_floats_are_untouched() {
        let recs = vec![json!({"a": 1.5}), json!({"a": 2})];
        let back =
            record_batch_to_values(&values_to_record_batch_inferred(&recs).unwrap()).unwrap();
        assert_eq!(back[0]["a"], json!(1.5));
        assert_eq!(back[1]["a"], json!(2.0));

        // i64 range is unaffected (2^53+1 already round-tripped before).
        let recs = vec![json!({"n": 9007199254740993i64, "m": i64::MIN})];
        let back =
            record_batch_to_values(&values_to_record_batch_inferred(&recs).unwrap()).unwrap();
        assert_eq!(back[0]["n"], json!(9007199254740993i64));
        assert_eq!(back[0]["m"], json!(i64::MIN));
    }

    /// No exact type fits a field spanning negatives and above-i64::MAX, so it
    /// must fail loudly rather than approximate.
    #[test]
    fn unrepresentable_mix_is_refused() {
        let recs = vec![json!({"v": -1}), json!({"v": u64::MAX})];
        let err = match values_to_record_batch_inferred(&recs) {
            Err(e) => e.to_string(),
            Ok(b) => panic!("must refuse; got {:?}", record_batch_to_values(&b).unwrap()),
        };
        assert!(err.contains("\"v\""), "{err}");
        assert!(err.contains("cast"), "points at the workaround: {err}");
    }

    /// A wide integer inside a list is not re-typed by this pass, so it is
    /// refused rather than silently written as a float.
    #[test]
    fn wide_integer_inside_a_list_is_refused() {
        let recs = vec![json!({"ids": [1, u64::MAX]})];
        let err = match values_to_record_batch_inferred(&recs) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("must refuse a wide integer inside a list"),
        };
        assert!(err.contains("\"ids\""), "{err}");
        assert!(err.contains("list"), "{err}");
    }
}

#[cfg(test)]
mod fidelity_rendering_tests {
    use super::*;
    use arrow::array::{
        BinaryArray, BinaryViewArray, FixedSizeBinaryArray, LargeBinaryArray,
        Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray,
    };
    use arrow::datatypes::TimeUnit;
    use serde_json::json;

    fn one_column(name: &str, array: arrow::array::ArrayRef) -> Vec<Value> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            name,
            array.data_type().clone(),
            true,
        )]));
        record_batch_to_values(&RecordBatch::try_new(schema, vec![array]).unwrap()).unwrap()
    }

    #[test]
    fn binary_columns_render_as_base64() {
        let bytes: &[u8] = &[0, 1, 2, 255];
        for array in [
            Arc::new(BinaryArray::from(vec![Some(bytes), None])) as arrow::array::ArrayRef,
            Arc::new(LargeBinaryArray::from(vec![Some(bytes), None])),
            Arc::new(BinaryViewArray::from(vec![Some(bytes), None])),
            Arc::new(
                FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    vec![Some(bytes), None].into_iter(),
                    4,
                )
                .unwrap(),
            ),
        ] {
            let rows = one_column("b", array);
            assert_eq!(rows[0]["b"], json!("AAEC/w=="));
            assert_eq!(rows[1]["b"], json!(null));
        }
    }

    #[test]
    fn timestamps_keep_their_unit_and_zone() {
        let micros = 1_758_198_896_123_000i64;
        let rows = one_column(
            "t",
            Arc::new(TimestampMicrosecondArray::from(vec![Some(micros), None])),
        );
        assert_eq!(rows[0]["t"], json!("2025-09-18T12:34:56.123000"));
        assert_eq!(rows[1]["t"], json!(null));
        let rows = one_column(
            "t",
            Arc::new(TimestampMicrosecondArray::from(vec![micros]).with_timezone("+05:30")),
        );
        assert_eq!(rows[0]["t"], json!("2025-09-18T18:04:56.123000+05:30"));
        let rows = one_column(
            "t",
            Arc::new(TimestampMillisecondArray::from(vec![1_500]).with_timezone("+00:00")),
        );
        assert_eq!(rows[0]["t"], json!("1970-01-01T00:00:01.500Z"));
        let rows = one_column("t", Arc::new(TimestampSecondArray::from(vec![-1])));
        assert_eq!(rows[0]["t"], json!("1969-12-31T23:59:59"));
        let rows = one_column("t", Arc::new(TimestampNanosecondArray::from(vec![1])));
        assert_eq!(rows[0]["t"], json!("1970-01-01T00:00:00.000000001"));
        let rows = one_column("t", Arc::new(TimestampSecondArray::from(vec![i64::MAX])));
        assert_eq!(
            rows[0]["t"],
            json!(i64::MAX),
            "out of range keeps the raw value"
        );
    }

    #[test]
    fn an_unparseable_zone_falls_back_to_the_default_encoder() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "t",
            DataType::Timestamp(TimeUnit::Second, Some("Not/AZone".into())),
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(
                TimestampSecondArray::from(vec![0]).with_timezone("Not/AZone"),
            )],
        )
        .unwrap();
        assert!(record_batch_to_values(&batch).is_err());
    }

    #[test]
    fn times_keep_their_unit() {
        let rows = one_column("t", Arc::new(Time32SecondArray::from(vec![3661])));
        assert_eq!(rows[0]["t"], json!("01:01:01"));
        let rows = one_column("t", Arc::new(Time32MillisecondArray::from(vec![1_500])));
        assert_eq!(rows[0]["t"], json!("00:00:01.500"));
        let rows = one_column("t", Arc::new(Time64MicrosecondArray::from(vec![1])));
        assert_eq!(rows[0]["t"], json!("00:00:00.000001"));
        let rows = one_column("t", Arc::new(Time64NanosecondArray::from(vec![7, -1])));
        assert_eq!(rows[0]["t"], json!("00:00:00.000000007"));
        assert_eq!(rows[1]["t"], json!(-1), "out of range keeps the raw value");
    }
}

#[cfg(test)]
mod binary_round_trip_tests {
    use super::*;
    use arrow::datatypes::Fields;
    use serde_json::json;

    #[test]
    fn base64_binary_round_trips_through_a_batch() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Binary, true),
            Field::new("f", DataType::FixedSizeBinary(2), true),
            Field::new(
                "s",
                DataType::Struct(Fields::from(vec![Field::new(
                    "x",
                    DataType::LargeBinary,
                    true,
                )])),
                true,
            ),
            Field::new(
                "l",
                DataType::List(Arc::new(Field::new("item", DataType::Binary, true))),
                true,
            ),
            Field::new("n", DataType::Int64, true),
        ]));
        let rows = vec![
            json!({"b": "AAEC/w==", "f": "AP8=", "s": {"x": "aGk="}, "l": ["AQ==", null], "n": 1}),
            json!({"b": null, "f": null, "s": null, "l": null, "n": null}),
            json!("not an object"),
        ];
        let batch = values_to_record_batch(&rows[..2], schema.clone()).unwrap();
        assert_eq!(record_batch_to_values(&batch).unwrap(), rows[..2].to_vec());
        assert!(
            binary_values_for_arrow_json(&rows, &schema)
                .unwrap()
                .is_some()
        );
        let err = values_to_record_batch(&[json!({"b": "zz!"})], schema).unwrap_err();
        assert!(err.to_string().contains("not base64"), "{err}");
        let plain = Schema::new(vec![Field::new("n", DataType::Int64, true)]);
        assert!(
            binary_values_for_arrow_json(&rows, &plain)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn uuid_text_binds_to_a_sixteen_byte_fixed_column() {
        use base64::Engine as _;
        let schema = Arc::new(Schema::new(vec![
            Field::new("u", DataType::FixedSizeBinary(16), true),
            Field::new("f", DataType::FixedSizeBinary(4), true),
        ]));
        let bytes: Vec<u8> = (0u8..16).collect();
        let b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
        let rows = vec![
            json!({"u": "00010203-0405-0607-0809-0A0B0C0D0E0F"}),
            json!({"u": "000102030405060708090a0b0c0d0e0f"}),
            json!({"u": b64, "f": "AAECAw=="}),
        ];
        let batch = values_to_record_batch(&rows, schema.clone()).unwrap();
        let back = record_batch_to_values(&batch).unwrap();
        for row in &back {
            assert_eq!(row["u"], json!(b64));
        }
        assert_eq!(back[2]["f"], json!("AAECAw=="));
        let err = values_to_record_batch(
            &[json!({"u": "not-a-uuid-and-not-base64!"})],
            schema.clone(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("not base64"), "{err}");
        let err = values_to_record_batch(
            &[json!({"f": "00010203-0405-0607-0809-0A0B0C0D0E0F"})],
            schema,
        )
        .unwrap_err();
        assert!(err.to_string().contains("not base64"), "{err}");
    }
}

#[cfg(test)]
mod perf_1100_tests {
    use super::*;
    use serde_json::json;
    use std::cell::Cell;

    fn schema(fields: Vec<Field>) -> SchemaRef {
        Arc::new(Schema::new(fields))
    }

    #[test]
    fn inference_reads_records_without_changing_the_schema() {
        let records = vec![
            json!({"id": 1, "name": "a", "tags": ["x"], "nested": {"k": 1.5}, "big": 18446744073709551615u64}),
            json!({"id": 2, "name": null, "tags": [], "nested": {"k": 2}, "big": 7, "extra": true}),
        ];
        let cloned = arrow_json::reader::infer_json_schema_from_iterator(
            records
                .iter()
                .map(|v| Ok::<_, arrow::error::ArrowError>(v.clone())),
        )
        .unwrap();
        let expected = refine_wide_integers(&cloned, &records).unwrap();
        assert_eq!(*infer_arrow_schema(&records).unwrap(), expected);
        assert_eq!(
            expected.field_with_name("big").unwrap().data_type(),
            &DataType::UInt64
        );
    }

    #[test]
    fn wide_integers_are_refined_or_refused_as_before() {
        let ok = vec![
            json!({"a": 18446744073709551615u64, "s": {"b": 9223372036854775808u64}, "f": 1.5}),
        ];
        let got = infer_arrow_schema(&ok).unwrap();
        assert_eq!(
            got.field_with_name("a").unwrap().data_type(),
            &DataType::UInt64
        );
        assert_eq!(
            got.field_with_name("f").unwrap().data_type(),
            &DataType::Float64
        );
        let child = match got.field_with_name("s").unwrap().data_type() {
            DataType::Struct(children) => Some(children[0].data_type().clone()),
            _ => None,
        };
        assert_eq!(child, Some(DataType::UInt64));

        let mixed = vec![json!({"a": 18446744073709551615u64}), json!({"a": -1})];
        let e = infer_arrow_schema(&mixed).unwrap_err().to_string();
        assert!(
            e.contains("field \"a\" mixes an integer above i64::MAX"),
            "{e}"
        );

        let listed = vec![json!({"l": [18446744073709551615u64]}), json!({"l": [1]})];
        let e = infer_arrow_schema(&listed).unwrap_err().to_string();
        assert!(
            e.contains("field \"l\" contains an integer above i64::MAX inside a list"),
            "{e}"
        );
    }

    #[test]
    fn hex_matches_the_formatted_rendering() {
        let bytes: Vec<u8> = (0..=255).collect();
        let old: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(hex_lower(&bytes), old);
        assert_eq!(hex_lower(&[]), "");
    }

    #[test]
    fn error_paths_name_the_nested_field() {
        let inner = Field::new("n", DataType::Int64, true);
        let item = Field::new("item", DataType::Struct(vec![inner].into()), true);
        let s = schema(vec![Field::new(
            "outer",
            DataType::Struct(vec![Field::new("list", DataType::List(Arc::new(item)), true)].into()),
            true,
        )]);
        let e = check_integral(&[json!({"outer": {"list": [{"n": 1}, {"n": 2.5}]}})], &s)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("field 'outer.list[].n': 2.5 is not a whole number"),
            "{e}"
        );
        check_integral(&[json!({"outer": {"list": [{"n": 1}, {"n": 2.0}]}})], &s).unwrap();

        let bin = Field::new("item", DataType::Binary, true);
        let s = schema(vec![Field::new(
            "outer",
            DataType::Struct(vec![Field::new("blobs", DataType::List(Arc::new(bin)), true)].into()),
            true,
        )]);
        let e = binary_values_for_arrow_json(&[json!({"outer": {"blobs": ["AQI=", "!"]}})], &s)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("field 'outer.blobs' holds a string of 1 bytes, which is not base64"),
            "{e}"
        );
        let out = binary_values_for_arrow_json(&[json!({"outer": {"blobs": ["AQL/"]}})], &s)
            .unwrap()
            .unwrap();
        assert_eq!(out, vec![json!({"outer": {"blobs": ["0102ff"]}})]);
    }

    #[test]
    fn a_page_that_converts_whole_is_converted_once() {
        let s = schema(vec![Field::new("n", DataType::Int64, true)]);
        let records = vec![json!({"n": 1}), json!({"n": 2}), json!({"n": 3})];
        let calls = Cell::new(0);
        let got = convert_page_or_rows(&records, |rows| {
            calls.set(calls.get() + 1);
            values_to_record_batch(rows, s.clone())
        })
        .unwrap();
        assert_eq!(calls.get(), 1);
        assert!(got.failed.is_empty());
        assert_eq!(
            got.batch.unwrap(),
            values_to_record_batch(&records, s.clone()).unwrap()
        );
    }

    #[test]
    fn a_failing_page_reports_its_rows_and_keeps_the_rest() {
        let s = schema(vec![Field::new("n", DataType::Int64, true)]);
        let records = vec![
            json!({"n": 1}),
            json!({"n": 1.5}),
            json!({"n": 3}),
            json!({"n": "x"}),
        ];
        let got =
            convert_page_or_rows(&records, |rows| values_to_record_batch(rows, s.clone())).unwrap();
        let failed: Vec<(usize, String)> = got
            .failed
            .iter()
            .map(|(i, e)| (*i, e.to_string()))
            .collect();
        let old: Vec<(usize, String)> = records
            .iter()
            .enumerate()
            .filter_map(|(i, r)| {
                values_to_record_batch(std::slice::from_ref(r), s.clone())
                    .err()
                    .map(|e| (i, e.to_string()))
            })
            .collect();
        assert_eq!(failed, old);
        assert_eq!(failed.iter().map(|(i, _)| *i).collect::<Vec<_>>(), [1, 3]);
        assert_eq!(
            got.batch.unwrap(),
            values_to_record_batch(&[json!({"n": 1}), json!({"n": 3})], s.clone()).unwrap()
        );
    }

    #[test]
    fn no_good_row_means_no_batch_and_a_final_failure_is_returned() {
        let s = schema(vec![Field::new("n", DataType::Int64, true)]);
        let none = convert_page_or_rows(&[json!({"n": 0.5})], |rows| {
            values_to_record_batch(rows, s.clone())
        })
        .unwrap();
        assert!(none.batch.is_none());
        assert_eq!(none.failed.len(), 1);

        let empty = convert_page_or_rows::<FaucetError>(&[], |_| panic!("not called")).unwrap();
        assert!(empty.batch.is_none() && empty.failed.is_empty());

        let records = vec![json!({"n": 1}), json!({"n": 2})];
        let e = convert_page_or_rows(&records, |rows| {
            if rows.len() > 1 {
                Err("too large".to_string())
            } else {
                values_to_record_batch(rows, s.clone()).map_err(|e| e.to_string())
            }
        })
        .unwrap_err();
        assert_eq!(e, "too large");
    }

    /// The per-row loop `convert_page_or_rows` replaced: the oracle.
    fn failed_rows_one_by_one(
        records: &[Value],
        convert: impl Fn(&[Value]) -> Result<RecordBatch, String>,
    ) -> Vec<usize> {
        records
            .iter()
            .enumerate()
            .filter(|(_, r)| convert(std::slice::from_ref(r)).is_err())
            .map(|(i, _)| i)
            .collect()
    }

    #[test]
    fn bisecting_finds_exactly_the_rows_a_per_row_loop_finds() {
        let s = schema(vec![Field::new("n", DataType::Int64, true)]);
        let convert =
            |rows: &[Value]| values_to_record_batch(rows, s.clone()).map_err(|e| e.to_string());
        // Bad rows (a fractional number for an integer column) at assorted
        // places: none next to each other, adjacent, first, last, all.
        let layouts: [&[usize]; 7] = [
            &[0],
            &[9],
            &[4],
            &[1, 2],
            &[0, 9],
            &[3, 5, 6, 8],
            &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
        ];
        for bad in layouts {
            let records: Vec<Value> = (0..10)
                .map(|i| {
                    if bad.contains(&i) {
                        json!({"n": 0.5})
                    } else {
                        json!({"n": i})
                    }
                })
                .collect();
            let got = convert_page_or_rows(&records, convert).unwrap();
            let failed: Vec<usize> = got.failed.iter().map(|(i, _)| *i).collect();
            assert_eq!(failed, failed_rows_one_by_one(&records, convert), "{bad:?}");
            let kept = records.len() - bad.len();
            assert_eq!(got.batch.map_or(0, |b| b.num_rows()), kept, "{bad:?}");
        }
    }

    #[test]
    fn one_bad_row_in_a_large_page_costs_about_two_log_n_conversions() {
        let s = schema(vec![Field::new("n", DataType::Int64, true)]);
        let mut records: Vec<Value> = (0..10_000).map(|i| json!({"n": i})).collect();
        records[7_321] = json!({"n": 0.5});
        let calls = Cell::new(0usize);
        let got = convert_page_or_rows(&records, |rows| {
            calls.set(calls.get() + 1);
            values_to_record_batch(rows, s.clone()).map_err(|e| e.to_string())
        })
        .unwrap();
        assert_eq!(got.failed.len(), 1);
        assert_eq!(got.failed[0].0, 7_321);
        assert_eq!(got.batch.unwrap().num_rows(), 9_999);
        // Bisection down to 16 rows (about 2 conversions a level), then one
        // conversion per row of that last range.
        assert!(
            calls.get() <= 2 * 10 + 16 + 2,
            "{} conversions",
            calls.get()
        );
    }

    #[test]
    fn scattered_failures_match_the_per_row_outcome_without_bisecting_blindly() {
        let s = schema(vec![Field::new("n", DataType::Int64, true)]);
        let records: Vec<Value> = (0..2_000)
            .map(|i| {
                if i % 7 == 3 || i % 97 == 0 {
                    json!({"n": "x"})
                } else {
                    json!({"n": i})
                }
            })
            .collect();
        let calls = Cell::new(0usize);
        let convert = |rows: &[Value]| {
            calls.set(calls.get() + 1);
            values_to_record_batch(rows, s.clone()).map_err(|e| e.to_string())
        };
        let got = convert_page_or_rows(&records, convert).unwrap();
        let failed: Vec<usize> = got.failed.iter().map(|(i, _)| *i).collect();
        calls.set(0);
        let expected = failed_rows_one_by_one(&records, convert);
        assert_eq!(failed, expected);
        assert_eq!(
            got.batch.map_or(0, |b| b.num_rows()),
            records.len() - expected.len()
        );
        // Dense failures fall back to one conversion per row: about n, not n
        // times the bisection depth.
        let per_row = calls.get();
        calls.set(0);
        let _ = convert_page_or_rows(&records, convert).unwrap();
        assert!(calls.get() <= 2 * per_row, "{} conversions", calls.get());
    }

    #[test]
    fn binary_values_cow_borrows_what_it_need_not_rewrite() {
        let s = schema(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("b", DataType::Binary, true),
        ]);
        let records = vec![
            json!({"id": 1}),
            json!({"id": 2, "b": "AQI="}),
            json!({"id": 3, "b": null}),
        ];
        let cows = binary_values_cow(&records, &s).unwrap().unwrap();
        assert!(matches!(cows[0], std::borrow::Cow::Borrowed(_)));
        assert_eq!(*cows[1], json!({"id": 2, "b": "0102"}));
        assert!(matches!(cows[1], std::borrow::Cow::Owned(_)));
        assert!(matches!(cows[2], std::borrow::Cow::Borrowed(_)));
        // The owned form the public function returns is the same page.
        let owned = binary_values_for_arrow_json(&records, &s).unwrap().unwrap();
        assert_eq!(
            owned,
            cows.iter().map(|c| c.as_ref().clone()).collect::<Vec<_>>()
        );
        // No binary column: nothing to rewrite.
        let plain = schema(vec![Field::new("id", DataType::Int64, true)]);
        assert!(binary_values_cow(&records, &plain).unwrap().is_none());
    }

    #[test]
    fn the_json_hop_reads_back_the_batch() {
        let records = vec![json!({"a": 1, "b": "x"}), json!({"a": null, "b": "y"})];
        let batch = values_to_record_batch_inferred(&records).unwrap();
        assert_eq!(record_batch_to_values(&batch).unwrap(), records);
    }
}

#[cfg(test)]
mod scalar_route_tests {
    use super::{ScalarReadPage, ScalarRoute, route_scalar_pages};
    use crate::{CancellationToken, FaucetError, StreamPage};
    use futures::{StreamExt, stream};
    use serde_json::json;

    #[tokio::test]
    async fn cancelling_selection_never_polls_the_source() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let input = stream::poll_fn(|_| panic!("cancelled source was polled"));
        let ScalarRoute::Rows(mut rows) = route_scalar_pages(Box::pin(input), Some(&cancel)).await
        else {
            panic!("expected an empty row stream");
        };
        assert!(rows.next().await.is_none());
    }

    #[tokio::test]
    async fn startup_errors_are_left_for_the_row_runner() {
        let input = stream::iter([Err(FaucetError::Source("initial read failed".into()))]);
        let ScalarRoute::Rows(mut rows) = route_scalar_pages(Box::pin(input), None).await else {
            panic!("expected the row runner");
        };
        assert!(
            matches!(rows.next().await, Some(Err(FaucetError::Source(message))) if message == "initial read failed")
        );
        assert!(rows.next().await.is_none());
    }

    #[tokio::test]
    async fn negotiated_stream_refuses_changes_to_its_representation() {
        use super::{ColumnarPage, values_to_record_batch_inferred};

        let rows = || {
            ScalarReadPage::Rows(StreamPage {
                records: vec![json!({"id": 7})],
                bookmark: None,
            })
        };
        let batch = || {
            ScalarReadPage::Batch(ColumnarPage::new(
                values_to_record_batch_inferred(&[json!({"id": 7})]).unwrap(),
                None,
            ))
        };

        let input = stream::iter([Ok(rows()), Ok(batch())]);
        let ScalarRoute::Rows(mut pages) = route_scalar_pages(Box::pin(input), None).await else {
            panic!("expected rows");
        };
        assert!(pages.next().await.unwrap().is_ok());
        assert!(matches!(
            pages.next().await,
            Some(Err(FaucetError::Source(_)))
        ));
    }

    #[tokio::test]
    async fn pass_through_demoted_rows_after_batch() {
        use super::{ColumnarPage, values_to_record_batch_inferred};

        let rows = || {
            ScalarReadPage::Rows(StreamPage {
                records: vec![json!({"id": 7})],
                bookmark: None,
            })
        };
        let batch = || {
            ScalarReadPage::Batch(ColumnarPage::new(
                values_to_record_batch_inferred(&[json!({"id": 7})]).unwrap(),
                None,
            ))
        };
        // A rows page after a batch is the demotion and passes through; a
        // batch after that rows page is refused.
        let input = stream::iter([Ok(batch()), Ok(rows()), Ok(batch())]);
        let ScalarRoute::Batches(mut pages) = route_scalar_pages(Box::pin(input), None).await
        else {
            panic!("expected batches");
        };
        assert!(matches!(
            pages.next().await,
            Some(Ok(ScalarReadPage::Batch(_)))
        ));
        assert!(matches!(
            pages.next().await,
            Some(Ok(ScalarReadPage::Rows(_)))
        ));
        assert!(matches!(
            pages.next().await,
            Some(Err(FaucetError::Source(_)))
        ));
    }
}
