//! Parquet output through the Arrow writer.
//!
//! The schema comes from the first page (every field nullable). A later page
//! that adds a column widens it: the row groups written so far are rewritten
//! under the wider schema, with the new column null. A field that changes type
//! is an error naming the field.

use super::encode::{Ctx, Failure, create_scratch, remove_fetched};
use super::layout::{BODY_ROLE, OLD_ROLE, io_err, tmp_path};
use super::options::{ParquetCodec, ParquetField, ParquetOptions, ParquetType};
use arrow::array::{RecordBatch, new_null_array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use faucet_core::{Compression as OuterCompression, FaucetError};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, GzipLevel, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

/// Parquet state of one output file.
pub(crate) struct ParquetState {
    schema: Option<SchemaRef>,
    writer: Option<ArrowWriter<File>>,
    /// Integer columns written so far that hold a value `Float64` cannot
    /// represent exactly, so widening them would round rows already written.
    inexact_ints: std::collections::HashSet<String>,
}

/// The largest integer magnitude a `Float64` holds exactly.
const F64_EXACT: u64 = 1 << 53;

fn inexact_as_f64(array: &dyn arrow::array::Array) -> bool {
    use arrow::array::AsArray;
    use arrow::datatypes::{Int64Type, UInt64Type};
    match array.data_type() {
        DataType::Int64 => array
            .as_primitive::<Int64Type>()
            .iter()
            .flatten()
            .any(|v| v.unsigned_abs() > F64_EXACT),
        DataType::UInt64 => array
            .as_primitive::<UInt64Type>()
            .iter()
            .flatten()
            .any(|v| v > F64_EXACT),
        _ => false,
    }
}

fn float_precision(target: &DataType) -> Option<u32> {
    match target {
        DataType::Float16 => Some(11),
        DataType::Float32 => Some(f32::MANTISSA_DIGITS),
        DataType::Float64 => Some(f64::MANTISSA_DIGITS),
        _ => None,
    }
}

fn inexact_integer(magnitude: u64, precision: u32) -> bool {
    u64::BITS - magnitude.leading_zeros() > precision + magnitude.trailing_zeros()
}

fn inexact_integer_array(array: &dyn arrow::array::Array, precision: u32) -> bool {
    use arrow::array::AsArray;
    use arrow::datatypes::{Int16Type, Int32Type, Int64Type, UInt16Type, UInt32Type, UInt64Type};

    macro_rules! inexact {
        ($ty:ty, $magnitude:expr) => {
            array
                .as_primitive::<$ty>()
                .iter()
                .flatten()
                .any(|v| inexact_integer(u64::from(($magnitude)(v)), precision))
        };
    }

    match array.data_type() {
        DataType::Int16 => inexact!(Int16Type, i16::unsigned_abs),
        DataType::Int32 => inexact!(Int32Type, i32::unsigned_abs),
        DataType::Int64 => inexact!(Int64Type, i64::unsigned_abs),
        DataType::UInt16 => inexact!(UInt16Type, std::convert::identity),
        DataType::UInt32 => inexact!(UInt32Type, std::convert::identity),
        DataType::UInt64 => inexact!(UInt64Type, std::convert::identity),
        _ => false,
    }
}

fn float_rounding_err(column: &str, target: &DataType) -> FaucetError {
    FaucetError::Sink(format!(
        "parquet: column '{column}' holds an integer that {target} cannot represent exactly"
    ))
}

fn decimal_has_fraction<D>(array: &dyn arrow::array::Array, scale: i8, ten: D::Native) -> bool
where
    D: arrow::datatypes::DecimalType,
{
    use arrow::array::AsArray;
    use arrow::datatypes::ArrowNativeTypeOp;
    if scale <= 0 {
        return false;
    }
    let values = array.as_primitive::<D>();
    let unit = ten.pow_checked(scale as u32).ok();
    values.iter().flatten().any(|value| {
        value != D::Native::ZERO
            && unit.is_none_or(|unit| {
                value
                    .mod_checked(unit)
                    .is_ok_and(|remainder| remainder != D::Native::ZERO)
            })
    })
}

fn has_fraction(array: &dyn arrow::array::Array) -> bool {
    use arrow::array::AsArray;
    use arrow::datatypes::{
        Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, Float16Type, Float32Type,
        Float64Type, i256,
    };
    match array.data_type() {
        DataType::Float16 => array
            .as_primitive::<Float16Type>()
            .iter()
            .flatten()
            .map(|v| v.to_f32())
            .any(|v| v.is_finite() && v.fract() != 0.0),
        DataType::Float64 => array
            .as_primitive::<Float64Type>()
            .iter()
            .flatten()
            .any(|v| v.is_finite() && v.fract() != 0.0),
        DataType::Float32 => array
            .as_primitive::<Float32Type>()
            .iter()
            .flatten()
            .any(|v| v.is_finite() && v.fract() != 0.0),
        DataType::Decimal32(_, scale) => decimal_has_fraction::<Decimal32Type>(array, *scale, 10),
        DataType::Decimal64(_, scale) => decimal_has_fraction::<Decimal64Type>(array, *scale, 10),
        DataType::Decimal128(_, scale) => decimal_has_fraction::<Decimal128Type>(array, *scale, 10),
        DataType::Decimal256(_, scale) => {
            decimal_has_fraction::<Decimal256Type>(array, *scale, i256::from_i128(10))
        }
        _ => false,
    }
}

fn scalar_input(
    array: &arrow::array::ArrayRef,
) -> Result<arrow::array::ArrayRef, arrow::error::ArrowError> {
    use arrow::array::{Array, AsArray, UInt64Array};
    let unwrapped = match array.data_type() {
        DataType::Dictionary(..) => {
            let dictionary = array.as_any_dictionary();
            arrow::compute::take(dictionary.values(), dictionary.keys(), None)?
        }
        DataType::RunEndEncoded(_, values) => arrow::compute::cast(array, values.data_type())?,
        DataType::FixedSizeList(_, 1) => {
            let list = array.as_fixed_size_list();
            let indices = UInt64Array::from_iter(
                (0..list.len()).map(|i| list.is_valid(i).then_some(i as u64)),
            );
            arrow::compute::take(list.values(), &indices, None)?
        }
        DataType::Union(..) => {
            let union = array.as_union();
            let Some(&id) = union.type_ids().first() else {
                return Ok(array.clone());
            };
            if union.type_ids().iter().any(|&tag| tag != id) {
                return Err(arrow::error::ArrowError::CastError(
                    "cannot convert mixed Arrow union tags into one scalar column".into(),
                ));
            }
            arrow::compute::union_extract_by_id(union, id)?
        }
        _ => return Ok(array.clone()),
    };
    scalar_input(&unwrapped)
}

fn fraction_err(column: &str, target: &DataType) -> FaucetError {
    FaucetError::Sink(format!(
        "parquet: column '{column}' holds a number that is not whole, but the column is \
         {target}; storing it would drop the fraction — declare the column as a float or a \
         decimal, or round it with a transform"
    ))
}

fn rounding_err(column: &str) -> FaucetError {
    FaucetError::Sink(format!(
        "parquet: column '{column}' holds whole numbers beyond 2^53 and a fraction; storing it \
         as a float would round those integers — cast it to one type (a `cast` transform to \
         string or number) or roll to a new file"
    ))
}

impl ParquetState {
    pub fn new() -> Self {
        Self {
            schema: None,
            writer: None,
            inexact_ints: std::collections::HashSet::new(),
        }
    }

    /// Encode `records` against the file's schema, widened by whatever new
    /// fields they carry.
    pub fn batch_for(
        &self,
        opts: &ParquetOptions,
        records: &[Value],
    ) -> Result<RecordBatch, FaucetError> {
        if let Some(fields) = &opts.schema {
            let schema = explicit_schema(fields);
            reject_unknown(
                &schema,
                records
                    .iter()
                    .filter_map(Value::as_object)
                    .flat_map(|m| m.keys()),
            )?;
            for field in schema.fields() {
                if let Some(precision) = float_precision(field.data_type())
                    && records.iter().any(|record| {
                        record.get(field.name()).is_some_and(|value| {
                            value
                                .as_i64()
                                .map(i64::unsigned_abs)
                                .or_else(|| value.as_u64())
                                .is_some_and(|magnitude| inexact_integer(magnitude, precision))
                        })
                    })
                {
                    return Err(float_rounding_err(field.name(), field.data_type()));
                }
            }
            return faucet_core::columnar::values_to_record_batch(records, schema).map_err(|e| {
                FaucetError::Sink(format!(
                    "parquet: a record does not fit `parquet.schema`: {e}"
                ))
            });
        }
        let inferred = faucet_core::columnar::infer_arrow_schema(records)?;
        let schema = match &self.schema {
            Some(current) => merge(current, &inferred)?,
            None => nullable(&inferred),
        };
        // Every column landing as a float is checked, not only those this
        // page inferred as integers: one page holding a big whole number and
        // a fraction infers `Float64` itself.
        for field in inferred.fields() {
            let to_float = schema
                .field_with_name(field.name())
                .is_ok_and(|f| f.data_type() == &DataType::Float64);
            if to_float {
                let inexact = records.iter().any(|r| {
                    r.get(field.name()).is_some_and(|v| {
                        v.as_i64().map_or_else(
                            || v.as_u64().is_some_and(|u| u > F64_EXACT),
                            |i| i.unsigned_abs() > F64_EXACT,
                        )
                    })
                });
                if inexact {
                    return Err(rounding_err(field.name()));
                }
            }
        }
        faucet_core::columnar::values_to_record_batch(records, schema)
    }

    /// Whether a writer is open (the file has rows not yet closed).
    pub fn is_open(&self) -> bool {
        self.writer.is_some()
    }

    /// Append `batch`. When the file's schema must widen, or the file was
    /// published and is being continued from the local copy at `existing`,
    /// the rows already written are copied into a new writer first. A batch
    /// that does not fit the schema is refused before anything is written.
    pub fn write(
        &mut self,
        ctx: &Ctx<'_>,
        label: &str,
        tmp: &Path,
        existing: Option<&Path>,
        batch: &RecordBatch,
    ) -> Result<(), Failure> {
        let target = match (&ctx.parquet.schema, &self.schema) {
            (Some(fields), _) => {
                let schema = explicit_schema(fields);
                reject_unknown(&schema, batch.schema().fields().iter().map(|f| f.name()))
                    .map_err(Failure::Clean)?;
                schema
            }
            (None, Some(current)) => merge(current, batch.schema_ref()).map_err(Failure::Clean)?,
            (None, None) => nullable(batch.schema_ref()),
        };
        if let Some(current) = &self.schema {
            for f in target.fields() {
                let was_int = current
                    .field_with_name(f.name())
                    .is_ok_and(|c| c.data_type().is_integer());
                if was_int && f.data_type().is_floating() && self.inexact_ints.contains(f.name()) {
                    return Err(Failure::Clean(rounding_err(f.name())));
                }
            }
        }
        let batch = project(batch, &target).map_err(Failure::Clean)?;
        let widened = self
            .schema
            .as_ref()
            .is_some_and(|s| s.fields() != target.fields());
        if self.writer.is_none() || widened {
            self.reopen(ctx, label, tmp, existing, &target)
                .map_err(Failure::Dirty)?;
        }
        self.writer
            .as_mut()
            .expect("writer opened above")
            .write(&batch)
            .map_err(|e| Failure::Dirty(pq_err(tmp, e)))?;
        for (f, column) in batch.schema().fields().iter().zip(batch.columns()) {
            if inexact_as_f64(column.as_ref()) {
                self.inexact_ints.insert(f.name().clone());
            }
        }
        Ok(())
    }

    /// Open a writer for `target` at `tmp`, carrying over the rows of the
    /// open writer or of the stored file at `existing`.
    fn reopen(
        &mut self,
        ctx: &Ctx<'_>,
        label: &str,
        tmp: &Path,
        existing: Option<&Path>,
        target: &SchemaRef,
    ) -> Result<(), FaucetError> {
        let old = tmp_path(tmp, OLD_ROLE);
        let result = (|| -> Result<ArrowWriter<File>, FaucetError> {
            let open = self.writer.take();
            if let Some(writer) = open {
                writer.close().map_err(|e| pq_err(tmp, e))?;
                std::fs::rename(tmp, &old).map_err(|e| io_err("renaming", tmp, e))?;
                let mut writer = open_writer(tmp, target, ctx)?;
                let file = File::open(&old).map_err(|e| io_err("opening", &old, e))?;
                copy_into(&old, file, target, &mut writer)?;
                return Ok(writer);
            }
            let mut writer = open_writer(tmp, target, ctx)?;
            if let Some(path) = existing {
                copy_stored(ctx, label, tmp, path, target, &mut writer)?;
            }
            Ok(writer)
        })();
        if let Some(path) = existing {
            remove_fetched(path);
        }
        let _ = std::fs::remove_file(&old);
        self.writer = Some(result?);
        self.schema = Some(target.clone());
        Ok(())
    }

    /// Finish the file at `tmp`. `false` when nothing is open.
    pub fn close(&mut self, tmp: &Path) -> Result<bool, FaucetError> {
        let Some(writer) = self.writer.take() else {
            return Ok(false);
        };
        writer.into_inner().map_err(|e| pq_err(tmp, e))?;
        Ok(true)
    }

    /// Drop the writer without finishing the file.
    pub fn abandon(&mut self) {
        self.writer.take();
    }
}

fn open_writer(
    tmp: &Path,
    schema: &SchemaRef,
    ctx: &Ctx<'_>,
) -> Result<ArrowWriter<File>, FaucetError> {
    let compression = match ctx.parquet_codec {
        ParquetCodec::None => Compression::UNCOMPRESSED,
        ParquetCodec::Snappy => Compression::SNAPPY,
        ParquetCodec::Gzip => Compression::GZIP(GzipLevel::default()),
        ParquetCodec::Zstd => Compression::ZSTD(ZstdLevel::default()),
        ParquetCodec::Lz4 => Compression::LZ4_RAW,
    };
    let props = WriterProperties::builder()
        .set_compression(compression)
        .set_max_row_group_row_count(Some(ctx.parquet.row_group_size))
        .build();
    let file = create_scratch(tmp, ctx.private())?;
    ArrowWriter::try_new(file, schema.clone(), Some(props)).map_err(|e| pq_err(tmp, e))
}

fn copy_stored(
    ctx: &Ctx<'_>,
    label: &str,
    tmp: &Path,
    path: &Path,
    schema: &SchemaRef,
    writer: &mut ArrowWriter<File>,
) -> Result<(), FaucetError> {
    if ctx.encrypted() {
        let bytes = ctx.decompress(ctx.read_stored(path, label)?)?;
        return copy_into(path, bytes::Bytes::from(bytes), schema, writer);
    }
    ctx.check_unsealed(path, label)?;
    let file = File::open(path).map_err(|e| io_err("opening", path, e))?;
    if ctx.codec == OuterCompression::None {
        return copy_into(path, file, schema, writer);
    }

    let body = tmp_path(tmp, BODY_ROLE);
    let result = (|| {
        let mut reader = faucet_core::compression::wrap_sync_reader(file, ctx.codec);
        let mut plain = create_scratch(&body, ctx.private())?;
        std::io::copy(&mut reader, &mut plain).map_err(|e| io_err("decompressing", path, e))?;
        drop(plain);
        let file = File::open(&body).map_err(|e| io_err("opening", &body, e))?;
        copy_into(path, file, schema, writer)
    })();
    let _ = std::fs::remove_file(&body);
    result
}

/// Copy every row of the Parquet file at `path` into `writer` under `schema`.
fn copy_into<R: parquet::file::reader::ChunkReader + 'static>(
    path: &Path,
    input: R,
    schema: &SchemaRef,
    writer: &mut ArrowWriter<File>,
) -> Result<(), FaucetError> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(input)
        .and_then(|b| b.build())
        .map_err(|e| pq_err(path, e))?;
    for batch in reader {
        let batch = batch.map_err(|e| pq_err(path, e.into()))?;
        writer
            .write(&project(&batch, schema)?)
            .map_err(|e| pq_err(path, e))?;
    }
    Ok(())
}

/// `batch` reshaped to `schema`: columns by name, cast where the type widened,
/// null where the batch lacks the column.
fn project(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, FaucetError> {
    faucet_core::util::check_unique_columns(
        "parquet",
        batch.schema_ref().fields().iter().map(|f| f.name()),
    )
    .map_err(|e| FaucetError::Sink(e.to_string()))?;
    let columns = schema
        .fields()
        .iter()
        .map(|f| match batch.column_by_name(f.name()) {
            Some(c) if c.data_type() == f.data_type() => Ok(c.clone()),
            Some(c) => {
                let convert_err = |e| {
                    FaucetError::Sink(format!(
                        "parquet: column '{}' cannot be converted to {}: {e}",
                        f.name(),
                        f.data_type()
                    ))
                };
                let precision = float_precision(f.data_type());
                let input = if f.data_type().is_integer() || precision.is_some() {
                    scalar_input(c).map_err(convert_err)?
                } else {
                    c.clone()
                };
                if f.data_type().is_integer() && has_fraction(input.as_ref()) {
                    return Err(fraction_err(f.name(), f.data_type()));
                }
                if precision.is_some_and(|p| inexact_integer_array(input.as_ref(), p)) {
                    return Err(float_rounding_err(f.name(), f.data_type()));
                }
                arrow::compute::cast_with_options(
                    &input,
                    f.data_type(),
                    &arrow::compute::CastOptions {
                        safe: false,
                        ..Default::default()
                    },
                )
                .map_err(convert_err)
            }
            None => Ok(new_null_array(f.data_type(), batch.num_rows())),
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(schema.clone(), columns)
        .map_err(|e| FaucetError::Sink(format!("parquet: building a batch: {e}")))
}

/// The type both of two numeric types widen to without refusing a value:
/// any integer with a float, or two floats, is `Float64`; two signed
/// integers the wider one. `Int64` with `UInt64` has no common type.
fn widened_number(a: &DataType, b: &DataType) -> Option<DataType> {
    use DataType::*;
    let signed = |t: &DataType| matches!(t, Int8 | Int16 | Int32 | Int64);
    let unsigned = |t: &DataType| matches!(t, UInt8 | UInt16 | UInt32 | UInt64);
    let float = |t: &DataType| matches!(t, Float16 | Float32 | Float64);
    let int = |t: &DataType| signed(t) || unsigned(t);
    match (a, b) {
        _ if a == b => None,
        (x, y) if (float(x) && (float(y) || int(y))) || (int(x) && float(y)) => Some(Float64),
        (x, y) if signed(x) && signed(y) => Some(Int64),
        _ => None,
    }
}

/// `schema` with each field `other` holds as a different numeric type
/// widened to their common type.
fn unify_numbers(schema: &Schema, other: &Schema) -> Schema {
    Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| {
                let common = other
                    .field_with_name(f.name())
                    .ok()
                    .and_then(|o| widened_number(f.data_type(), o.data_type()));
                match common {
                    Some(dt) => Arc::new(f.as_ref().clone().with_data_type(dt)),
                    None => f.clone(),
                }
            })
            .collect::<Vec<_>>(),
    )
    .with_metadata(schema.metadata().clone())
}

/// `current` widened by `incoming`'s fields. A column that holds whole
/// numbers on one page and fractions on another is widened to `Float64`, and
/// the rows already written are cast to it.
fn merge(current: &SchemaRef, incoming: &Schema) -> Result<SchemaRef, FaucetError> {
    let incoming = nullable(incoming);
    let merged = Schema::try_merge([
        unify_numbers(current, &incoming),
        unify_numbers(&incoming, current),
    ])
    .map_err(|e| {
        FaucetError::Sink(format!(
            "parquet: a field changed type between pages, which one Parquet file cannot \
                 hold — cast it to one type (a `cast` transform) or roll to a new file: {e}"
        ))
    })?;
    Ok(nullable(&merged))
}

/// The Arrow schema an explicit `parquet.schema` declares.
pub(crate) fn explicit_schema(fields: &[ParquetField]) -> SchemaRef {
    use arrow::datatypes::TimeUnit;
    let utc = || Some(Arc::from("UTC"));
    Arc::new(Schema::new(
        fields
            .iter()
            .map(|f| {
                let dt = match f.data_type {
                    ParquetType::Boolean => DataType::Boolean,
                    ParquetType::Int32 => DataType::Int32,
                    ParquetType::Int64 => DataType::Int64,
                    ParquetType::Uint64 => DataType::UInt64,
                    ParquetType::Float32 => DataType::Float32,
                    ParquetType::Float64 => DataType::Float64,
                    ParquetType::String => DataType::Utf8,
                    ParquetType::Date => DataType::Date32,
                    ParquetType::TimestampMs => DataType::Timestamp(TimeUnit::Millisecond, utc()),
                    ParquetType::TimestampUs => DataType::Timestamp(TimeUnit::Microsecond, utc()),
                    ParquetType::TimestampNs => DataType::Timestamp(TimeUnit::Nanosecond, utc()),
                    ParquetType::Decimal { precision, scale } => {
                        DataType::Decimal128(precision, scale)
                    }
                };
                Field::new(&f.name, dt, f.nullable)
            })
            .collect::<Vec<_>>(),
    ))
}

fn reject_unknown<'a>(
    schema: &Schema,
    names: impl Iterator<Item = &'a String>,
) -> Result<(), FaucetError> {
    let mut unknown: Vec<&str> = Vec::new();
    for n in names {
        if schema.field_with_name(n).is_err() && !unknown.contains(&n.as_str()) {
            unknown.push(n);
        }
    }
    if unknown.is_empty() {
        return Ok(());
    }
    Err(FaucetError::Sink(format!(
        "parquet: field(s) not in `parquet.schema`: [{}] — add them to the schema or drop them \
         with a `drop` transform",
        unknown.join(", ")
    )))
}

/// Every field, recursively, made nullable.
fn nullable(schema: &Schema) -> SchemaRef {
    fn field(f: &Field) -> Field {
        let dt = match f.data_type() {
            DataType::Struct(children) => {
                DataType::Struct(children.iter().map(|c| field(c)).collect())
            }
            DataType::List(inner) => DataType::List(Arc::new(field(inner))),
            DataType::LargeList(inner) => DataType::LargeList(Arc::new(field(inner))),
            other => other.clone(),
        };
        Field::new(f.name(), dt, true).with_metadata(f.metadata().clone())
    }
    Arc::new(Schema::new(
        schema.fields().iter().map(|f| field(f)).collect::<Vec<_>>(),
    ))
}

fn pq_err(path: &Path, e: parquet::errors::ParquetError) -> FaucetError {
    FaucetError::Sink(format!("file sink: parquet '{}': {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn merge_widens_and_refuses_type_changes() {
        let a = faucet_core::columnar::infer_arrow_schema(&[json!({"a": 1})]).unwrap();
        let b = faucet_core::columnar::infer_arrow_schema(&[json!({"b": "x"})]).unwrap();
        let m = merge(&nullable(&a), &b).unwrap();
        assert_eq!(m.fields().len(), 2);
        assert!(m.fields().iter().all(|f| f.is_nullable()));
        let c = faucet_core::columnar::infer_arrow_schema(&[json!({"a": "s"})]).unwrap();
        let e = merge(&nullable(&a), &c).unwrap_err();
        assert!(e.to_string().contains("changed type"), "{e}");
    }

    #[test]
    fn a_number_column_widens_to_float_whichever_page_comes_first() {
        let ints = faucet_core::columnar::infer_arrow_schema(&[json!({"amount": 10})]).unwrap();
        let floats = faucet_core::columnar::infer_arrow_schema(&[json!({"amount": 10.5})]).unwrap();
        for (first, then) in [(&ints, &floats), (&floats, &ints)] {
            let m = merge(&nullable(first), then).unwrap();
            assert_eq!(
                m.field_with_name("amount").unwrap().data_type(),
                &DataType::Float64
            );
        }
        assert_eq!(
            widened_number(&DataType::Int32, &DataType::Int64),
            Some(DataType::Int64)
        );
        assert_eq!(widened_number(&DataType::Int64, &DataType::UInt64), None);
        assert_eq!(widened_number(&DataType::Utf8, &DataType::Int64), None);
        assert_eq!(widened_number(&DataType::Int64, &DataType::Int64), None);
        let wide = Arc::new(Schema::new(vec![Field::new(
            "amount",
            DataType::Float64,
            true,
        )]));
        let batch = faucet_core::columnar::values_to_record_batch(
            &[json!({"amount": 7})],
            Arc::new(Schema::new(vec![Field::new(
                "amount",
                DataType::Int64,
                true,
            )])),
        )
        .unwrap();
        let cast = project(&batch, &wide).unwrap();
        assert_eq!(cast.column(0).data_type(), &DataType::Float64);
    }

    #[test]
    fn nullable_recurses_into_structs_and_lists() {
        let s = faucet_core::columnar::infer_arrow_schema(&[
            json!({"o": {"x": 1}, "l": [1, 2], "n": null}),
        ])
        .unwrap();
        let n = nullable(&s);
        let o = n.field_with_name("o").unwrap();
        let DataType::Struct(children) = o.data_type() else {
            panic!("struct")
        };
        assert!(children.iter().all(|c| c.is_nullable()));
        let l = n.field_with_name("l").unwrap();
        let DataType::List(inner) = l.data_type() else {
            panic!("list")
        };
        assert!(inner.is_nullable());
        let large = Schema::new(vec![Field::new(
            "ll",
            DataType::LargeList(Arc::new(Field::new("item", DataType::Int64, false))),
            false,
        )]);
        let DataType::LargeList(inner) = nullable(&large).field(0).data_type().clone() else {
            panic!("large list")
        };
        assert!(inner.is_nullable());
    }

    #[test]
    fn project_casts_fills_and_reports_impossible_casts() {
        let batch =
            faucet_core::columnar::values_to_record_batch_inferred(&[json!({"a": 1})]).unwrap();
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let p = project(&batch, &schema).unwrap();
        assert_eq!(p.num_columns(), 2);
        assert_eq!(p.column(1).null_count(), 1);
        let bad: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "a",
            DataType::Struct(vec![Field::new("x", DataType::Int64, true)].into()),
            true,
        )]));
        let e = project(&batch, &bad).unwrap_err();
        assert!(e.to_string().contains("cannot be converted"), "{e}");
    }

    #[test]
    fn project_refuses_a_value_the_target_type_cannot_hold() {
        let batch = faucet_core::columnar::values_to_record_batch_inferred(&[
            json!({"n": 3_000_000_000_i64, "t": "not a time"}),
        ])
        .unwrap();
        for (field, ty) in [
            ("n", DataType::Int32),
            (
                "t",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None),
            ),
        ] {
            let target: SchemaRef = Arc::new(Schema::new(vec![Field::new(field, ty, true)]));
            let e = project(&batch, &target).unwrap_err();
            assert!(e.to_string().contains(&format!("'{field}'")), "{e}");
        }
    }

    #[test]
    fn project_refuses_to_drop_a_fraction_into_an_integer_column() {
        use arrow::array::{
            AsArray, Decimal32Array, Decimal64Array, Decimal128Array, Decimal256Array,
            Float32Array, Float64Array,
        };
        use arrow::datatypes::i256;
        let dec = |v: i128| {
            Decimal128Array::from(vec![Some(v), None])
                .with_precision_and_scale(10, 2)
                .unwrap()
        };
        let big = |v: i128| {
            Decimal256Array::from(vec![Some(i256::from_i128(v))])
                .with_precision_and_scale(40, 2)
                .unwrap()
        };
        let half = |v: f32| {
            arrow::compute::cast(&Float32Array::from(vec![v]), &DataType::Float16).unwrap()
        };
        let truncated = arrow::compute::cast_with_options(
            &Float64Array::from(vec![3.7]),
            &DataType::Int64,
            &arrow::compute::CastOptions {
                safe: false,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            truncated
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(0),
            3,
            "the cast alone truncates, which is why `project` checks first"
        );
        let cases: Vec<(arrow::array::ArrayRef, bool)> = vec![
            (Arc::new(Float64Array::from(vec![Some(3.7), None])), true),
            (Arc::new(Float64Array::from(vec![Some(3.0), None])), false),
            (Arc::new(Float32Array::from(vec![1.5f32])), true),
            (Arc::new(Float32Array::from(vec![2.0f32])), false),
            (half(0.5), true),
            (half(4.0), false),
            (
                Arc::new(
                    Decimal32Array::from(vec![375])
                        .with_precision_and_scale(6, 2)
                        .unwrap(),
                ),
                true,
            ),
            (
                Arc::new(
                    Decimal32Array::from(vec![37])
                        .with_precision_and_scale(6, -2)
                        .unwrap(),
                ),
                false,
            ),
            (
                Arc::new(
                    Decimal64Array::from(vec![-375])
                        .with_precision_and_scale(12, 2)
                        .unwrap(),
                ),
                true,
            ),
            (
                Arc::new(
                    Decimal64Array::from(vec![-300])
                        .with_precision_and_scale(12, 2)
                        .unwrap(),
                ),
                false,
            ),
            (Arc::new(dec(1250)), true),
            (Arc::new(dec(1200)), false),
            (Arc::new(big(1201)), true),
            (Arc::new(big(1200)), false),
        ];
        for (column, refused) in cases {
            let from = Arc::new(Schema::new(vec![Field::new(
                "n",
                column.data_type().clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(from, vec![column.clone()]).unwrap();
            let target = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
            let out = project(&batch, &target);
            assert_eq!(out.is_err(), refused, "{:?}", column.data_type());
            if let Err(e) = out {
                assert!(e.to_string().contains("not whole"), "{e}");
            }
        }
    }

    #[test]
    fn integer_projection_checks_logical_values_of_encoded_arrays() {
        use arrow::array::{
            ArrayRef, DictionaryArray, FixedSizeListArray, Float64Array, Int32Array, RunArray,
        };
        use arrow::buffer::NullBuffer;
        use arrow::datatypes::Int32Type;

        let floats: ArrayRef = Arc::new(Float64Array::from(vec![3.5, 8.0]));
        let item = Arc::new(Field::new("item", DataType::Float64, true));
        let dictionary = |keys| {
            Arc::new(
                DictionaryArray::<Int32Type>::try_new(Int32Array::from(keys), floats.clone())
                    .unwrap(),
            ) as ArrayRef
        };
        let run =
            RunArray::<Int32Type>::try_new(&Int32Array::from(vec![2, 4]), floats.as_ref()).unwrap();
        let list = |first_valid| {
            Arc::new(FixedSizeListArray::new(
                item.clone(),
                1,
                floats.clone(),
                Some(NullBuffer::from(vec![first_valid, true])),
            )) as ArrayRef
        };
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let project_array = |column: ArrayRef| {
            let from = Arc::new(Schema::new(vec![Field::new(
                "n",
                column.data_type().clone(),
                true,
            )]));
            project(&RecordBatch::try_new(from, vec![column]).unwrap(), &schema)
        };
        for column in [
            dictionary(vec![Some(0), Some(1)]),
            Arc::new(run.clone()),
            list(true),
        ] {
            assert!(
                project_array(column)
                    .unwrap_err()
                    .to_string()
                    .contains("not whole")
            );
        }
        for column in [dictionary(vec![None, Some(1)]), list(false)] {
            let got = project_array(column).unwrap();
            assert!(got.column(0).is_null(0));
            assert_eq!(
                faucet_core::columnar::record_batch_to_values(&got).unwrap()[1],
                json!({"n": 8})
            );
        }
        let got = project_array(Arc::new(run.slice(2, 2))).unwrap();
        assert_eq!(
            faucet_core::columnar::record_batch_to_values(&got).unwrap(),
            vec![json!({"n": 8}); 2]
        );
    }

    #[test]
    fn scalar_projection_refuses_mixed_union_tags_and_preserves_active_values() {
        use arrow::array::{Float64Array, Int32Array, UnionArray};
        use arrow::datatypes::UnionFields;

        let target = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let batch = |tags: [i8; 2], first: f64| {
            let column = UnionArray::try_new(
                UnionFields::try_new(
                    [0, 1],
                    [
                        Field::new("float", DataType::Float64, true),
                        Field::new("int", DataType::Int32, true),
                    ],
                )
                .unwrap(),
                tags.to_vec().into(),
                None,
                vec![
                    Arc::new(Float64Array::from(vec![first, 8.0])),
                    Arc::new(Int32Array::from(vec![None, Some(8)])),
                ],
            )
            .unwrap();
            RecordBatch::try_from_iter([("n", Arc::new(column) as arrow::array::ArrayRef)]).unwrap()
        };
        for first in [7.0, 7.5] {
            let error = project(&batch([0, 1], first), &target).unwrap_err();
            assert!(
                error.to_string().contains("mixed Arrow union tags"),
                "{error}"
            );
        }
        let whole = project(&batch([0, 0], 7.0), &target).unwrap();
        assert_eq!(
            faucet_core::columnar::record_batch_to_values(&whole).unwrap(),
            [json!({"n": 7}), json!({"n": 8})]
        );
        let error = project(&batch([0, 0], 7.5), &target).unwrap_err();
        assert!(error.to_string().contains("not whole"), "{error}");
    }

    #[test]
    fn explicit_float_columns_refuse_inexact_integers_on_both_paths() {
        use arrow::array::{ArrayRef, Int32Array};
        let state = ParquetState::new();
        let target32 = Arc::new(Schema::new(vec![Field::new("n", DataType::Float32, true)]));
        for n in [16_777_217, -16_777_217] {
            let batch = RecordBatch::try_from_iter([(
                "n",
                Arc::new(Int32Array::from(vec![n])) as ArrayRef,
            )])
            .unwrap();
            let error = project(&batch, &target32).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("Float32 cannot represent exactly"),
                "{error}"
            );
        }
        let exact32 = RecordBatch::try_from_iter([(
            "n",
            Arc::new(Int32Array::from(vec![16_777_216, 16_777_218])) as ArrayRef,
        )])
        .unwrap();
        assert!(project(&exact32, &target32).is_ok());
        for (kind, exact, inexact) in [
            ("float32", 16_777_216_i64, 16_777_217_i64),
            ("float64", 9_007_199_254_740_992, 9_007_199_254_740_993),
        ] {
            let opts: ParquetOptions = serde_json::from_value(json!({
                "schema": [{"name": "n", "type": kind}]
            }))
            .unwrap();
            assert!(state.batch_for(&opts, &[json!({"n": exact})]).is_ok());
            let error = state
                .batch_for(&opts, &[json!({"n": inexact})])
                .unwrap_err();
            assert!(
                error.to_string().contains("cannot represent exactly"),
                "{error}"
            );
        }
    }

    #[test]
    fn parquet_projection_refuses_ambiguous_arrow_columns() {
        use arrow::array::{ArrayRef, Int32Array};
        let array = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("a", array.clone()), ("a", array)]).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, true)]));
        let error = project(&batch, &schema).unwrap_err();
        assert!(error.to_string().contains("two columns named"), "{error}");
    }

    #[test]
    fn project_refuses_to_round_a_large_integer_into_a_float() {
        let float: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("n", DataType::Float64, true)]));
        for (ty, value) in [
            (DataType::Int64, json!(-9_007_199_254_740_993_i64)),
            (DataType::UInt64, json!(18_000_000_000_000_000_001_u64)),
        ] {
            let batch = faucet_core::columnar::values_to_record_batch(
                &[json!({ "n": value })],
                Arc::new(Schema::new(vec![Field::new("n", ty, true)])),
            )
            .unwrap();
            let e = project(&batch, &float).unwrap_err();
            assert!(
                e.to_string().contains("Float64 cannot represent exactly"),
                "{e}"
            );
        }
        let exact = faucet_core::columnar::values_to_record_batch(
            &[json!({"n": 9_007_199_254_740_992_i64})],
            Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)])),
        )
        .unwrap();
        assert!(project(&exact, &float).is_ok());
        assert!(!inexact_as_f64(&arrow::array::Int32Array::from(vec![1])));
    }

    #[test]
    fn every_integer_width_is_checked_against_the_float_precision() {
        use arrow::array::{Float64Array, Int16Array, UInt16Array, UInt32Array};
        assert_eq!(float_precision(&DataType::Float16), Some(11));
        assert_eq!(float_precision(&DataType::Utf8), None);
        // 2049 needs 12 significant bits: exact in f32, not in a half float.
        assert!(inexact_integer_array(&Int16Array::from(vec![2049]), 11));
        assert!(!inexact_integer_array(&Int16Array::from(vec![2048]), 11));
        assert!(inexact_integer_array(&UInt16Array::from(vec![2049]), 11));
        assert!(!inexact_integer_array(&UInt16Array::from(vec![2049]), 24));
        assert!(inexact_integer_array(
            &UInt32Array::from(vec![16_777_217]),
            24
        ));
        assert!(!inexact_integer_array(
            &UInt32Array::from(vec![16_777_216]),
            24
        ));
        assert!(!inexact_integer_array(&Float64Array::from(vec![0.5]), 11));
    }

    #[test]
    fn batch_for_refuses_a_large_unsigned_integer_into_a_float_column() {
        let mut state = ParquetState::new();
        state.schema = Some(nullable(&Schema::new(vec![Field::new(
            "n",
            DataType::Float64,
            true,
        )])));
        let opts: ParquetOptions = serde_json::from_value(json!({})).unwrap();
        let e = state
            .batch_for(&opts, &[json!({"n": 18_000_000_000_000_000_000_u64})])
            .unwrap_err();
        assert!(e.to_string().contains("2^53"), "{e}");
        assert!(state.batch_for(&opts, &[json!({"n": 3})]).is_ok());
    }

    #[test]
    fn an_explicit_integer_column_refuses_a_fractional_value() {
        let opts: ParquetOptions = serde_json::from_value(json!({
            "schema": [{"name": "n", "type": "int32"}]
        }))
        .unwrap();
        let state = ParquetState::new();
        state.batch_for(&opts, &[json!({"n": 3.0})]).unwrap();
        let e = state.batch_for(&opts, &[json!({"n": 3.7})]).unwrap_err();
        assert!(e.to_string().contains("'n'"), "{e}");
    }
}
