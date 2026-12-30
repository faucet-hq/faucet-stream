//! Conversion between the workspace's Arrow and the Arrow `deltalake` is built on.
//!
//! `deltalake` 1.x depends on a newer Arrow major than the rest of the workspace
//! (and than `faucet-core`'s columnar API), so a Delta schema or batch cannot be
//! handed across as-is. Values cross through the Arrow IPC stream format, which
//! is stable across Arrow versions: schema metadata, nested types, dictionaries
//! and null buffers survive unchanged. A batch crosses through the Arrow C Data
//! Interface instead — the same ABI in every Arrow major — so its buffers are
//! shared, not copied.

use std::io::Cursor;

use deltalake::arrow as delta_arrow;
use faucet_core::FaucetError;

/// The table schema `deltalake` reports, as a workspace Arrow schema.
pub fn schema_from_delta(
    schema: &delta_arrow::datatypes::Schema,
) -> Result<arrow::datatypes::SchemaRef, FaucetError> {
    let mut buf = Vec::new();
    {
        let mut writer = delta_arrow::ipc::writer::StreamWriter::try_new(&mut buf, schema)
            .map_err(|e| source_bridge_error("encode Delta schema", &e))?;
        writer
            .finish()
            .map_err(|e| source_bridge_error("encode Delta schema", &e))?;
    }
    let reader = arrow::ipc::reader::StreamReader::try_new(Cursor::new(buf), None)
        .map_err(|e| source_bridge_error("decode Delta schema", &e))?;
    Ok(reader.schema())
}

/// A workspace Arrow schema as the Arrow schema `deltalake` accepts.
pub fn schema_to_delta(
    schema: &arrow::datatypes::Schema,
) -> Result<delta_arrow::datatypes::SchemaRef, FaucetError> {
    let mut buf = Vec::new();
    {
        let mut writer = arrow::ipc::writer::StreamWriter::try_new(&mut buf, schema)
            .map_err(|e| bridge_error("encode schema", &e))?;
        writer
            .finish()
            .map_err(|e| bridge_error("encode schema", &e))?;
    }
    let reader = delta_arrow::ipc::reader::StreamReader::try_new(Cursor::new(buf), None)
        .map_err(|e| bridge_error("decode schema", &e))?;
    Ok(reader.schema())
}

/// A workspace Arrow batch as a batch `deltalake`'s writers accept.
///
/// The buffers cross through the Arrow C Data Interface, which is the same
/// ABI in every Arrow major: the batch is exported as one struct array and
/// imported on the other side without copying a buffer (#862 M-068). Only the
/// schema (a few hundred bytes) is re-encoded, to keep its metadata.
#[allow(unsafe_code)] // imports through the Arrow C data interface
pub fn batch_to_delta(
    batch: &arrow::record_batch::RecordBatch,
) -> Result<delta_arrow::record_batch::RecordBatch, FaucetError> {
    let exported = arrow::array::Array::into_data(arrow::array::StructArray::from(batch.clone()));
    let (array, schema) =
        arrow::ffi::to_ffi(&exported).map_err(|e| bridge_error("export batch", &e))?;
    let (array, schema) = into_delta_ffi(array, schema);
    // SAFETY: `array` / `schema` were produced by `to_ffi` just above, describe
    // one valid struct array, and are consumed exactly once here.
    let imported = unsafe { delta_arrow::ffi::from_ffi(array, &schema) }
        .map_err(|e| bridge_error("import batch", &e))?;
    let columns = delta_arrow::array::StructArray::from(imported)
        .columns()
        .to_vec();
    let schema = schema_to_delta(&batch.schema())?;
    delta_arrow::record_batch::RecordBatch::try_new_with_options(
        schema,
        columns,
        &delta_arrow::record_batch::RecordBatchOptions::new()
            .with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| bridge_error("import batch", &e))
}

const _: () = {
    use std::mem::{align_of, size_of};
    assert!(
        size_of::<arrow::ffi::FFI_ArrowArray>() == size_of::<delta_arrow::ffi::FFI_ArrowArray>()
    );
    assert!(
        align_of::<arrow::ffi::FFI_ArrowArray>() == align_of::<delta_arrow::ffi::FFI_ArrowArray>()
    );
    assert!(
        size_of::<arrow::ffi::FFI_ArrowSchema>() == size_of::<delta_arrow::ffi::FFI_ArrowSchema>()
    );
    assert!(
        align_of::<arrow::ffi::FFI_ArrowSchema>()
            == align_of::<delta_arrow::ffi::FFI_ArrowSchema>()
    );
};

/// Re-type the C Data Interface structs one Arrow major exported as the other
/// major's. Both are `#[repr(C)]` renderings of the same C structs (sizes are
/// checked at compile time above); ownership — the `release` callback — moves
/// with the bits, so the originals are not dropped.
#[allow(unsafe_code)] // moves Arrow C data structs between two arrow versions
fn into_delta_ffi(
    array: arrow::ffi::FFI_ArrowArray,
    schema: arrow::ffi::FFI_ArrowSchema,
) -> (
    delta_arrow::ffi::FFI_ArrowArray,
    delta_arrow::ffi::FFI_ArrowSchema,
) {
    let array = std::mem::ManuallyDrop::new(array);
    let schema = std::mem::ManuallyDrop::new(schema);
    // SAFETY: identical `#[repr(C)]` layouts (asserted above); the sources are
    // never used or dropped again, so the release callbacks run exactly once.
    unsafe {
        (
            std::ptr::read(&*array as *const _ as *const delta_arrow::ffi::FFI_ArrowArray),
            std::ptr::read(&*schema as *const _ as *const delta_arrow::ffi::FFI_ArrowSchema),
        )
    }
}

/// A bridge failure on the write side (`schema_to_delta`, `batch_to_delta`).
fn bridge_error(what: &str, detail: &dyn std::fmt::Display) -> FaucetError {
    FaucetError::Sink(format!("delta: arrow bridge could not {what}: {detail}"))
}

/// A bridge failure on the read side (`schema_from_delta`).
fn source_bridge_error(what: &str, detail: &dyn std::fmt::Display) -> FaucetError {
    FaucetError::Source(format!("delta: arrow bridge could not {what}: {detail}"))
}

/// A batch shaped like the table's schema, as the JSON decoder shapes rows: for
/// each table field take the batch column of the same name (exact, else the
/// single ASCII-case match), fill a missing nullable field with nulls, refuse a
/// missing non-nullable one, and drop batch columns the table lacks (a one-shot
/// WARN per name through `warned`). deltalake's columnar writer rejects extra
/// columns for an unpartitioned table and silently drops them for a partitioned
/// one; this makes both behave like the row path.
pub fn project_to_schema(
    batch: &delta_arrow::record_batch::RecordBatch,
    table_schema: &delta_arrow::datatypes::SchemaRef,
    warned: &mut std::collections::HashSet<String>,
) -> Result<delta_arrow::record_batch::RecordBatch, FaucetError> {
    let schema = batch.schema();
    let mut used = vec![false; schema.fields().len()];
    let mut columns = Vec::with_capacity(table_schema.fields().len());
    for field in table_schema.fields() {
        let exact = schema.index_of(field.name()).ok();
        let mut ambiguous: Option<String> = None;
        let idx = exact.or_else(|| {
            let hits: Vec<usize> = schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| f.name().eq_ignore_ascii_case(field.name()))
                .map(|(i, _)| i)
                .collect();
            if hits.len() > 1 {
                ambiguous = Some(
                    hits.iter()
                        .map(|i| format!("`{}`", schema.field(*i).name()))
                        .collect::<Vec<_>>()
                        .join(" and "),
                );
            }
            (hits.len() == 1).then(|| hits[0])
        });
        if let Some(names) = ambiguous {
            return Err(FaucetError::Sink(format!(
                "delta: batch columns {names} both match table column `{}` only by case; \
                 rename one so the target is unambiguous",
                field.name()
            )));
        }
        match idx {
            Some(i) => {
                used[i] = true;
                columns.push(batch.column(i).clone());
            }
            None if field.is_nullable() => columns.push(delta_arrow::array::new_null_array(
                field.data_type(),
                batch.num_rows(),
            )),
            None => {
                return Err(FaucetError::Sink(format!(
                    "delta: the batch has no column `{}` and the table requires it",
                    field.name()
                )));
            }
        }
    }
    for (i, f) in schema.fields().iter().enumerate() {
        if !used[i] && warned.insert(f.name().clone()) {
            tracing::warn!(
                field = %f.name(),
                "delta sink: dropping field not present in the table schema"
            );
        }
    }
    delta_arrow::record_batch::RecordBatch::try_new_with_options(
        table_schema.clone(),
        columns,
        &delta_arrow::record_batch::RecordBatchOptions::new()
            .with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| bridge_error("project batch", &e))
}

#[cfg(test)]
mod tests {

    #[test]
    fn two_columns_matching_one_field_only_by_case_fail_naming_both() {
        use deltalake::arrow::array::{Int64Array, RecordBatch};
        use deltalake::arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("ID", DataType::Int64, true),
                Field::new("Id", DataType::Int64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![2])),
            ],
        )
        .unwrap();
        let table = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let err = super::project_to_schema(&batch, &table, &mut Default::default())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("`ID`") && err.contains("`Id`") && err.contains("`id`"),
            "{err}"
        );
    }
    #[test]
    fn bridge_errors_are_typed_by_side() {
        assert!(matches!(
            super::bridge_error("x", &"y"),
            faucet_core::FaucetError::Sink(m) if m.contains("could not x: y")
        ));
        assert!(matches!(
            super::source_bridge_error("x", &"y"),
            faucet_core::FaucetError::Source(_)
        ));
    }

    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::array::{
        Array, DictionaryArray, Int32Array, ListArray, StringArray, StructArray,
        TimestampMicrosecondArray,
    };
    use arrow::datatypes::{DataType, Field, Int32Type, Schema, TimeUnit};
    use arrow::record_batch::RecordBatch;
    use delta_arrow::array::Array as _;

    use super::*;

    fn nested_schema() -> Schema {
        let item = Field::new("item", DataType::Int32, true);
        Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int32, false),
                Field::new("name", DataType::Utf8, true)
                    .with_metadata(HashMap::from([("k".to_string(), "v".to_string())])),
                Field::new("tags", DataType::List(Arc::new(item)), true),
                Field::new(
                    "meta",
                    DataType::Struct(vec![Field::new("a", DataType::Int32, true)].into()),
                    true,
                ),
                Field::new(
                    "ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    true,
                ),
                Field::new(
                    "kind",
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                    true,
                ),
            ],
            HashMap::from([("table".to_string(), "t".to_string())]),
        )
    }

    fn nested_batch() -> RecordBatch {
        let schema = Arc::new(nested_schema());
        let tags = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
            Some(vec![Some(1), None]),
            None,
        ]);
        let meta = StructArray::from(vec![(
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Int32Array::from(vec![Some(7), None])) as Arc<dyn Array>,
        )]);
        let ts = TimestampMicrosecondArray::from(vec![Some(1_700_000_000_000_000), None])
            .with_timezone("UTC");
        let kind: DictionaryArray<Int32Type> = vec![Some("a"), None].into_iter().collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("x"), None])),
                Arc::new(tags),
                Arc::new(meta),
                Arc::new(ts),
                Arc::new(kind),
            ],
        )
        .unwrap()
    }

    #[test]
    fn schema_round_trips_both_ways() {
        let schema = nested_schema();
        let delta = schema_to_delta(&schema).unwrap();
        assert_eq!(delta.fields().len(), schema.fields().len());
        assert_eq!(delta.metadata().get("table").map(String::as_str), Some("t"));
        let back = schema_from_delta(&delta).unwrap();
        assert_eq!(back.as_ref(), &schema);
    }

    #[test]
    fn batch_crosses_with_values_and_nulls_intact() {
        let batch = nested_batch();
        let delta = batch_to_delta(&batch).unwrap();
        assert_eq!(delta.num_rows(), 2);
        assert_eq!(delta.num_columns(), batch.num_columns());
        assert_eq!(schema_from_delta(&delta.schema()).unwrap(), batch.schema());

        let ids = delta
            .column(0)
            .as_any()
            .downcast_ref::<delta_arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(ids.values(), &[1, 2]);
        let names = delta
            .column(1)
            .as_any()
            .downcast_ref::<delta_arrow::array::StringArray>()
            .unwrap();
        assert_eq!(names.value(0), "x");
        assert!(names.is_null(1));
        assert!(delta.column(2).is_null(1));
        assert!(delta.column(4).is_null(1));
        assert!(delta.column(5).is_null(1));
    }

    #[test]
    fn empty_batch_crosses() {
        let batch = nested_batch().slice(0, 0);
        let delta = batch_to_delta(&batch).unwrap();
        assert_eq!(delta.num_rows(), 0);
        assert_eq!(delta.num_columns(), batch.num_columns());
    }

    #[test]
    fn batch_buffers_are_shared_not_copied() {
        let batch = nested_batch();
        let delta = batch_to_delta(&batch).unwrap();
        let ours = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .as_ptr();
        let theirs = delta
            .column(0)
            .as_any()
            .downcast_ref::<delta_arrow::array::Int32Array>()
            .unwrap()
            .values()
            .as_ptr();
        assert_eq!(ours, theirs, "the value buffer crossed without a copy");
    }

    #[test]
    fn a_sliced_batch_keeps_its_offset() {
        let batch = nested_batch().slice(1, 1);
        let delta = batch_to_delta(&batch).unwrap();
        assert_eq!(delta.num_rows(), 1);
        let ids = delta
            .column(0)
            .as_any()
            .downcast_ref::<delta_arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(ids.values(), &[2]);
        assert!(delta.column(1).is_null(0));
    }

    /// R85: the batch is shaped like the table: table order, exact then
    /// case-insensitive names, nulls for a missing nullable field, extras dropped.
    #[test]
    fn a_batch_is_projected_onto_the_table_schema() {
        use delta_arrow::array::{ArrayRef, Int64Array, StringArray};
        use delta_arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;
        let batch = delta_arrow::record_batch::RecordBatch::try_from_iter([
            ("ID", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            (
                "extra",
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let table = Arc::new(Schema::new(vec![
            Field::new("note", DataType::Utf8, true),
            Field::new("id", DataType::Int64, false),
        ]));
        let mut warned = std::collections::HashSet::new();
        let out = project_to_schema(&batch, &table, &mut warned).unwrap();
        assert_eq!(out.schema(), table);
        assert_eq!(out.column(0).null_count(), 2);
        assert_eq!(out.num_rows(), 2);
        assert!(warned.contains("extra"));
        let strict = Arc::new(Schema::new(vec![Field::new(
            "missing",
            DataType::Int64,
            false,
        )]));
        let e = project_to_schema(&batch, &strict, &mut warned)
            .unwrap_err()
            .to_string();
        assert!(e.contains("requires it"), "{e}");
    }
}
