//! Parquet files, read row group by row group with the Arrow reader.

use crate::stream::Decoders;
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use faucet_core::{FaucetError, FileInput};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::parquet_to_arrow_schema_by_columns;
use std::sync::Arc;

/// Stream one Parquet file's batches (at most `batch_size` rows; `0` = the
/// reader default). The first Parquet file's schema is the reference; a file
/// that differs fails naming both.
pub(crate) fn read(
    decoders: &mut Decoders,
    path: &str,
    input: FileInput,
    batch_size: usize,
    f: &mut dyn FnMut(RecordBatch) -> Result<(), FaucetError>,
) -> Result<(), FaucetError> {
    match input {
        FileInput::File(file) => read_from(decoders, path, file, batch_size, f),
        FileInput::Bytes(b) => read_from(decoders, path, bytes::Bytes::from(b), batch_size, f),
    }
}

fn read_from<R: parquet::file::reader::ChunkReader + 'static>(
    decoders: &mut Decoders,
    path: &str,
    reader: R,
    batch_size: usize,
    f: &mut dyn FnMut(RecordBatch) -> Result<(), FaucetError>,
) -> Result<(), FaucetError> {
    let err = |e: &dyn std::fmt::Display| {
        FaucetError::Source(format!("file source: parquet '{path}': {e}"))
    };
    let (mut builder, schema) = open(path, reader, decoders.parquet_columns())?;
    if batch_size > 0 {
        builder = builder.with_batch_size(batch_size);
    }
    let reference = decoders.parquet_reference();
    match reference {
        Some((first, s)) if !faucet_core::file_format::container::same_shape(s, &schema) => {
            return Err(faucet_core::file_format::container::schema_conflict(
                path, first, s, &schema,
            ));
        }
        Some(_) => {}
        None => *reference = Some((path.to_string(), schema)),
    }
    for batch in builder.build().map_err(|e| err(&e))? {
        let batch = batch.map_err(|e| err(&e))?;
        if batch.num_rows() > 0 {
            f(batch)?;
        }
    }
    Ok(())
}

/// A reader builder over `reader`, projected to `columns` when set. Only the
/// projected column chunks are decoded.
fn open<R: parquet::file::reader::ChunkReader + 'static>(
    path: &str,
    reader: R,
    columns: Option<&[String]>,
) -> Result<(ParquetRecordBatchReaderBuilder<R>, SchemaRef), FaucetError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(reader)
        .map_err(|e| FaucetError::Source(format!("file source: parquet '{path}': {e}")))?;
    let opts = faucet_core::ParquetReadOptions {
        columns: columns.map(<[String]>::to_vec),
    };
    let Some(mask) = faucet_core::file_format::parquet_io::projection_mask(
        &opts,
        builder.parquet_schema(),
        path,
    )?
    else {
        let schema = builder.schema().clone();
        return Ok((builder, schema));
    };
    let schema = parquet_to_arrow_schema_by_columns(
        builder.parquet_schema(),
        mask.clone(),
        builder.metadata().file_metadata().key_value_metadata(),
    )
    .map_err(|e| FaucetError::Source(format!("file source: parquet '{path}': {e}")))?;
    Ok((builder.with_projection(mask), Arc::new(schema)))
}

/// Read every file's footer and fail, naming both files, when two schemas
/// differ — before any row is read, so a mismatch in a late file never
/// leaves earlier files half-delivered.
pub(crate) fn check_schemas(
    paths: &[String],
    columns: Option<&[String]>,
    open_file: impl Fn(&str) -> Result<std::fs::File, FaucetError>,
) -> Result<(), FaucetError> {
    let mut first: Option<(String, SchemaRef)> = None;
    for path in paths {
        let file = open_file(path)?;
        if paths.len() == 1 {
            return Ok(());
        }
        let (_, schema) = open(path, file, columns)?;
        match &first {
            Some((p, s)) if !faucet_core::file_format::container::same_shape(s, &schema) => {
                return Err(faucet_core::file_format::container::schema_conflict(
                    path, p, s, &schema,
                ));
            }
            Some(_) => {}
            None => first = Some((path.to_string(), schema)),
        }
    }
    Ok(())
}
