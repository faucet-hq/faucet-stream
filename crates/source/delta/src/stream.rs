//! Delta Lake source stream executor.
//!
//! Reads a Delta table's active data files at the latest version (or a pinned
//! `version` / `timestamp`) and yields each row as a `serde_json::Value`
//! object. No datafusion: the active file set comes from the Delta log
//! (`get_active_add_actions_by_partitions`) and each parquet file is streamed through the async
//! Arrow reader faucet's Parquet source uses. Partition-column values (which
//! the log's add actions carry, not the file) are merged back into every row,
//! typed against the table schema.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeListArray, GenericListArray, GenericListViewArray, MapArray,
    OffsetSizeTrait, StructArray, new_null_array,
};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, FieldRef, SchemaRef};
use arrow::error::ArrowError;
use async_trait::async_trait;
use faucet_common_delta::convert::record_batch_to_json;
use faucet_core::{FaucetError, Stream, StreamPage};
use futures::StreamExt;
use object_store::path::Path as ObjPath;
use parquet::arrow::ProjectionMask;
use parquet::arrow::async_reader::{ParquetObjectReader, ParquetRecordBatchStreamBuilder};
use serde_json::Value;

use crate::config::DeltaSourceConfig;

use faucet_core::CallExt as _;

/// A source that reads an Apache Delta Lake table into JSON records.
pub struct DeltaSource {
    config: DeltaSourceConfig,
    /// Backend-call context (#880): the table open, the file listing and every
    /// data-file read run through it.
    calls: faucet_core::CallSlot,
}

/// One active data file plus its partition values from the log.
struct DataFile {
    path: ObjPath,
    /// Byte size from the add action. Without it the footer read is a suffix
    /// range request, which Azure Blob Storage refuses.
    size: Option<u64>,
    /// `col -> JSON value` for every partition column, typed against the table
    /// schema.
    partitions: HashMap<String, Value>,
}

impl DataFile {
    fn reader(&self, store: std::sync::Arc<dyn object_store::ObjectStore>) -> ParquetObjectReader {
        let reader = ParquetObjectReader::new(store, self.path.clone());
        match self.size {
            Some(size) => reader.with_file_size(size),
            None => reader,
        }
    }
}

impl DeltaSource {
    /// Build a new Delta source. Validates config eagerly; the table is opened
    /// on each read so time-travel/version pins re-resolve.
    pub async fn new(config: DeltaSourceConfig) -> Result<Self, FaucetError> {
        config
            .validate()
            .map_err(|e| FaucetError::Config(format!("invalid delta source config: {e}")))?;
        config.connection.register_handlers();
        Ok(Self {
            config,
            calls: faucet_core::CallSlot::new(faucet_core::CallContext::new().without_timeout()),
        })
    }

    /// Open the table at the configured version / timestamp / latest.
    async fn open(&self) -> Result<deltalake::DeltaTable, FaucetError> {
        let open = async {
            match (self.config.version, &self.config.timestamp) {
                (Some(v), _) => self.config.connection.open_at_version(v).await,
                (None, Some(ts)) => self.config.connection.open_at_timestamp(ts).await,
                (None, None) => self.config.connection.open().await,
            }
        };
        self.calls.call_once("open", open).await
    }

    /// Resolve the active files + their partition values, and the table's Arrow
    /// schema (used to type partition values and validate projection).
    async fn resolve(
        &self,
        table: &deltalake::DeltaTable,
    ) -> Result<(Vec<DataFile>, SchemaRef, Vec<String>), FaucetError> {
        let state = table
            .snapshot()
            .map_err(|e| FaucetError::Source(format!("delta: table has no snapshot: {e}")))?;
        let arrow_schema =
            faucet_common_delta::arrow_bridge::schema_from_delta(&state.snapshot().arrow_schema())?;
        let partition_cols = state.metadata().partition_columns().to_vec();
        refuse_column_mapping(
            state
                .snapshot()
                .table_properties()
                .column_mapping_mode
                .map(|m| format!("{m:?}")),
        )?;
        check_requested(&self.config.columns, &arrow_schema, &partition_cols)?;

        let views: Vec<_> =
            futures::TryStreamExt::try_collect(table.get_active_add_actions_by_partitions(&[]))
                .await
                .map_err(|e| {
                    FaucetError::Source(format!("delta: could not list table files: {e}"))
                })?;
        refuse_deletion_vectors(
            views
                .iter()
                .map(|v| (v.path(), v.deletion_vector_descriptor().is_some())),
        )?;
        let files = views
            .iter()
            .map(|v| DataFile {
                path: v.object_store_path(),
                size: u64::try_from(v.size()).ok().filter(|s| *s > 0),
                partitions: typed_partition_values(
                    &v.partition_values_map(),
                    &partition_cols,
                    &arrow_schema,
                ),
            })
            .collect();
        Ok((files, arrow_schema, partition_cols))
    }

    /// The projection over the *data* file columns: the requested columns minus
    /// any partition columns (which are not stored in the file). `None` (read
    /// all file columns) when no projection is configured.
    /// Open one data file: read its footer and return its reader builder.
    /// Several of these run ahead of the reader (`file_concurrency`).
    async fn open_file(
        &self,
        reader: ParquetObjectReader,
        path: String,
    ) -> Result<ParquetRecordBatchStreamBuilder<ParquetObjectReader>, FaucetError> {
        let builder = ParquetRecordBatchStreamBuilder::new(reader)
            .within(&self.calls, "get")
            .await?
            .map_err(|e| {
                FaucetError::Source(format!("delta: could not open data file '{path}': {e}"))
            })?;
        Ok(builder)
    }

    fn data_projection(&self, partition_cols: &[String]) -> Option<Vec<String>> {
        if self.config.columns.is_empty() {
            return None;
        }
        Some(
            self.config
                .columns
                .iter()
                .filter(|c| !partition_cols.contains(c))
                .cloned()
                .collect(),
        )
    }
}

/// Refuse a column-mapped table: its data files store physical column names
/// (`col-<uuid>`) this reader does not translate back to logical ones.
fn refuse_column_mapping(mode: Option<String>) -> Result<(), FaucetError> {
    match mode.as_deref() {
        None | Some("None") => Ok(()),
        Some(m) => Err(FaucetError::Source(format!(
            "delta: the table uses column mapping (`delta.columnMapping.mode` = {}), which \
             this source does not support: its data files store physical column names, so \
             rows would carry `col-<uuid>` keys instead of the column names",
            m.to_ascii_lowercase()
        ))),
    }
}

/// Refuse requested `columns` the table does not have.
fn check_requested(
    requested: &[String],
    schema: &SchemaRef,
    partition_cols: &[String],
) -> Result<(), FaucetError> {
    let unknown: Vec<&str> = requested
        .iter()
        .filter(|c| schema.field_with_name(c).is_err() && !partition_cols.contains(c))
        .map(String::as_str)
        .collect();
    if unknown.is_empty() {
        Ok(())
    } else {
        Err(FaucetError::Config(format!(
            "delta source: `columns` names {} not in the table schema",
            unknown.join(", ")
        )))
    }
}

/// The parquet projection over top-level columns named in `cols` (a struct,
/// list or map column is one root, whatever its leaves are called).
fn root_projection(
    pq: &parquet::schema::types::SchemaDescriptor,
    cols: &[String],
) -> ProjectionMask {
    let roots = pq
        .root_schema()
        .get_fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| cols.iter().any(|c| c == f.name()))
        .map(|(i, _)| i);
    ProjectionMask::roots(pq, roots)
}

/// Refuse a table whose active files carry deletion vectors: reading such a
/// file whole would return rows the table has deleted or superseded.
fn refuse_deletion_vectors<P: std::fmt::Display>(
    files: impl Iterator<Item = (P, bool)>,
) -> Result<(), FaucetError> {
    let marked: Vec<String> = files
        .filter(|(_, dv)| *dv)
        .map(|(p, _)| p.to_string())
        .collect();
    match marked.first() {
        None => Ok(()),
        Some(first) => Err(FaucetError::Source(format!(
            "delta: {} active file(s) carry deletion vectors (first: {first}), which this \
             source cannot apply; reading them would return deleted rows. Purge them first \
             (`REORG TABLE … APPLY (PURGE)`) or disable `delta.enableDeletionVectors` on \
             the table",
            marked.len()
        ))),
    }
}

#[async_trait]
impl faucet_core::Source for DeltaSource {
    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(DeltaSourceConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "delta"
    }

    fn set_call_context(&self, ctx: faucet_core::io::CallContext) {
        self.calls.install(ctx);
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.calls.install_recorder(recorder);
    }

    fn dataset_uri(&self) -> String {
        self.config.connection.redacted_uri()
    }

    async fn check(
        &self,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};
        let started = std::time::Instant::now();
        // Metadata-only open (no data scan). The source needs the table to
        // exist, so an absent table fails the probe.
        let open = self
            .calls
            .call_once("open", self.config.connection.open_optional());
        let probe = match tokio::time::timeout(ctx.timeout, open).await {
            Ok(Ok(Some(_))) => Probe::pass("table", started.elapsed()),
            Ok(Ok(None)) => Probe::fail_hint(
                "table",
                started.elapsed(),
                format!(
                    "delta source: no Delta table at '{}'",
                    self.config.connection.redacted_uri()
                ),
                "Verify table_uri points at an existing Delta table.",
            ),
            Ok(Err(e)) => Probe::fail_hint(
                "table",
                started.elapsed(),
                format!("delta source probe failed: {e}"),
                "Verify table_uri, credentials, and object-store reachability.",
            ),
            Err(_) => Probe::fail_hint(
                "table",
                started.elapsed(),
                format!("delta source probe timed out after {:?}", ctx.timeout),
                "Check object-store network reachability.",
            ),
        };
        Ok(CheckReport::single(probe))
    }

    async fn fetch_with_context(
        &self,
        _context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let mut out = Vec::new();
        let mut stream = self.stream_pages(_context, self.config.batch_size);
        while let Some(page) = stream.next().await {
            out.extend(page?.records);
        }
        Ok(out)
    }

    fn stream_pages<'a>(
        &'a self,
        _context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        Box::pin(async_stream::try_stream! {
            let table = self.open().await?;
            let (files, schema, partition_cols) =
                self.calls.call_once("plan", self.resolve(&table)).await?;
            let reads = self.calls.get().with_roundtrip_metering(false);
            let store = table.object_store();
            let data_projection = self.data_projection(&partition_cols);
            let requested: Option<&[String]> =
                if self.config.columns.is_empty() { None } else { Some(&self.config.columns) };

            tracing::info!(
                files = files.len(),
                uri = %self.config.connection.redacted_uri(),
                "delta source resolved active files",
            );

            let mut whole_file: Vec<Value> = Vec::new();
            // Footers are read `file_concurrency` files ahead, in file order.
            let mut opened = futures::stream::iter(
                files
                    .iter()
                    .map(|file| (file.reader(store.clone()), file.path.to_string()))
                    .collect::<Vec<_>>(),
            )
            .map(|(reader, path)| self.open_file(reader, path))
                .buffered(self.config.file_concurrency.max(1));
            // `buffered` keeps the order, so the n-th footer belongs to the n-th file.
            let mut in_order = files.iter();
            while let Some(next) = opened.next().await {
                let mut builder = next?;
                let Some(file) = in_order.next() else { break };
                // The file's partition values are constant: each column is
                // built once and sliced per batch (WAREHOUSE-L10).
                let mut constants = PartitionConstants::default();

                let file_rows = builder.metadata().file_metadata().num_rows();
                builder = builder.with_batch_size(read_batch_size(self.config.batch_size, file_rows));
                if let Some(cols) = &data_projection {
                    let mask = root_projection(builder.parquet_schema(), cols);
                    builder = builder.with_projection(mask);
                }

                let mut batches = builder.build().map_err(|e| {
                    FaucetError::Source(format!(
                        "delta: could not build reader for '{}': {e}",
                        file.path
                    ))
                })?;

                while let Some(batch) = batches.next().within_ctx(&reads, "read").await? {
                    let batch = batch.map_err(|e| {
                        FaucetError::Source(format!("delta: read error in '{}': {e}", file.path))
                    })?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let batch = append_partition_columns(batch, &file.partitions, &schema, requested, &mut constants)?;
                    let batch = conform_to_table(batch, &schema, requested, &file.path)?;
                    let mut rows = record_batch_to_json(&batch)?;
                    if self.config.batch_size == 0 {
                        whole_file.append(&mut rows);
                    } else if !rows.is_empty() {
                        yield StreamPage { records: rows, bookmark: None };
                    }
                }
                if !whole_file.is_empty() {
                    yield StreamPage { records: std::mem::take(&mut whole_file), bookmark: None };
                }
            }
        })
    }

    /// Delta reads are natively Arrow (each data file is a parquet stream), so
    /// the source participates in the opt-in columnar fast path (#375): a
    /// `delta → parquet` / `delta → delta` chain never materializes `Value`.
    #[cfg(feature = "arrow")]
    fn supports_columnar(&self) -> bool {
        true
    }

    /// Stream the table as Arrow [`ColumnarPage`](faucet_core::ColumnarPage)s.
    /// Mirrors `stream_pages` but yields each parquet
    /// `RecordBatch` directly; Hive partition-column values (which live in the
    /// file path, not the parquet data) are appended as constant Arrow columns
    /// so the columnar output matches the row-wise output field-for-field.
    #[cfg(feature = "arrow")]
    fn stream_batches<'a>(
        &'a self,
        _context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<faucet_core::ColumnarPage, FaucetError>> + Send + 'a>>
    {
        Box::pin(async_stream::try_stream! {
            let table = self.open().await?;
            let (files, schema, partition_cols) =
                self.calls.call_once("plan", self.resolve(&table)).await?;
            let reads = self.calls.get().with_roundtrip_metering(false);
            let store = table.object_store();
            let data_projection = self.data_projection(&partition_cols);
            let requested: Option<&[String]> =
                if self.config.columns.is_empty() { None } else { Some(&self.config.columns) };

            let mut file_batches: Vec<arrow::array::RecordBatch> = Vec::new();
            let mut opened = futures::stream::iter(
                files
                    .iter()
                    .map(|file| (file.reader(store.clone()), file.path.to_string()))
                    .collect::<Vec<_>>(),
            )
            .map(|(reader, path)| self.open_file(reader, path))
                .buffered(self.config.file_concurrency.max(1));
            // `buffered` keeps the order, so the n-th footer belongs to the n-th file.
            let mut in_order = files.iter();
            while let Some(next) = opened.next().await {
                let mut builder = next?;
                let Some(file) = in_order.next() else { break };
                // The file's partition values are constant: each column is
                // built once and sliced per batch (WAREHOUSE-L10).
                let mut constants = PartitionConstants::default();
                let file_rows = builder.metadata().file_metadata().num_rows();
                builder = builder.with_batch_size(read_batch_size(self.config.batch_size, file_rows));
                if let Some(cols) = &data_projection {
                    let mask = root_projection(builder.parquet_schema(), cols);
                    builder = builder.with_projection(mask);
                }
                let mut batches = builder.build().map_err(|e| {
                    FaucetError::Source(format!("delta: could not build reader for '{}': {e}", file.path))
                })?;
                while let Some(batch) = batches.next().within_ctx(&reads, "read").await? {
                    let batch = batch.map_err(|e| {
                        FaucetError::Source(format!("delta: read error in '{}': {e}", file.path))
                    })?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let batch = append_partition_columns(batch, &file.partitions, &schema, requested, &mut constants)?;
                    let batch = conform_to_table(batch, &schema, requested, &file.path)?;
                    if self.config.batch_size == 0 {
                        file_batches.push(batch);
                    } else {
                        yield faucet_core::ColumnarPage { batch, bookmark: None };
                    }
                }
                if let Some(first) = file_batches.first() {
                    let batch = arrow::compute::concat_batches(&first.schema(), &file_batches)
                        .map_err(|e| {
                            FaucetError::Source(format!("delta: joining '{}' into one page failed: {e}", file.path))
                        })?;
                    file_batches.clear();
                    yield faucet_core::ColumnarPage { batch, bookmark: None };
                }
            }
        })
    }
}

/// One file's partition columns as Arrow arrays, built once per column and
/// sliced to each batch's length (a file's partition values are constants).
#[derive(Default)]
pub(crate) struct PartitionConstants {
    columns: HashMap<String, arrow::array::ArrayRef>,
}

impl PartitionConstants {
    /// `n` rows of column `field` holding `value`, from the cached array when
    /// it is long enough. The array is built through the core
    /// `Value -> RecordBatch` shim with the table's declared Arrow type, so the
    /// row and columnar paths render it identically.
    fn column(
        &mut self,
        field: &Field,
        value: &Value,
        n: usize,
    ) -> Result<arrow::array::ArrayRef, FaucetError> {
        use arrow::datatypes::Schema;
        if let Some(cached) = self.columns.get(field.name())
            && cached.len() >= n
        {
            return Ok(cached.slice(0, n));
        }
        let one_schema = Arc::new(Schema::new(vec![field.clone().with_nullable(true)]));
        let mut obj = serde_json::Map::new();
        obj.insert(field.name().clone(), value.clone());
        let rows = vec![Value::Object(obj); n];
        let col_batch = faucet_core::values_to_record_batch(&rows, one_schema)?;
        let array = col_batch.column(0).clone();
        self.columns.insert(field.name().clone(), array.clone());
        Ok(array)
    }
}

/// Append Hive partition columns to a data-file `RecordBatch` as constant
/// columns: only the `requested` ones when a projection is set, and never
/// shadowing a real data column of the same name. Each constant column comes
/// from `constants` (built once per file and column), typed by the table's
/// declared Arrow type.
fn append_partition_columns(
    batch: arrow::array::RecordBatch,
    partitions: &HashMap<String, Value>,
    table_schema: &SchemaRef,
    requested: Option<&[String]>,
    constants: &mut PartitionConstants,
) -> Result<arrow::array::RecordBatch, FaucetError> {
    use arrow::datatypes::Schema;

    if partitions.is_empty() {
        return Ok(batch);
    }
    let in_schema = batch.schema();
    let n = batch.num_rows();
    let mut fields: Vec<Arc<Field>> = in_schema.fields().iter().cloned().collect();
    let mut columns = batch.columns().to_vec();

    // Deterministic order so the output schema is stable run-to-run.
    let mut keys: Vec<&String> = partitions.keys().collect();
    keys.sort();
    for k in keys {
        if let Some(cols) = requested
            && !cols.iter().any(|c| c == k)
        {
            continue;
        }
        if in_schema.field_with_name(k).is_ok() {
            continue;
        }
        let field = table_schema
            .field_with_name(k)
            .cloned()
            .unwrap_or_else(|_| Field::new(k, arrow::datatypes::DataType::Utf8, true));
        columns.push(constants.column(&field, &partitions[k], n)?);
        fields.push(Arc::new(field));
    }

    arrow::array::RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|e| FaucetError::Source(format!("delta: assembling columnar batch failed: {e}")))
}

/// Give a data file's batch the table's schema, so every columnar page of a
/// run has the same shape whatever file it came from: the table's columns in
/// table order (only the `requested` ones when a projection is set), a column
/// the file lacks (added to the table after the file was written) as nulls,
/// and a column the file stores at another physical type cast to the table's.
/// Both the row and the columnar path run every batch through it.
fn conform_to_table(
    batch: arrow::array::RecordBatch,
    table_schema: &SchemaRef,
    requested: Option<&[String]>,
    file: &impl std::fmt::Display,
) -> Result<arrow::array::RecordBatch, FaucetError> {
    use arrow::datatypes::Schema;

    let n = batch.num_rows();
    let in_schema = batch.schema();
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    for field in table_schema.fields() {
        if let Some(cols) = requested
            && !cols.iter().any(|c| c == field.name())
        {
            continue;
        }
        match in_schema.index_of(field.name()) {
            Ok(i) => {
                let column = batch.column(i);
                let column = conform_column(column, field.data_type()).map_err(|e| {
                    FaucetError::Source(format!(
                        "delta: column '{}' in '{file}' is {} but the table declares {}: {e}",
                        field.name(),
                        column.data_type(),
                        field.data_type()
                    ))
                })?;
                let nullable = field.is_nullable() || column.null_count() > 0;
                fields.push(Arc::new(field.as_ref().clone().with_nullable(nullable)));
                columns.push(column);
            }
            Err(_) => {
                fields.push(Arc::new(field.as_ref().clone().with_nullable(true)));
                columns.push(new_null_array(field.data_type(), n));
            }
        }
    }
    let options = arrow::array::RecordBatchOptions::new().with_row_count(Some(n));
    arrow::array::RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        columns,
        &options,
    )
    .map_err(|e| FaucetError::Source(format!("delta: assembling columnar batch failed: {e}")))
}

fn conform_column(column: &ArrayRef, target: &DataType) -> Result<ArrayRef, ArrowError> {
    use DataType::*;
    let physical = column.data_type();
    if physical == target {
        return Ok(column.clone());
    }
    if physical.is_null() {
        return Ok(new_null_array(target, column.len()));
    }
    match (physical, target) {
        (Struct(source_fields), Struct(fields)) => {
            let values = column.as_struct();
            let mut by_name = HashMap::with_capacity(source_fields.len());
            for (field, child) in source_fields.iter().zip(values.columns()) {
                if by_name.insert(field.name().as_str(), child).is_some() {
                    return Err(ArrowError::CastError(format!(
                        "duplicate struct field {:?}",
                        field.name()
                    )));
                }
            }
            let children = fields
                .iter()
                .map(|field| match by_name.get(field.name().as_str()) {
                    Some(child) => conform_child(child, field),
                    None => Ok(new_null_array(field.data_type(), values.len())),
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                children,
                values.nulls().cloned(),
                values.len(),
            )?))
        }
        (Map(_, source_ordered), Map(entries, ordered)) if source_ordered == ordered => {
            let map = column.as_map();
            let Struct(fields) = entries.data_type() else {
                return Err(ArrowError::CastError("map entries must be structs".into()));
            };
            let [key, value] = &fields[..] else {
                return Err(ArrowError::CastError(
                    "map entries need a key and value".into(),
                ));
            };
            let children = vec![
                conform_child(map.keys(), key)?,
                conform_child(map.values(), value)?,
            ];
            let entries_array = StructArray::try_new(fields.clone(), children, None)?;
            Ok(Arc::new(MapArray::try_new(
                entries.clone(),
                map.offsets().clone(),
                entries_array,
                map.nulls().cloned(),
                *ordered,
            )?))
        }
        (
            _,
            List(field)
            | LargeList(field)
            | FixedSizeList(field, _)
            | ListView(field)
            | LargeListView(field),
        ) => {
            let aligned: ArrayRef = match physical {
                List(_) => conform_list(column.as_list::<i32>(), field)?,
                LargeList(_) => conform_list(column.as_list::<i64>(), field)?,
                ListView(_) => conform_list_view(column.as_list_view::<i32>(), field)?,
                LargeListView(_) => conform_list_view(column.as_list_view::<i64>(), field)?,
                FixedSizeList(_, width) => {
                    let list = column.as_fixed_size_list();
                    Arc::new(FixedSizeListArray::try_new_with_length(
                        field.clone(),
                        *width,
                        conform_child(list.values(), field)?,
                        list.nulls().cloned(),
                        list.len(),
                    )?)
                }
                _ => return Err(incompatible_types(physical, target)),
            };
            if aligned.data_type() == target {
                Ok(aligned)
            } else {
                cast_for_delta(&aligned, target)
            }
        }
        _ if physical.is_nested() || target.is_nested() => {
            Err(incompatible_types(physical, target))
        }
        _ => cast_for_delta(column, target),
    }
}

fn conform_child(column: &ArrayRef, field: &Field) -> Result<ArrayRef, ArrowError> {
    conform_column(column, field.data_type())
        .map_err(|err| ArrowError::CastError(format!("field {:?}: {err}", field.name())))
}

fn conform_list<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    field: &FieldRef,
) -> Result<ArrayRef, ArrowError> {
    Ok(Arc::new(GenericListArray::try_new(
        field.clone(),
        list.offsets().clone(),
        conform_child(list.values(), field)?,
        list.nulls().cloned(),
    )?))
}

fn conform_list_view<O: OffsetSizeTrait>(
    list: &GenericListViewArray<O>,
    field: &FieldRef,
) -> Result<ArrayRef, ArrowError> {
    Ok(Arc::new(GenericListViewArray::try_new(
        field.clone(),
        list.offsets().clone(),
        list.sizes().clone(),
        conform_child(list.values(), field)?,
        list.nulls().cloned(),
    )?))
}

fn incompatible_types(physical: &DataType, target: &DataType) -> ArrowError {
    ArrowError::CastError(format!("incompatible types {physical} and {target}"))
}

fn cast_for_delta(column: &ArrayRef, target: &DataType) -> Result<ArrayRef, ArrowError> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let cast = cast_with_options(column.as_ref(), target, &options)?;
    if let Some(nulls) = cast.logical_nulls()
        && nulls.null_count() != 0
        && !column
            .logical_nulls()
            .is_some_and(|source| source.contains(&nulls))
    {
        return Err(ArrowError::CastError(
            "cast introduced nulls for non-null values".into(),
        ));
    }
    Ok(cast)
}

/// The Arrow reader's batch size: `batch_size`, or the whole file for the
/// `0` sentinel (one page per file).
fn read_batch_size(batch_size: usize, file_rows: i64) -> usize {
    match batch_size {
        0 => usize::try_from(file_rows).unwrap_or(usize::MAX).max(1),
        n => n,
    }
}

/// Type the log's raw partition values (the add action's `partitionValues`,
/// authoritative whatever the file path looks like) against the table schema.
/// A partition column the add action omits, or records as null, is `null`.
fn typed_partition_values(
    raw: &HashMap<String, Option<String>>,
    partition_cols: &[String],
    schema: &SchemaRef,
) -> HashMap<String, Value> {
    partition_cols
        .iter()
        .map(|col| {
            let dt = schema
                .field_with_name(col)
                .ok()
                .map(|f| f.data_type().clone())
                .unwrap_or(DataType::Utf8);
            let value = match raw.get(col) {
                Some(Some(v)) => coerce_partition_value(v, &dt),
                _ => Value::Null,
            };
            (col.clone(), value)
        })
        .collect()
}

const HIVE_MARKER: &str = "__HIVE_DEFAULT_PARTITION__";

/// Coerce a string partition value to JSON, typed by the column's Arrow type.
fn coerce_partition_value(raw: &str, dt: &DataType) -> Value {
    if raw.is_empty() {
        return Value::Null;
    }
    if raw == HIVE_MARKER {
        // Under the Delta protocol null is the empty string; this text is an
        // ordinary value (R433). It stays literal for every type, and a column
        // that cannot hold it fails the read rather than becoming null.
        return Value::String(raw.to_string());
    }
    match dt {
        DataType::Boolean => match raw {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            _ => Value::String(raw.to_string()),
        },
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => raw
            .parse::<i64>()
            .map(|n| Value::Number(n.into()))
            .unwrap_or_else(|_| Value::String(raw.to_string())),
        DataType::Float32 | DataType::Float64 => raw
            .parse::<f64>()
            .map(faucet_core::fidelity::float64)
            .unwrap_or_else(|_| Value::String(raw.to_string())),
        DataType::Timestamp(unit, tz) => partition_timestamp(raw, unit, tz.as_deref())
            .unwrap_or_else(|| Value::String(raw.to_string())),
        DataType::Decimal128(_, scale) | DataType::Decimal256(_, scale) => {
            partition_decimal(raw, *scale).unwrap_or_else(|| Value::String(raw.to_string()))
        }
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            partition_binary(raw).unwrap_or_else(|| Value::String(raw.to_string()))
        }
        _ => Value::String(raw.to_string()),
    }
}

/// A Delta timestamp partition value (`YYYY-MM-DD HH:MM:SS[.ffffff]` in UTC,
/// or RFC 3339) rendered like a data column of the same type.
fn partition_timestamp(
    raw: &str,
    unit: &arrow::datatypes::TimeUnit,
    tz: Option<&str>,
) -> Option<Value> {
    use arrow::datatypes::TimeUnit;
    use faucet_core::fidelity::TimePrecision;
    let utc = chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%d %H:%M:%S%.f")
        .map(|n| n.and_utc())
        .or_else(|_| chrono::DateTime::parse_from_rfc3339(raw).map(|d| d.to_utc()))
        .ok()?;
    let precision = match unit {
        TimeUnit::Second => TimePrecision::Seconds,
        TimeUnit::Millisecond => TimePrecision::Millis,
        TimeUnit::Microsecond => TimePrecision::Micros,
        TimeUnit::Nanosecond => TimePrecision::Nanos,
    };
    Some(match tz {
        Some(name) if name.eq_ignore_ascii_case("utc") || name == "Etc/UTC" => {
            faucet_core::fidelity::timestamp(&utc, precision)
        }
        Some(name) => {
            let zone = name.parse::<arrow::array::timezone::Tz>().ok()?;
            faucet_core::fidelity::timestamp(&utc.with_timezone(&zone), precision)
        }
        None => faucet_core::fidelity::timestamp_naive(&utc.naive_utc(), precision),
    })
}

/// A Delta decimal partition value as an exact decimal at the column's scale.
fn partition_decimal(raw: &str, scale: i8) -> Option<Value> {
    let text = raw.trim();
    let (neg, body) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (int, frac) = body.split_once('.').unwrap_or((body, ""));
    let scale_len = usize::try_from(scale).ok()?;
    if frac.len() > scale_len
        || int.is_empty() && frac.is_empty()
        || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit())
    {
        return faucet_core::fidelity::decimal_text(raw).ok();
    }
    let digits = format!("{int}{frac:0<scale_len$}");
    let unscaled: i128 = digits.parse().ok()?;
    Some(faucet_core::fidelity::decimal_from_i128(
        if neg { -unscaled } else { unscaled },
        i32::from(scale),
    ))
}

/// A Delta binary partition value (each char one byte) as base64.
fn partition_binary(raw: &str) -> Option<Value> {
    let bytes = if raw.starts_with(r"\u00") {
        raw.as_bytes()
            .chunks(6)
            .map(|escape| {
                let digits = std::str::from_utf8(escape.strip_prefix(br"\u00")?).ok()?;
                if digits.len() != 2 || !digits.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                    return None;
                }
                u8::from_str_radix(digits, 16).ok()
            })
            .collect::<Option<Vec<_>>>()?
    } else {
        raw.chars()
            .map(|c| u8::try_from(u32::from(c)).ok())
            .collect::<Option<Vec<_>>>()?
    };
    Some(faucet_core::fidelity::binary(&bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Schema};
    use serde_json::json;
    use std::sync::Arc;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("dt", DataType::Utf8, true),
            Field::new("region", DataType::Utf8, true),
            Field::new("part", DataType::Int64, true),
        ]))
    }

    /// A file column whose physical type cannot become the table's is
    /// refused, naming the column, the file and both types.
    #[test]
    fn binary_partitions_decode_complete_byte_escape_sequences() {
        assert_eq!(
            partition_binary(r"\u0000\u0001\u0041\u00ff"),
            Some(json!("AAFB/w=="))
        );
        assert_eq!(partition_binary(r"\u00FF"), Some(json!("/w==")));
        assert_eq!(partition_binary(r"\u0001trailing"), None);
        assert_eq!(partition_binary(r"\u000g"), None);
        assert_eq!(partition_binary(r"\u001"), None);
        assert_eq!(partition_binary("abc"), Some(json!("YWJj")));
    }

    #[test]
    fn a_file_column_that_cannot_cast_to_the_table_type_is_refused() {
        use arrow::array::{ArrayRef, Int64Array, RecordBatch, StructArray};
        let inner = Arc::new(Field::new("x", DataType::Int64, true));
        let st = StructArray::from(vec![(
            inner.clone(),
            Arc::new(Int64Array::from(vec![1])) as ArrayRef,
        )]);
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            DataType::Struct(vec![inner].into()),
            true,
        )]));
        let batch = RecordBatch::try_new(file_schema, vec![Arc::new(st) as ArrayRef]).unwrap();
        let table = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let e = conform_to_table(batch, &table, None, &"part-0.parquet")
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("column 'id'") && e.contains("part-0.parquet") && e.contains("Int64"),
            "{e}"
        );
    }

    #[test]
    fn a_nested_cast_cannot_turn_a_nonnull_value_into_null() {
        use arrow::array::{Int64Array, RecordBatch};

        let child = Arc::new(Field::new("value", DataType::Int64, true));
        let input = StructArray::from(vec![(
            child,
            Arc::new(Int64Array::from(vec![Some(128), None])) as ArrayRef,
        )]);
        let file_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            input.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(file_schema, vec![Arc::new(input)]).unwrap();
        let table = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Struct(vec![Field::new("value", DataType::Int8, true)].into()),
            true,
        )]));
        let err = conform_to_table(batch, &table, None, &"old.parquet")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("old.parquet") && err.contains("value"),
            "{err}"
        );
    }

    #[test]
    fn sliced_lists_and_maps_preserve_their_offsets_and_nulls() {
        use arrow::array::{Int64Array, ListArray, StringArray};
        use arrow::buffer::{NullBuffer, OffsetBuffer};

        let values: ArrayRef = Arc::new(StructArray::from(vec![
            (
                Arc::new(Field::new("a", DataType::Int64, true)),
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("b", DataType::Int64, true)),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])) as ArrayRef,
            ),
        ]));
        let target = DataType::Struct(
            vec![
                Field::new("b", DataType::Int64, true),
                Field::new("c", DataType::Int64, true),
            ]
            .into(),
        );
        let offsets = OffsetBuffer::new(vec![0, 1, 2, 3, 4].into());
        let nulls = Some(NullBuffer::from(vec![true, true, false, true]));
        let physical_value = Arc::new(Field::new("element", values.data_type().clone(), true));
        let list: ArrayRef = Arc::new(
            ListArray::try_new(
                physical_value,
                offsets.clone(),
                values.clone(),
                nulls.clone(),
            )
            .unwrap()
            .slice(1, 2),
        );
        let list = conform_column(
            &list,
            &DataType::List(Arc::new(Field::new("item", target.clone(), true))),
        )
        .unwrap();
        let list = list.as_list::<i32>();
        assert_eq!(list.value_offsets(), [1, 2, 3]);
        assert!(list.is_null(1));
        let list_row = list.value(0);
        let list_row = list_row.as_struct();
        assert_eq!(
            list_row
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(0),
            20
        );
        assert!(list_row.column(1).is_null(0));

        let physical_entries = StructArray::from(vec![
            (
                Arc::new(Field::new("key", DataType::Utf8, false)),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("value", values.data_type().clone(), true)),
                values,
            ),
        ]);
        let physical_entry = Arc::new(Field::new(
            "entries",
            physical_entries.data_type().clone(),
            false,
        ));
        let map: ArrayRef = Arc::new(
            MapArray::try_new(physical_entry, offsets, physical_entries, nulls, false)
                .unwrap()
                .slice(1, 2),
        );
        let target_entries = DataType::Struct(
            vec![
                Field::new("keys", DataType::Utf8, false),
                Field::new("values", target, true),
            ]
            .into(),
        );
        let target_map = DataType::Map(
            Arc::new(Field::new("entries", target_entries, false)),
            false,
        );
        let aligned = conform_column(&map, &target_map).unwrap();
        let map = aligned.as_map();
        assert_eq!(map.value_offsets(), [1, 2, 3]);
        assert!(map.is_null(1));
        let entry = map.value(0);
        assert_eq!(entry.column(0).as_string::<i32>().value(0), "b");
        let value = entry.column(1).as_struct();
        assert_eq!(
            value
                .column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(0),
            20
        );
        assert!(value.column(1).is_null(0));
        assert!(Arc::ptr_eq(
            &aligned,
            &conform_column(&aligned, &target_map).unwrap()
        ));
    }

    #[test]
    fn partition_values_come_from_the_log_typed_by_the_schema() {
        let s = schema();
        let cols = vec!["dt".to_string(), "part".to_string(), "region".to_string()];
        let raw = HashMap::from([
            ("dt".to_string(), Some("2026-01-01".to_string())),
            ("part".to_string(), Some("7".to_string())),
            ("region".to_string(), None),
        ]);
        let m = typed_partition_values(&raw, &cols, &s);
        assert_eq!(m["dt"], json!("2026-01-01"));
        assert_eq!(m["part"], json!(7));
        assert_eq!(m["region"], Value::Null);
        let partial = typed_partition_values(&HashMap::new(), &cols[..1], &s);
        assert_eq!(partial["dt"], Value::Null);
        assert!(typed_partition_values(&raw, &[], &s).is_empty());
    }

    #[test]
    fn column_mapping_and_unknown_columns_are_refused() {
        assert!(refuse_column_mapping(None).is_ok());
        assert!(refuse_column_mapping(Some("None".into())).is_ok());
        let err = refuse_column_mapping(Some("Name".into())).unwrap_err();
        assert!(err.to_string().contains("column mapping"), "{err}");
        let s = schema();
        assert!(check_requested(&["id".into(), "p".into()], &s, &["p".into()]).is_ok());
        let err = check_requested(&["nope".into()], &s, &[]).unwrap_err();
        assert!(err.to_string().contains("nope"), "{err}");
        assert_eq!(read_batch_size(0, 5_000), 5_000);
        assert_eq!(read_batch_size(0, 0), 1);
        assert_eq!(read_batch_size(10, 5_000), 10);
    }

    fn conformed_rows(
        partitions: &HashMap<String, Value>,
        requested: Option<&[String]>,
    ) -> Result<Vec<Value>, FaucetError> {
        use arrow::array::{ArrayRef, Int32Array, RecordBatch};
        let file_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let batch = RecordBatch::try_new(
            file_schema,
            vec![Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef],
        )
        .unwrap();
        let s = schema();
        let batch = append_partition_columns(
            batch,
            partitions,
            &s,
            requested,
            &mut PartitionConstants::default(),
        )?;
        let batch = conform_to_table(batch, &s, requested, &"part-0.parquet")?;
        record_batch_to_json(&batch)
    }

    /// WAREHOUSE-L10: the cached, sliced constant columns equal what the
    /// per-batch JSON shim built, for every partition type including null,
    /// across batches of varying length from one file.
    #[test]
    fn cached_partition_columns_equal_the_per_batch_shim() {
        use arrow::array::{ArrayRef, Int32Array, RecordBatch};
        let s = schema();
        let parts = HashMap::from([
            ("dt".to_string(), json!("2026-01-01")),
            ("part".to_string(), json!(7)),
            ("region".to_string(), Value::Null),
        ]);
        let mut constants = PartitionConstants::default();
        for n in [4usize, 2, 4, 9, 1, 9] {
            let file_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
            let batch = RecordBatch::try_new(
                file_schema,
                vec![Arc::new(Int32Array::from((0..n as i32).collect::<Vec<_>>())) as ArrayRef],
            )
            .unwrap();
            let got =
                append_partition_columns(batch.clone(), &parts, &s, None, &mut constants).unwrap();
            let want = append_partition_columns(
                batch,
                &parts,
                &s,
                None,
                &mut PartitionConstants::default(),
            )
            .unwrap();
            assert_eq!(got, want, "n = {n}");
            assert_eq!(got.num_rows(), n);
        }
    }

    #[test]
    fn rows_take_partitions_and_the_table_shape() {
        let parts = HashMap::from([
            ("dt".to_string(), json!("2026-01-01")),
            ("part".to_string(), json!(7)),
        ]);
        let rows = conformed_rows(&parts, None).unwrap();
        assert_eq!(
            rows[0],
            json!({"id": 1, "dt": "2026-01-01", "region": null, "part": 7}),
            "partition values filled, a column the file lacks is null, Int32 read as the table's Int64"
        );

        let cols = vec!["id".to_string(), "dt".to_string()];
        let rows = conformed_rows(&parts, Some(&cols)).unwrap();
        assert_eq!(rows[1], json!({"id": 2, "dt": "2026-01-01"}));

        let cols = vec!["id".to_string(), "region".to_string()];
        let rows = conformed_rows(&HashMap::new(), Some(&cols)).unwrap();
        assert_eq!(
            rows[0],
            json!({"id": 1, "region": null}),
            "a requested column absent from a file is null"
        );
    }

    #[test]
    fn a_partition_value_that_does_not_fit_its_column_fails_the_read() {
        let parts = HashMap::from([("part".to_string(), json!("x"))]);
        assert!(conformed_rows(&parts, None).is_err());
    }

    #[test]
    fn coerce_bool_and_float() {
        assert_eq!(
            coerce_partition_value("true", &DataType::Boolean),
            json!(true)
        );
        assert_eq!(
            coerce_partition_value("1.5", &DataType::Float64),
            json!(1.5)
        );
        assert_eq!(coerce_partition_value("x", &DataType::Int64), json!("x"));
        // Non-parseable values for bool/float columns fall back to a string.
        assert_eq!(
            coerce_partition_value("maybe", &DataType::Boolean),
            json!("maybe")
        );
        assert_eq!(
            coerce_partition_value("nan-ish", &DataType::Float32),
            json!("nan-ish")
        );
        assert_eq!(coerce_partition_value("", &DataType::Utf8), Value::Null);
        for data_type in [
            DataType::Utf8,
            DataType::LargeUtf8,
            DataType::Utf8View,
            DataType::Int32,
            DataType::Date32,
        ] {
            assert_eq!(
                coerce_partition_value(HIVE_MARKER, &data_type),
                json!(HIVE_MARKER)
            );
        }
        assert_eq!(
            coerce_partition_value(
                "2026-01-01 00:00:00",
                &DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into()))
            ),
            json!("2026-01-01T00:00:00.000000Z")
        );
        assert_eq!(
            coerce_partition_value(
                "2026-01-01 10:30:00.5",
                &DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None)
            ),
            json!("2026-01-01T10:30:00.500000")
        );
        assert_eq!(
            coerce_partition_value(
                "2026-01-01T00:00:00.123456Z",
                &DataType::Timestamp(
                    arrow::datatypes::TimeUnit::Microsecond,
                    Some("+02:00".into())
                )
            ),
            json!("2026-01-01T02:00:00.123456+02:00")
        );
        assert_eq!(
            coerce_partition_value(
                "yesterday",
                &DataType::Timestamp(arrow::datatypes::TimeUnit::Second, None)
            ),
            json!("yesterday")
        );
        assert_eq!(
            coerce_partition_value("1.5", &DataType::Decimal128(10, 2)),
            json!("1.50")
        );
        assert_eq!(
            coerce_partition_value("-7", &DataType::Decimal128(10, 2)),
            json!("-7.00")
        );
        assert_eq!(
            coerce_partition_value("1.234", &DataType::Decimal128(10, 2)),
            json!("1.234")
        );
        assert_eq!(
            coerce_partition_value("abc", &DataType::Decimal128(10, 2)),
            json!("abc")
        );
        assert_eq!(
            coerce_partition_value("\u{1}\u{2}\u{3}", &DataType::Binary),
            json!("AQID")
        );
        assert_eq!(
            coerce_partition_value("\u{263a}", &DataType::Binary),
            json!("\u{263a}")
        );
        // A date column keeps the logical string form.
        assert_eq!(
            coerce_partition_value("2026-01-01", &DataType::Date32),
            json!("2026-01-01")
        );
    }

    #[tokio::test]
    async fn source_trait_metadata_methods() {
        use faucet_core::Source;
        let src = DeltaSource::new(DeltaSourceConfig::new("file:///tmp/delta_src_meta"))
            .await
            .unwrap();
        assert_eq!(src.connector_name(), "delta");
        assert_eq!(src.dataset_uri(), "file:///tmp/delta_src_meta");
        assert!(src.config_schema().is_object());
    }

    #[tokio::test]
    async fn fetch_missing_table_errors() {
        use faucet_core::Source;
        let dir = tempfile::tempdir().unwrap();
        let uri = dir
            .path()
            .join("no_such_table")
            .to_string_lossy()
            .into_owned();
        let src = DeltaSource::new(DeltaSourceConfig::new(&uri))
            .await
            .unwrap();
        // `open()` fails (not a Delta table) → mapped to FaucetError::Source.
        let err = src.fetch_with_context(&HashMap::new()).await.unwrap_err();
        assert!(matches!(err, FaucetError::Source(_)), "{err}");
    }
}
