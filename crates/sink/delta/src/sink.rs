//! Delta Lake sink executor.
//!
//! Lazily opens (or creates) the target Delta table on the first `write_batch`
//! so the schema can be inferred from real records, then appends via
//! delta-rs's low-level [`RecordBatchWriter`] — one Delta commit per
//! [`flush`](faucet_core::Sink::flush). No datafusion is pulled in.
//!
//! ## Flush / commit contract
//!
//! `RecordBatchWriter` buffers written batches into parquet in memory; the
//! Delta transaction is only committed by `flush_and_commit`. The pipeline
//! calls [`flush`](faucet_core::Sink::flush) after every bookmark-carrying
//! page, so each page becomes its own atomic Delta commit. **A dropped sink
//! that never `flush`es loses the buffered, uncommitted batch** — the same
//! contract as the Parquet sink.

use std::collections::HashSet;

use async_trait::async_trait;
use deltalake::DeltaTable;
use deltalake::arrow::datatypes::SchemaRef;
use deltalake::arrow::json::ReaderBuilder;
use deltalake::arrow::record_batch::RecordBatch;
use deltalake::kernel::StructType;
use deltalake::kernel::engine::arrow_conversion::TryIntoKernel;
use deltalake::operations::create::CreateBuilder;
use deltalake::writer::{DeltaWriter, RecordBatchWriter};
use faucet_common_delta::convert::infer_delta_schema;
use faucet_core::CallExt as _;
use faucet_core::driver::{DriverSink, PageWrite, RowPolicy, SinkDriver};
use faucet_core::{CallSlot, FaucetError, WriteMode};
use serde_json::Value;
use tokio::sync::Mutex;

use crate::config::DeltaSinkConfig;

/// A sink that appends JSON records to an Apache Delta Lake table.
pub struct DeltaSink {
    inner: DriverSink<DeltaDriver>,
}

/// The connector's I/O primitives (RFC 0014).
pub(crate) struct DeltaDriver {
    config: DeltaSinkConfig,
    state: Mutex<SinkState>,
}

/// Mutable per-run state, guarded by a `Mutex` so `write_batch(&self, …)` can
/// mutate the open table / writer.
struct SinkState {
    /// The open Delta table, established on first write. Advanced in place by
    /// each `flush_and_commit`.
    table: Option<DeltaTable>,
    /// The record-batch writer bound to `table`. Rebuilt after a table (re)open.
    writer: Option<RecordBatchWriter>,
    /// The Arrow schema locked in on first write; every subsequent batch is
    /// decoded against it. A record that diverges fails the batch (v1: no
    /// schema evolution).
    schema: Option<SchemaRef>,
    /// `schema` in the workspace's Arrow, for the integer-column check.
    integral: Option<arrow::datatypes::SchemaRef>,
    /// Fields warned-about as dropped (present in a record, absent from the
    /// locked schema). Deduped to one line per field per run.
    warned_fields: HashSet<String>,
    /// Whether any batch has been buffered since the last commit (so `flush`
    /// can skip a no-op commit).
    pending: bool,
    /// Set when a buffered write failed: the writer may hold part of the
    /// failed page, so nothing more is written or committed this run.
    poisoned: Option<String>,
}

impl SinkState {
    fn new() -> Self {
        Self {
            table: None,
            writer: None,
            schema: None,
            integral: None,
            warned_fields: HashSet::new(),
            pending: false,
            poisoned: None,
        }
    }

    /// Fail when an earlier buffered write failed (#862 L-115).
    fn check_poisoned(&self) -> Result<(), FaucetError> {
        match &self.poisoned {
            Some(cause) => Err(FaucetError::Sink(format!(
                "delta: an earlier write failed ({cause}), so nothing more is written or \
                 committed this run — the uncommitted rows are dropped and replayed on resume"
            ))),
            None => Ok(()),
        }
    }

    /// Drop the writer and everything it buffered, and refuse further work.
    fn poison(&mut self, cause: &FaucetError) {
        self.writer = None;
        self.pending = false;
        self.poisoned = Some(cause.to_string());
    }
}

impl DeltaSink {
    /// Build a new Delta sink. Validates config eagerly; the table is opened
    /// lazily on the first write.
    pub async fn new(config: DeltaSinkConfig) -> Result<Self, FaucetError> {
        Ok(Self {
            inner: DriverSink::new(DeltaDriver::new(config)?),
        })
    }
}

#[async_trait]
impl faucet_core::Sink for DeltaSink {
    faucet_core::forward_sink!(inner);
}

impl DeltaDriver {
    fn new(config: DeltaSinkConfig) -> Result<Self, FaucetError> {
        config
            .validate()
            .map_err(|e| FaucetError::Config(format!("invalid delta sink config: {e}")))?;
        // Register cloud object-store handlers up front so a bad scheme fails
        // predictably rather than on first write.
        config.connection.register_handlers();
        Ok(Self {
            config,
            state: Mutex::new(SinkState::new()),
        })
    }

    /// Ensure the table + writer + schema are established. An existing table's
    /// own schema is used; the schema is inferred from `records` only when the
    /// table is created.
    async fn ensure_open(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
        records: &[Value],
    ) -> Result<(), FaucetError> {
        if state.schema.is_none() {
            if state.table.is_none() {
                state.table = calls
                    .call_once("open", self.config.connection.open_optional())
                    .await?;
            }
            let schema = match &state.table {
                Some(table) => table
                    .snapshot()
                    .map_err(|e| FaucetError::Sink(format!("delta: table has no snapshot: {e}")))?
                    .snapshot()
                    .arrow_schema(),
                None => infer_delta_schema(records, self.config.effective_sample_size())?,
            };
            state.integral = Some(
                faucet_common_delta::arrow_bridge::schema_from_delta(&schema).map_err(
                    |e| match e {
                        FaucetError::Source(m) => FaucetError::Sink(m),
                        other => other,
                    },
                )?,
            );
            state.schema = Some(schema);
        }
        let schema = state.schema.clone().expect("schema set above");
        let creating = state.table.is_none();
        self.ensure_table_writer(calls, state, &schema).await?;
        if creating {
            // The created table names list elements as Delta does (`element`),
            // not as the inferred schema did (`item`); encode against it.
            let table = state.table.as_ref().expect("table set above");
            let created = table
                .snapshot()
                .map_err(|e| FaucetError::Sink(format!("delta: table has no snapshot: {e}")))?
                .snapshot()
                .arrow_schema();
            state.integral = Some(
                faucet_common_delta::arrow_bridge::schema_from_delta(&created).map_err(
                    |e| match e {
                        FaucetError::Source(m) => FaucetError::Sink(m),
                        other => other,
                    },
                )?,
            );
            state.schema = Some(created);
        }
        Ok(())
    }

    /// Establish the table + record-batch writer for an already-locked `schema`.
    /// Shared by the JSON path ([`ensure_open`](Self::ensure_open), which infers
    /// the schema from records) and the columnar path
    /// ([`write_batch_columnar`](faucet_core::Sink::write_batch_columnar), which
    /// takes it from the incoming `RecordBatch`).
    async fn ensure_table_writer(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
        schema: &SchemaRef,
    ) -> Result<(), FaucetError> {
        if state.table.is_none() {
            let table = calls.call_once("open", self.open_or_create(schema)).await?;
            state.table = Some(table);
        }
        if state.writer.is_none() {
            let table = state.table.as_ref().expect("table set above");
            let writer = RecordBatchWriter::for_table(table).map_err(|e| {
                FaucetError::Sink(format!("delta: could not build record-batch writer: {e}"))
            })?;
            state.writer = Some(writer);
        }
        Ok(())
    }

    /// Open the existing table or create it from the inferred schema.
    async fn open_or_create(&self, schema: &SchemaRef) -> Result<DeltaTable, FaucetError> {
        if let Some(table) = self.config.connection.open_optional().await? {
            return Ok(table);
        }
        if !self.config.create_if_not_missing {
            return Err(FaucetError::Sink(format!(
                "delta: table '{}' does not exist and create_if_not_missing is false",
                self.config.connection.redacted_uri()
            )));
        }
        self.create_table(schema).await
    }

    /// Create a new Delta table from the inferred Arrow schema + partitioning.
    async fn create_table(&self, schema: &SchemaRef) -> Result<DeltaTable, FaucetError> {
        // Every partition column must exist in the record schema.
        for col in &self.config.partition_by {
            if schema.field_with_name(col).is_err() {
                return Err(FaucetError::Sink(format!(
                    "delta: partition column '{col}' not present in the inferred record schema"
                )));
            }
        }

        let delta_schema: StructType = schema.as_ref().try_into_kernel().map_err(|e| {
            FaucetError::Sink(format!(
                "delta: could not convert Arrow schema to Delta: {e}"
            ))
        })?;

        let mut builder = CreateBuilder::new()
            .with_log_store(self.config.connection.log_store()?)
            .with_columns(delta_schema.fields().cloned());
        if !self.config.partition_by.is_empty() {
            builder = builder.with_partition_columns(self.config.partition_by.clone());
        }

        builder.await.map_err(|e| {
            FaucetError::Sink(format!(
                "delta: could not create table '{}': {e}",
                self.config.connection.redacted_uri()
            ))
        })
    }

    /// Decode a chunk of JSON records into a `RecordBatch` against the locked
    /// schema, warning once per dropped unknown field.
    fn encode_batch(
        &self,
        warned_fields: &mut HashSet<String>,
        schema: SchemaRef,
        records: &[Value],
    ) -> Result<RecordBatch, FaucetError> {
        warn_on_unknown_fields(warned_fields, &schema, records);

        let mut decoder = ReaderBuilder::new(schema.clone())
            .build_decoder()
            .map_err(|e| FaucetError::Sink(format!("delta: could not build json decoder: {e}")))?;
        decoder.serialize(records).map_err(|e| {
            FaucetError::Sink(format!("delta: record does not match table schema: {e}"))
        })?;
        decoder
            .flush()
            .map_err(|e| FaucetError::Sink(format!("delta: json decode error: {e}")))?
            .ok_or_else(|| FaucetError::Sink("delta: json decoder produced no batch".to_string()))
    }

    /// Write a page into the buffered writer, `chunk` records per Arrow batch
    /// (`0` = one batch). Every chunk is decoded before any is written, so a
    /// record that does not fit the table fails the page with nothing of it
    /// buffered — the page is all-or-nothing, as `batch_atomicity` reports.
    async fn write_page(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
        records: &[Value],
        chunk: usize,
    ) -> Result<usize, FaucetError> {
        state.check_poisoned()?;
        if records.is_empty() {
            return Ok(0);
        }
        self.ensure_open(calls, state, records).await?;
        let mut rehexed = None;
        if let Some(integral) = &state.integral {
            faucet_core::check_integral(records, integral)
                .map_err(|e| FaucetError::Sink(format!("delta: {e}")))?;
            rehexed = faucet_core::binary_values_for_arrow_json(records, integral)
                .map_err(|e| FaucetError::Sink(format!("delta: {e}")))?;
        }
        let records = rehexed.as_deref().unwrap_or(records);
        let schema = state.schema.clone().expect("schema set");
        let chunk = if chunk == 0 { records.len() } else { chunk };
        let batches = records
            .chunks(chunk)
            .map(|c| self.encode_batch(&mut state.warned_fields, schema.clone(), c))
            .collect::<Result<Vec<_>, _>>()?;
        let mut total = 0;
        for batch in batches {
            total += self.write_encoded(calls, state, batch).await?;
        }
        Ok(total)
    }

    /// Write one decoded batch into the buffered writer.
    async fn write_encoded(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
        batch: RecordBatch,
    ) -> Result<usize, FaucetError> {
        let rows = batch.num_rows();
        let schema = state.schema.clone().expect("schema set");
        self.ensure_table_writer(calls, state, &schema).await?;
        let writer = state.writer.as_mut().expect("writer set");
        let written = match writer.write(batch).within(calls, "write").await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(FaucetError::Sink(format!("delta: write failed: {e}"))),
            Err(spent) => Err(spent),
        };
        if let Err(e) = written {
            state.poison(&e);
            return Err(e);
        }
        state.pending = true;
        self.roll_if_over_target(calls, state).await?;
        Ok(rows)
    }

    /// Commit whatever the writer has buffered, then drop it so the next write
    /// rebuilds a fresh writer against the advanced table.
    ///
    /// Shared by `flush` and [`roll_if_over_target`](Self::roll_if_over_target)
    /// — the two differ only in *when* they fire, not in what a commit is.
    async fn commit_buffered(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
    ) -> Result<(), FaucetError> {
        if !state.pending {
            return Ok(());
        }
        // Take the writer + table out to satisfy the borrow checker, commit,
        // then put the table back and drop the (now-flushed) writer so the next
        // page rebuilds a fresh writer against the advanced table.
        let mut writer = match state.writer.take() {
            Some(w) => w,
            None => return Ok(()),
        };
        let mut table = state
            .table
            .take()
            .ok_or_else(|| FaucetError::Sink("delta: flush without an open table".to_string()))?;
        let committed = match writer
            .flush_and_commit(&mut table)
            .within(calls, "commit")
            .await
        {
            Ok(Ok(version)) => Ok(version),
            Ok(Err(e)) => Err(FaucetError::Sink(format!("delta: commit failed: {e}"))),
            Err(spent) => Err(spent),
        };
        // The writer is gone either way: a failed commit loses the buffered
        // rows, so refuse to carry on as if they had landed.
        let version = committed.inspect_err(|e| state.poison(e))?;
        tracing::debug!(version, uri = %self.config.connection.redacted_uri(), "delta commit");
        state.table = Some(table);
        state.pending = false;
        Ok(())
    }

    /// Commit early once the writer's in-memory parquet buffer reaches
    /// `target_file_size`, bounding peak memory and sizing the output files.
    ///
    /// This is what makes `target_file_size` mean anything (#620). It was
    /// declared and validated but **never read**, because delta-rs's
    /// `RecordBatchWriter` has no target-size knob: it writes exactly one file
    /// per `flush_and_commit`, so file size is governed entirely by *flush
    /// cadence*. Wiring the knob and bounding memory are therefore the same
    /// change.
    ///
    /// Before this, the only flush was at end-of-run — and a bulk source emits
    /// no bookmarks, so peak memory was O(whole dataset) and a large table
    /// could OOM. The cost is a few commits per run instead of one, which is
    /// the trade the knob exists to let an operator make.
    ///
    /// Unset means unbounded, preserving the previous single-commit behaviour
    /// for anyone relying on it.
    async fn roll_if_over_target(
        &self,
        calls: &CallSlot,
        state: &mut SinkState,
    ) -> Result<(), FaucetError> {
        let Some(target) = self.config.target_file_size else {
            return Ok(());
        };
        let buffered = match state.writer.as_ref() {
            Some(w) => w.buffer_len(),
            None => return Ok(()),
        };
        if buffered >= target {
            tracing::debug!(
                buffered,
                target,
                "delta: buffered parquet reached target_file_size; committing early"
            );
            self.commit_buffered(calls, state).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl SinkDriver for DeltaDriver {
    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(DeltaSinkConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "delta"
    }

    /// Backend-call context (#880): the table open, buffered writes and the
    /// commit run through it, once.
    fn call_context(&self) -> faucet_core::CallContext {
        faucet_core::CallContext::new()
            .without_timeout()
            .without_retry()
    }

    fn dataset_uri(&self) -> String {
        self.config.connection.redacted_uri()
    }

    fn write_modes(&self) -> &'static [WriteMode] {
        // Append-only in v1 (mirrors the Iceberg sink). MERGE/upsert is a
        // version-gated follow-up (#317 "Out of scope").
        &[WriteMode::Append]
    }

    /// Fields the table schema lacks are warned about and dropped, and no
    /// `current_schema` is reported, so a drift policy cannot see them.
    fn capabilities(&self, derived: faucet_core::Capabilities) -> faucet_core::Capabilities {
        derived
            .to_builder()
            .schema_report(faucet_core::SchemaReport::DropsUnknownFields)
            .build()
    }

    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};
        let started = std::time::Instant::now();
        // Metadata-only open (no data scan). A reachable store passes whether
        // or not the table exists yet — `create_if_not_missing` handles an
        // absent table at write time.
        let open = calls.call_once("open", self.config.connection.open_optional());
        let probe = match tokio::time::timeout(ctx.timeout, open).await {
            Ok(Ok(_)) => Probe::pass("table", started.elapsed()),
            Ok(Err(e)) => Probe::fail_hint(
                "table",
                started.elapsed(),
                format!("delta sink probe failed: {e}"),
                "Verify table_uri, credentials, and object-store reachability.",
            ),
            Err(_) => Probe::fail_hint(
                "table",
                started.elapsed(),
                format!("delta sink probe timed out after {:?}", ctx.timeout),
                "Check object-store network reachability.",
            ),
        };
        Ok(CheckReport::single(probe))
    }

    async fn write(
        &self,
        calls: &CallSlot,
        records: &[Value],
        _policy: RowPolicy,
    ) -> Result<PageWrite, FaucetError> {
        Ok(PageWrite::accepted(
            self.write_records(calls, records).await?,
        ))
    }

    /// delta-rs writes via `RecordBatchWriter`, so the sink consumes Arrow
    /// batches natively (#375): a `parquet → delta` / `delta → delta` chain
    /// never materializes `Value`.
    #[cfg(feature = "arrow")]
    fn columnar(&self) -> Option<&dyn faucet_core::driver::ColumnarDriver> {
        Some(self)
    }

    async fn flush(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        let mut state = self.state.lock().await;
        state.check_poisoned()?;
        self.commit_buffered(calls, &mut state).await
    }
}

#[cfg(feature = "arrow")]
#[async_trait]
impl faucet_core::driver::ColumnarDriver for DeltaDriver {
    /// Write an Arrow batch straight into the buffered `RecordBatchWriter`,
    /// skipping the `Value → RecordBatch` encode. The schema is locked from the
    /// first batch's own schema (the columnar analogue of inferring it from the
    /// first records); partition columns must be present in the batch (the Delta
    /// source appends them), matching the JSON path's create-table contract.
    async fn write_columnar(
        &self,
        calls: &CallSlot,
        batch: &arrow::record_batch::RecordBatch,
    ) -> Result<usize, FaucetError> {
        if batch.num_rows() == 0 {
            return Ok(0);
        }
        let batch = faucet_common_delta::arrow_bridge::batch_to_delta(batch)?;
        let mut state = self.state.lock().await;
        state.check_poisoned()?;
        if state.schema.is_none() {
            // An existing table's own schema wins (as on the row path): the
            // batch is then projected onto it. Only when the table is to be
            // created is the batch's own schema used.
            if state.table.is_none() {
                state.table = calls
                    .call_once("open", self.config.connection.open_optional())
                    .await?;
            }
            match &state.table {
                Some(table) => {
                    let existing = table
                        .snapshot()
                        .map_err(|e| {
                            FaucetError::Sink(format!("delta: table has no snapshot: {e}"))
                        })?
                        .snapshot()
                        .arrow_schema();
                    state.integral = Some(
                        faucet_common_delta::arrow_bridge::schema_from_delta(&existing).map_err(
                            |e| match e {
                                FaucetError::Source(m) => FaucetError::Sink(m),
                                other => other,
                            },
                        )?,
                    );
                    state.schema = Some(existing);
                }
                None => state.schema = Some(batch.schema()),
            }
        }
        let schema = state.schema.clone().expect("schema set above");
        self.ensure_table_writer(calls, &mut state, &schema).await?;
        // Shape the batch like the locked schema (the row path's behaviour):
        // extra columns are dropped with a WARN, missing nullable ones are
        // nulls, in the table's column order.
        let batch = faucet_common_delta::arrow_bridge::project_to_schema(
            &batch,
            &schema,
            &mut state.warned_fields,
        )?;
        let rows = batch.num_rows();
        let writer = state.writer.as_mut().expect("writer set");
        let written = match writer.write(batch).within(calls, "write").await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(FaucetError::Sink(format!(
                "delta: columnar write failed: {e}"
            ))),
            Err(spent) => Err(spent),
        };
        if let Err(e) = written {
            state.poison(&e);
            return Err(e);
        }
        state.pending = true;
        self.roll_if_over_target(calls, &mut state).await?;
        Ok(rows)
    }
}

impl DeltaDriver {
    async fn write_records(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<usize, FaucetError> {
        if records.is_empty() {
            return Ok(0);
        }
        let mut state = self.state.lock().await;
        self.write_page(calls, &mut state, records, self.config.batch_size)
            .await
    }
}

/// Emit a one-shot warning for each field present in `records` but absent from
/// the locked `schema` (such fields are dropped by the JSON decoder).
fn warn_on_unknown_fields(
    warned_fields: &mut HashSet<String>,
    schema: &SchemaRef,
    records: &[Value],
) {
    // Each distinct key is looked up once per page, not once per record.
    let mut seen: HashSet<&str> = HashSet::new();
    for rec in records {
        if let Value::Object(map) = rec {
            for key in map.keys() {
                if !seen.insert(key.as_str()) {
                    continue;
                }
                if schema.field_with_name(key).is_err() && warned_fields.insert(key.clone()) {
                    tracing::warn!(
                        field = %key,
                        "delta sink: dropping field not present in the table schema"
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::Sink;

    #[test]
    fn a_poisoned_state_drops_the_buffer_and_refuses_more() {
        let mut state = SinkState::new();
        assert!(state.check_poisoned().is_ok());
        state.pending = true;
        state.poison(&FaucetError::Sink("delta: write failed: disk full".into()));
        assert!(!state.pending && state.writer.is_none());
        let err = state.check_poisoned().unwrap_err().to_string();
        assert!(
            err.contains("disk full") && err.contains("replayed"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn trait_metadata_methods() {
        let sink = DeltaSink::new(DeltaSinkConfig::new("file:///tmp/delta_meta"))
            .await
            .unwrap();
        assert_eq!(sink.connector_name(), "delta");
        assert_eq!(sink.dataset_uri(), "file:///tmp/delta_meta");
        assert_eq!(sink.supported_write_modes(), &[WriteMode::Append]);
        assert!(sink.config_schema().is_object());
    }

    #[tokio::test]
    async fn create_table_rejects_missing_partition_column() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("p").to_string_lossy().into_owned();
        let mut cfg = DeltaSinkConfig::new(&uri);
        cfg.partition_by = vec!["nope".into()];
        let sink = DeltaSink::new(cfg).await.unwrap();
        let err = sink
            .write_batch(&[serde_json::json!({"id": 1})])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("partition column"), "{err}");
    }
}
