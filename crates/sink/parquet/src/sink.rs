//! Parquet sink executor.

use std::collections::{BTreeSet, HashMap};
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;

use crate::upload::AbortableUpload;
use arrow::datatypes::{DataType, Fields, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use faucet_common_file::write::{FileSink, SinkIdentity, WriteConfig};
use faucet_common_s3::S3Backend;
use faucet_core::driver::{DriverSink, PageWrite, RowPolicy, SinkDriver};
use faucet_core::{CallSlot, FaucetError, Sink as _};
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, local::LocalFileSystem};
use parquet::arrow::AsyncArrowWriter;
use parquet::file::properties::WriterProperties;
use serde_json::Value;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::config::{ParquetDestination, ParquetSinkConfig, SchemaSource};
use crate::schema::infer_schema;

/// A sink that writes JSON records as Apache Parquet files.
///
/// Lazily opens the first writer on the initial `write_batch` call so the
/// schema can be inferred from real records.
///
/// # Single-file vs. rollover finalization
///
/// A Parquet file is only readable once its footer is written, which happens
/// when the writer is *closed*. How that interacts with `flush()` differs by
/// mode:
///
/// * **Rollover / directory / S3 mode** (`max_rows_per_file` or
///   `max_bytes_per_file` set, or an S3 destination): each `flush()` closes the
///   in-flight writer (writing the footer) and the next page opens a fresh,
///   uniquely-named file. Callers that skip the final `flush()` leave the last
///   file's footer unwritten — and on S3 abort the multipart upload — so the
///   trailing file is unreadable.
/// * **Single-file mode** (a fixed `*.parquet` local path with no rollover):
///   every `flush()` publishes a complete file at the path (footer written,
///   fsynced, renamed into place), so the bookmark the pipeline stores after a
///   flush never names rows that are not on disk. The next page reopens the
///   file and copies its rows into a new writer before appending, since a
///   Parquet file cannot be extended in place. Rows written after the last
///   `flush()` are discarded when the sink is dropped; nothing is finalised in
///   `Drop`.
#[deprecated(
    since = "1.3.0",
    note = "use faucet-sink-file (FileSinkConfig with `format: parquet`), or faucet-sink-s3 for S3 locations"
)]
pub struct ParquetSink {
    inner: DriverSink<ParquetDriver>,
}

/// The connector's I/O primitives (RFC 0014).
pub(crate) struct ParquetDriver {
    config: ParquetSinkConfig,
    /// The local file system a `LocalPath` destination writes through, or
    /// `None` for S3.
    store: Option<Arc<dyn ObjectStore>>,
    /// An S3 destination: the shared file sink over the S3 backend (RFC 0013,
    /// #886), which every `Sink` method hands off to.
    remote: Option<FileSink<S3Backend>>,
    /// The directory portion of a `LocalPath` destination (created on `new`),
    /// or `None` for S3.
    local_root: Option<PathBuf>,
    /// Computed once at construction: a fixed `*.parquet` local path with no
    /// rollover thresholds. In this mode every `flush()` publishes the whole
    /// file at that path.
    single_file: bool,
    state: Mutex<WriterState>,
    /// Every local file this sink opened, for the local-output retention GC
    /// (#587). Rollover means one run can create many UUID-named parts, and each
    /// is recorded individually — the GC deletes recorded files, never the
    /// directory holding them. Empty for an S3 destination (nothing local to
    /// collect). See `faucet_core::local_outputs`.
    outputs: faucet_core::LocalOutputLog,
    /// Whether this run opened any writer, so a successful empty run in
    /// single-file mode removes the previous run's file (#753).
    opened: std::sync::atomic::AtomicBool,
}

/// Bookkeeping that mutates as we write.
struct WriterState {
    /// `None` until the first batch of the *current* file arrives. Re-inferred
    /// per file: cleared on every rollover (`close_current`) so a file that is
    /// opened *after* the schema widens (e.g. CDC following an
    /// `ALTER TABLE ADD COLUMN`) re-infers from its own first batch and writes
    /// the new columns. A Parquet file's schema is immutable once the first
    /// batch is written, so widening that appears *within* a single file cannot
    /// be accommodated — only at a file boundary (see `warned_fields`).
    schema: Option<SchemaRef>,
    /// `None` between rollovers and at construction.
    writer: Option<AsyncArrowWriter<AbortableUpload>>,
    /// Rows accepted by the current writer.
    rows_in_current_file: usize,
    /// Total files closed successfully (for diagnostics).
    files_written: usize,
    /// Fields already warned-about as dropped from the *current* file (present
    /// in a record but absent from this file's locked schema). Cleared on every
    /// rollover so a new file re-warns if it still drops fields. Persisting this
    /// across chunks (rather than resetting per `encode_batch`) keeps the
    /// warning to one line per dropped field per file instead of one per page.
    warned_fields: std::collections::HashSet<String>,
    /// Single-file mode: the fixed path holds a file this run published, so the
    /// next write continues it.
    published: bool,
    /// The one-time warning about rewriting the single file was logged.
    warned_rewrite: bool,
    /// Set when writing into the current file failed: the file lost or
    /// duplicated bytes, so it was discarded together with rows already
    /// accepted into it. Every later write and flush fails with this message,
    /// so the run fails and no bookmark moves past those rows.
    poisoned: Option<String>,
    finalization_failure: Option<String>,
}

impl WriterState {
    fn check_poisoned(&self) -> Result<(), FaucetError> {
        if let Some(error) = &self.finalization_failure {
            return Err(FaucetError::Sink(format!(
                "parquet sink: earlier finalization did not succeed ({error}); the run cannot complete"
            )));
        }
        match &self.poisoned {
            Some(msg) => Err(FaucetError::Sink(format!(
                "parquet sink: an earlier write into the current file failed and the file \
                 was discarded ({msg}); the run cannot complete"
            ))),
            None => Ok(()),
        }
    }

    /// Discard the current file after a failed write and refuse everything
    /// after it.
    async fn poison(&mut self, msg: &str) {
        if let Some(writer) = self.writer.take()
            && let Err(e) = writer.into_inner().abort().await
        {
            tracing::warn!(error = %e, "parquet sink: aborting the failed upload also failed");
        }
        self.poisoned = Some(msg.to_string());
    }

    fn settle_finalization(&mut self, result: Result<(), FaucetError>) -> Result<(), FaucetError> {
        self.finalization_failure = result.as_ref().err().map(ToString::to_string);
        result
    }

    fn new() -> Self {
        Self {
            schema: None,
            writer: None,
            rows_in_current_file: 0,
            files_written: 0,
            warned_fields: std::collections::HashSet::new(),
            published: false,
            warned_rewrite: false,
            poisoned: None,
            finalization_failure: None,
        }
    }
}

impl ParquetSink {
    /// Create a new Parquet sink. The underlying object store is built eagerly
    /// so that bad configuration fails fast rather than on first write.
    pub async fn new(config: ParquetSinkConfig) -> Result<Self, FaucetError> {
        Ok(Self {
            inner: DriverSink::new(ParquetDriver::new(config).await?),
        })
    }

    #[cfg(test)]
    fn d(&self) -> &ParquetDriver {
        self.inner.driver()
    }
}

#[async_trait]
impl faucet_core::Sink for ParquetSink {
    faucet_core::forward_sink!(inner);
}

impl ParquetDriver {
    async fn new(config: ParquetSinkConfig) -> Result<Self, FaucetError> {
        config
            .validate()
            .map_err(|e| FaucetError::Config(format!("invalid parquet sink config: {e}")))?;

        // A fixed `foo.parquet` local path combined with a rollover threshold
        // is contradictory: rollover needs multiple files, so the sink falls
        // back to UUID-named files in the *parent* directory and the fixed
        // filename is silently ignored. Warn so the surprise is visible
        // (#78 LOW).
        if let ParquetDestination::LocalPath { path } = &config.destination
            && FsPath::new(path).extension().and_then(|s| s.to_str()) == Some("parquet")
            && (config.max_rows_per_file.is_some() || config.max_bytes_per_file.is_some())
        {
            tracing::warn!(
                path = %path,
                "parquet sink: a fixed '.parquet' path with max_rows_per_file / \
                 max_bytes_per_file set cannot be honoured — rollover writes UUID-named \
                 files into the parent directory and the fixed filename is ignored. Use a \
                 directory destination, or drop the rollover thresholds for a single file."
            );
        }

        let (store, remote, local_root) = match &config.destination {
            ParquetDestination::S3(s3) => (None, Some(build_remote(&config, s3).await?), None),
            ParquetDestination::LocalPath { path } => {
                let (store, root) = build_local_store(path).await?;
                (Some(store), None, Some(root))
            }
        };
        let single_file = compute_single_file_mode(&config);

        Ok(Self {
            config,
            store,
            remote,
            local_root,
            single_file,
            state: Mutex::new(WriterState::new()),
            outputs: faucet_core::LocalOutputLog::new(),
            opened: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Whether the configured destination writes one file per "key" prefix +
    /// uuid (S3 or directory-style local) or to a single fixed file.
    fn single_file_mode(&self) -> bool {
        self.single_file
    }

    /// Build the object_store `Path` for the next file. Each new file gets a
    /// unique UUID-suffixed name unless we're in single-file mode.
    ///
    /// Uses `Path::from_absolute_path` (not `from_filesystem_path`) because
    /// the target file does not exist yet — canonicalize would fail.
    /// Also returns the concrete filesystem path for a local destination (the
    /// `object_store` `Path` is percent-encoded and root-relative, so it is not
    /// a usable filesystem path), which `open_writer` records for the retention
    /// GC. `None` for S3 — there is no local file to collect.
    fn next_object_path(&self) -> Result<(ObjPath, Option<PathBuf>), FaucetError> {
        match &self.config.destination {
            ParquetDestination::LocalPath { path } => {
                let pb = if self.single_file_mode() {
                    PathBuf::from(path)
                } else {
                    let root = self
                        .local_root
                        .as_ref()
                        .expect("local_root set on local dest");
                    root.join(format!("{}.parquet", Uuid::new_v4()))
                };
                let absolute = if pb.is_absolute() {
                    pb.clone()
                } else {
                    std::env::current_dir()
                        .map_err(|e| FaucetError::Sink(format!("could not read cwd: {e}")))?
                        .join(&pb)
                };
                let obj = ObjPath::from_absolute_path(&absolute).map_err(|e| {
                    FaucetError::Sink(format!(
                        "could not encode local path {}: {e}",
                        absolute.display()
                    ))
                })?;
                Ok((obj, Some(absolute)))
            }
            ParquetDestination::S3(_) => Err(s3_writes_through_the_backend()),
        }
    }

    /// The local file system of a `LocalPath` destination.
    fn local_store(&self) -> Result<&Arc<dyn ObjectStore>, FaucetError> {
        self.store
            .as_ref()
            .ok_or_else(s3_writes_through_the_backend)
    }

    fn writer_properties(&self) -> WriterProperties {
        WriterProperties::builder()
            .set_compression(self.config.compression.as_parquet())
            .set_max_row_group_row_count(Some(self.config.row_group_size))
            .build()
    }

    async fn open_writer(
        &self,
        schema: SchemaRef,
        continuing: bool,
    ) -> Result<AsyncArrowWriter<AbortableUpload>, FaucetError> {
        let (obj_path, local_path) = self.next_object_path()?;
        // Provenance for the retention GC (#587), recorded before the writer
        // creates the file so a destination that already held a file of this name
        // is flagged `pre_existing` and never collected. The writer always
        // replaces the whole object, so such a file is `replaced`: previewable,
        // never collected. In rollover mode each part lands here as its own entry.
        if let Some(local) = &local_path
            && !continuing
        {
            self.outputs.record_open_probing_with(local.clone(), true);
        }
        let writer = AbortableUpload::new(self.local_store()?.clone(), obj_path);
        self.opened
            .store(true, std::sync::atomic::Ordering::Relaxed);
        AsyncArrowWriter::try_new(writer, schema, Some(self.writer_properties()))
            .map_err(|e| FaucetError::Sink(format!("could not open parquet writer: {e}")))
    }

    /// Build a `RecordBatch` for `records` against the locked-in schema.
    ///
    /// Unknown fields (present in records but not in schema) are silently
    /// dropped by `arrow_json::Decoder` because we leave `strict_mode` at its
    /// default `false`; we still emit a `tracing::warn!` for visibility. The
    /// schema is re-inferred per file (see `WriterState::schema`), so a field
    /// added between files is *written* in the later file; a field added
    /// *within* a single file genuinely cannot be accommodated (a Parquet
    /// file's schema is immutable mid-stream) and is the case this warning
    /// makes visible. `warned_fields` dedupes the warning to one line per
    /// dropped field per file.
    ///
    /// Type drift (a field whose JSON type disagrees with the schema's
    /// `DataType`) is surfaced as a `FaucetError::Sink` naming the field and
    /// both sides of the mismatch.
    fn encode_batch(
        &self,
        warned_fields: &mut std::collections::HashSet<String>,
        schema: SchemaRef,
        records: &[Value],
    ) -> Result<RecordBatch, FaucetError> {
        let owned = crate::schema::stringify_null_inferred(&schema, records);
        let records = owned.as_deref().unwrap_or(records);
        let unknown = inspect_json_records(&schema, records)?;

        let mut decoder = arrow_json::ReaderBuilder::new(schema.clone())
            .build_decoder()
            .map_err(|e| FaucetError::Sink(format!("could not build json decoder: {e}")))?;

        decoder
            .serialize(records)
            .map_err(|e| classify_decoder_error(&schema, records, e))?;

        let batch = decoder
            .flush()
            .map_err(|e| classify_decoder_error(&schema, records, e))?
            .ok_or_else(|| {
                FaucetError::Sink("json decoder produced no record batch".to_string())
            })?;
        warn_on_unknown_fields(warned_fields, unknown);
        Ok(batch)
    }

    /// Encode + write a single chunk of records, applying row/byte rollover
    /// after the write. Skips entirely on an empty chunk so callers do not
    /// have to guard.
    ///
    /// Splitting this out of `write_batch` lets the public entry point chunk
    /// large pages by `config.batch_size` while keeping the schema /
    /// writer-init / rollover invariants in one place.
    async fn write_chunk(
        &self,
        state: &mut WriterState,
        records: &[Value],
    ) -> Result<usize, FaucetError> {
        if records.is_empty() {
            return Ok(0);
        }
        self.continue_published(state, None).await?;

        if state.schema.is_none() {
            let schema = match &self.config.schema {
                Some(SchemaSource::Explicit {}) => {
                    return Err(FaucetError::Config(
                        "explicit parquet schemas are not supported yet; use inferred".to_string(),
                    ));
                }
                _ => infer_schema(records, self.config.effective_sample_size())?,
            };
            state.schema = Some(schema);
        }
        let schema = state.schema.clone().expect("schema set above");
        let batch = self.encode_batch(&mut state.warned_fields, schema, records)?;
        self.write_record_batch(state, &batch).await
    }

    /// Write an already-built Arrow `RecordBatch` to the current file, opening
    /// the writer lazily on first use and applying row/byte rollover after the
    /// write.
    ///
    /// This is the shared writer tail behind both the JSON path
    /// ([`write_chunk`](Self::write_chunk), which builds the batch from
    /// `serde_json::Value` records via [`encode_batch`](Self::encode_batch))
    /// and the columnar fast path (`write_batch_columnar`, which feeds an
    /// Arrow batch straight in). When `state.schema` is not yet locked in it
    /// is taken from the batch's own schema — the JSON path always sets it
    /// first (from `infer_schema`), so this only fires for the columnar path.
    async fn write_record_batch(
        &self,
        state: &mut WriterState,
        batch: &RecordBatch,
    ) -> Result<usize, FaucetError> {
        state.check_poisoned()?;
        if state.schema.is_none() {
            state.schema = Some(batch.schema());
        }
        let schema = state.schema.clone().expect("schema set above");

        if state.writer.is_none() {
            state.writer = Some(self.open_writer(schema, false).await?);
        }

        let batch_rows = batch.num_rows();

        let estimated_size = {
            let writer = state.writer.as_mut().expect("writer set above");
            if let Err(e) = writer.write(batch).await {
                let msg = format!("parquet write failed: {e}");
                state.poison(&msg).await;
                return Err(FaucetError::Sink(msg));
            }
            let writer = state.writer.as_mut().expect("writer still set");
            // `bytes_written` only counts data already flushed to the
            // underlying sink; `in_progress_size` counts what is still
            // buffered in the active row group. We must sum both to know when
            // a file has reached the user's byte cap, otherwise large
            // partially-buffered row groups can hide indefinitely.
            writer.bytes_written() + writer.in_progress_size()
        };
        state.rows_in_current_file += batch_rows;

        if should_rollover(&self.config, state, estimated_size) {
            tracing::debug!(
                rows = state.rows_in_current_file,
                bytes = estimated_size,
                "Rolling over parquet file"
            );
            self.close_current(state).await?;
        }

        Ok(batch_rows)
    }

    /// Close the current file and sync its publication in single-file mode.
    async fn close_current(&self, state: &mut WriterState) -> Result<(), FaucetError> {
        state.check_poisoned()?;
        if state.writer.is_none() {
            return Ok(());
        }
        state.finalization_failure =
            Some("writer finalization ended without a known outcome".into());
        let writer = state.writer.take().expect("writer checked above");
        let result = async {
            finish_or_abort(writer).await?;
            if self.single_file {
                self.sync_published_file().await?;
            }
            Ok(())
        }
        .await;
        state.settle_finalization(result)?;

        state.files_written += 1;
        state.rows_in_current_file = 0;
        state.schema = None;
        state.warned_fields.clear();
        if self.single_file {
            state.published = true;
        }
        Ok(())
    }

    async fn sync_published_file(&self) -> Result<(), FaucetError> {
        let (_, local) = self.next_object_path()?;
        let path = local.expect("single-file mode is a local path");
        tokio::task::spawn_blocking(move || sync_file_and_dir(&path))
            .await
            .map_err(|e| FaucetError::Sink(format!("parquet fsync task failed: {e}")))?
    }

    /// Single-file mode, after a publish: reopen the fixed path with the
    /// published file's schema and copy its rows into the new writer, so the
    /// next publish holds every row of the run.
    async fn continue_published(
        &self,
        state: &mut WriterState,
        incoming: Option<&arrow::datatypes::Schema>,
    ) -> Result<(), FaucetError> {
        if !self.single_file || !state.published || state.writer.is_some() {
            return Ok(());
        }
        if !state.warned_rewrite {
            state.warned_rewrite = true;
            tracing::warn!(
                "parquet sink: single-file mode rewrites the whole file after every flush, so a \
                 source that bookmarks every page costs time and I/O quadratic in the run's \
                 size; write to a directory (or a `{{part}}` path) instead"
            );
        }
        let path = self
            .next_object_path()?
            .1
            .expect("single-file mode is a local path");
        let (schema_tx, schema_rx) = tokio::sync::oneshot::channel();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<RecordBatch, FaucetError>>(2);
        let reader = tokio::task::spawn_blocking(move || {
            let read_err = |e: &dyn std::fmt::Display| {
                FaucetError::Sink(format!(
                    "parquet: could not reread {} to continue it: {e}",
                    path.display()
                ))
            };
            let opened = std::fs::File::open(&path)
                .map_err(|e| read_err(&e))
                .and_then(|f| {
                    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f)
                        .map_err(|e| read_err(&e))
                });
            let builder = match opened {
                Ok(b) => b,
                Err(e) => {
                    let _ = schema_tx.send(Err(e));
                    return;
                }
            };
            let _ = schema_tx.send(Ok(builder.schema().clone()));
            match builder.build() {
                Ok(batches) => {
                    for batch in batches {
                        if tx.blocking_send(batch.map_err(|e| read_err(&e))).is_err() {
                            return;
                        }
                    }
                }
                Err(e) => {
                    let _ = tx.blocking_send(Err(read_err(&e)));
                }
            }
        });
        let schema = schema_rx
            .await
            .map_err(|_| FaucetError::Sink("parquet: reread task ended early".into()))??;
        if let Some(incoming) = incoming {
            check_column_order(&schema, incoming)?;
        }
        let mut writer = self.open_writer(schema.clone(), true).await?;
        let mut rows = 0;
        while let Some(batch) = rx.recv().await {
            let batch = batch?;
            rows += batch.num_rows();
            writer
                .write(&batch)
                .await
                .map_err(|e| FaucetError::Sink(format!("parquet write failed: {e}")))?;
        }
        reader
            .await
            .map_err(|e| FaucetError::Sink(format!("parquet reread task failed: {e}")))?;
        state.schema = Some(schema);
        state.writer = Some(writer);
        state.rows_in_current_file = rows;
        Ok(())
    }
}

fn check_column_order(
    expected: &arrow::datatypes::Schema,
    incoming: &arrow::datatypes::Schema,
) -> Result<(), FaucetError> {
    if expected.fields().len() != incoming.fields().len()
        || expected
            .fields()
            .iter()
            .zip(incoming.fields())
            .any(|(left, right)| {
                left.name() != right.name() || left.data_type() != right.data_type()
            })
    {
        return Err(FaucetError::Sink(
            "parquet: Arrow column names, order and types must match the open file's schema".into(),
        ));
    }
    Ok(())
}

/// fsync `path` and the directory that holds it, so a published file and its
/// rename survive a crash.
fn sync_file_and_dir(path: &FsPath) -> Result<(), FaucetError> {
    let sync = |p: &FsPath| {
        std::fs::File::open(p)
            .and_then(|f| f.sync_all())
            .map_err(|e| FaucetError::Sink(format!("could not fsync {}: {e}", p.display())))
    };
    sync(path)?;
    match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => sync(dir),
        _ => Ok(()),
    }
}

#[async_trait]
impl SinkDriver for ParquetDriver {
    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        match &self.remote {
            Some(remote) => remote.batch_atomicity(),
            None => self.config.batch_atomicity(),
        }
    }

    /// Derived, plus [`SchemaReport::DropsUnknownFields`](faucet_core::SchemaReport)
    /// for a local destination: fields outside a file's schema are dropped
    /// with a warning. An S3 destination widens the schema instead.
    fn capabilities(&self, _derived: faucet_core::Capabilities) -> faucet_core::Capabilities {
        crate::descriptor::DESCRIPTOR
            .capabilities(&serde_json::to_value(&self.config).unwrap_or(Value::Null))
    }

    fn set_roundtrip_recorder(&self, recorder: Arc<faucet_core::observability::RoundtripRecorder>) {
        if let Some(remote) = &self.remote {
            remote.set_roundtrip_recorder(recorder);
        }
    }

    fn set_call_context(&self, ctx: faucet_core::CallContext) {
        if let Some(remote) = &self.remote {
            remote.set_call_context(ctx);
        }
    }

    fn connector_name(&self) -> &'static str {
        "parquet"
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(ParquetSinkConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        use crate::config::ParquetDestination;
        match &self.config.destination {
            ParquetDestination::LocalPath { path } => format!("file://{path}"),
            ParquetDestination::S3(s3) => format!("s3://{}/{}", s3.bucket, s3.prefix),
        }
    }

    async fn local_outputs(&self) -> Vec<faucet_core::LocalOutput> {
        self.outputs.snapshot()
    }

    async fn write(
        &self,
        _calls: &CallSlot,
        records: &[Value],
        _policy: RowPolicy,
    ) -> Result<PageWrite, FaucetError> {
        Ok(PageWrite::accepted(self.write_records(records).await?))
    }

    /// The Parquet sink writes Arrow `RecordBatch`es natively, so it opts into
    /// the columnar fast path (RFC 0002 / #375): a `parquet -> parquet` chain
    /// can hand batches straight through without materializing
    /// `serde_json::Value` rows.
    #[cfg(feature = "arrow")]
    fn columnar(&self) -> Option<&dyn faucet_core::driver::ColumnarDriver> {
        self.remote
            .as_ref()
            .is_none_or(|r| r.supports_columnar())
            .then_some(self as &dyn faucet_core::driver::ColumnarDriver)
    }

    /// Make buffered output durable.
    ///
    /// In **single-file mode** this publishes the complete file at the fixed
    /// path (footer, fsync, atomic replace); the next page continues it. In
    /// **rollover / directory / S3 mode** this closes the in-flight writer
    /// (writing the footer / completing the S3 multipart) — the next page
    /// opens a fresh file. Rows written after the last `flush()` are not
    /// persisted.
    async fn flush(&self, _calls: &CallSlot) -> Result<(), FaucetError> {
        if let Some(remote) = &self.remote {
            return remote.flush().await;
        }
        let mut state = self.state.lock().await;
        self.close_current(&mut state).await?;
        if self.single_file {
            tracing::debug!("Parquet single-file sink published");
        } else {
            tracing::debug!(files = state.files_written, "Parquet sink flushed");
        }
        Ok(())
    }

    /// A fixed `*.parquet` path must hold exactly this run's output, and an
    /// empty run has no schema to write a valid file from, so a successful run
    /// that wrote no record removes the previous run's file (#753). Rollover,
    /// directory and S3 destinations write a new UUID-named object per file and
    /// have nothing stale at a fixed name. Only reached after a successful,
    /// uncancelled run.
    async fn complete_run(&self, _calls: &CallSlot) -> Result<(), FaucetError> {
        if let Some(remote) = &self.remote {
            return remote.complete_run().await;
        }
        let mut state = self.state.lock().await;
        state.check_poisoned()?;
        if !self.single_file || self.opened.load(std::sync::atomic::Ordering::Relaxed) {
            return Ok(());
        }
        let (obj_path, _) = self.next_object_path()?;
        let store = self.local_store()?;
        state.finalization_failure = Some("empty run cleanup ended without a known outcome".into());
        let result = match object_store::ObjectStoreExt::delete(store, &obj_path).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(FaucetError::Sink(format!(
                "could not remove the previous run's parquet file: {e}"
            ))),
        };
        state.settle_finalization(result)
    }

    /// Preflight probe for `faucet doctor`.
    ///
    /// For a local destination, verifies the target's parent directory exists
    /// and is writable by creating and immediately removing a uniquely-named
    /// temp file there — never touching the user's actual output. For an S3
    /// destination it is the S3 backend's non-mutating `HeadBucket`.
    async fn check(
        &self,
        _calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};

        let path = match (&self.config.destination, &self.remote) {
            (_, Some(remote)) => return remote.check(ctx).await,
            (ParquetDestination::LocalPath { path }, None) => path.clone(),
            (ParquetDestination::S3(_), None) => return Err(s3_writes_through_the_backend()),
        };

        let start = std::time::Instant::now();

        // Mirror `build_store`'s parent-directory derivation: a `.parquet`
        // path is a single file whose parent is the target directory; any
        // other path is itself the (directory) destination.
        let target = FsPath::new(&path);
        let parent = if target.extension().and_then(|e| e.to_str()) == Some("parquet") {
            target.parent().map(|p| p.to_path_buf())
        } else {
            Some(PathBuf::from(&path))
        }
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| PathBuf::from("."));

        if !tokio::fs::try_exists(&parent).await.unwrap_or(false) {
            return Ok(CheckReport::single(Probe::fail_hint(
                "io",
                start.elapsed(),
                format!("parent directory {} does not exist", parent.display()),
                format!(
                    "create the directory {} before running the pipeline",
                    parent.display()
                ),
            )));
        }

        let probe_path = parent.join(format!(".faucet_doctor_probe-{}", Uuid::new_v4()));
        let probe = match tokio::fs::write(&probe_path, b"").await {
            Ok(()) => {
                let _ = tokio::fs::remove_file(&probe_path).await;
                Probe::pass("io", start.elapsed())
            }
            Err(e) => Probe::fail_hint(
                "io",
                start.elapsed(),
                format!("cannot write to directory {}: {e}", parent.display()),
                "ensure the directory is writable by the current user",
            ),
        };
        Ok(CheckReport::single(probe))
    }
}

#[cfg(feature = "arrow")]
#[async_trait]
impl faucet_core::driver::ColumnarDriver for ParquetDriver {
    /// Write an Arrow `RecordBatch` directly, bypassing the
    /// `Value` → `RecordBatch` conversion `write_batch` performs. Routes
    /// through the same `write_record_batch` tail (the private writer path)
    /// so schema inference (from the batch's own schema on first use), lazy
    /// writer open, and row/byte rollover all behave identically to the JSON
    /// path. Returns the number of rows written.
    async fn write_columnar(
        &self,
        _calls: &CallSlot,
        batch: &arrow::record_batch::RecordBatch,
    ) -> Result<usize, FaucetError> {
        if let Some(remote) = &self.remote {
            return remote.write_batch_columnar(batch).await;
        }
        let mut state = self.state.lock().await;
        state.check_poisoned()?;
        if batch.num_rows() == 0 {
            return Ok(0);
        }
        if let Some(schema) = &state.schema {
            check_column_order(schema, batch.schema_ref())?;
        }
        self.continue_published(&mut state, Some(batch.schema_ref()))
            .await?;
        self.write_record_batch(&mut state, batch).await
    }
}

impl ParquetDriver {
    async fn write_records(&self, records: &[Value]) -> Result<usize, FaucetError> {
        if let Some(remote) = &self.remote {
            return remote.write_batch(records).await;
        }
        let mut state = self.state.lock().await;
        state.check_poisoned()?;
        if records.is_empty() {
            return Ok(0);
        }

        // Re-chunk the incoming page when the config asks for it. `batch_size
        // = 0` is the "no batching" sentinel: pass the page straight through.
        // Otherwise we slice into `batch_size`-sized windows and run the
        // existing write path once per chunk. Row/byte rollover logic is
        // applied per chunk and remains independent of `batch_size`.
        let chunk_size = self.config.batch_size;
        let mut total_rows = 0;
        if chunk_size == 0 || records.len() <= chunk_size {
            total_rows += self.write_chunk(&mut state, records).await?;
        } else {
            for chunk in records.chunks(chunk_size) {
                total_rows += self.write_chunk(&mut state, chunk).await?;
            }
        }

        Ok(total_rows)
    }
}

/// Decide whether to start a new file before the current chunk.
///
/// **`max_bytes_per_file` is approximate.** `bytes_written` is an estimate of
/// the *in-memory Arrow* size, checked after a chunk is appended; the actual
/// on-disk Parquet file is typically much smaller (and varies) once column
/// encoding + compression (`compression = Zstd/Snappy/…`) are applied, and
/// rollover happens at chunk granularity rather than mid-chunk. Treat the
/// threshold as a soft target, not a hard byte cap (#78 LOW).
fn should_rollover(cfg: &ParquetSinkConfig, state: &WriterState, bytes_written: usize) -> bool {
    if let Some(max_rows) = cfg.max_rows_per_file
        && state.rows_in_current_file >= max_rows
    {
        return true;
    }
    if let Some(max_bytes) = cfg.max_bytes_per_file
        && bytes_written >= max_bytes
    {
        return true;
    }
    false
}

enum JsonCheck<'schema> {
    Object(HashMap<&'schema str, JsonCheck<'schema>>),
    List(Box<JsonCheck<'schema>>),
    Integer,
    Ignore,
}

enum FieldPathSegment<'value> {
    Key(&'value str),
    Element,
}

impl<'schema> JsonCheck<'schema> {
    fn object(fields: &'schema Fields) -> Self {
        Self::Object(
            fields
                .iter()
                .map(|field| (field.name().as_str(), Self::for_type(field.data_type())))
                .collect(),
        )
    }

    fn for_type(data_type: &'schema DataType) -> Self {
        match data_type {
            DataType::Struct(fields) => Self::object(fields),
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::ListView(field)
            | DataType::LargeListView(field) => match Self::for_type(field.data_type()) {
                Self::Ignore => Self::Ignore,
                check => Self::List(Box::new(check)),
            },
            ty if ty.is_integer() => Self::Integer,
            _ => Self::Ignore,
        }
    }

    fn inspect<'value>(
        &self,
        value: &'value Value,
        path: &mut Vec<FieldPathSegment<'value>>,
        unknown: &mut BTreeSet<String>,
    ) -> Result<(), String> {
        match (self, value) {
            (Self::Object(fields), Value::Object(values)) => {
                for (key, value) in values {
                    path.push(FieldPathSegment::Key(key));
                    if let Some(field) = fields.get(key.as_str()) {
                        field.inspect(value, path, unknown)?;
                    } else {
                        unknown.insert(render_field_path(path));
                    }
                    path.pop();
                }
            }
            (Self::List(check), Value::Array(values)) => {
                path.push(FieldPathSegment::Element);
                for value in values {
                    check.inspect(value, path, unknown)?;
                }
                path.pop();
            }
            (Self::Integer, Value::Number(number))
                if !number.is_i64()
                    && !number.is_u64()
                    && fractional_literal(&number.to_string()) =>
            {
                return Err(render_field_path(path));
            }
            _ => {}
        }
        Ok(())
    }
}

fn render_field_path(path: &[FieldPathSegment<'_>]) -> String {
    let mut rendered = String::new();
    for part in path {
        match part {
            FieldPathSegment::Key(key)
                if key.as_bytes().split_first().is_some_and(|(first, rest)| {
                    (first.is_ascii_alphabetic() || *first == b'_')
                        && rest.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'_')
                }) =>
            {
                if !rendered.is_empty() {
                    rendered.push('.');
                }
                rendered.push_str(key);
            }
            FieldPathSegment::Key(key) => {
                rendered.push('[');
                rendered.push_str(&serde_json::to_string(key).expect("field names serialize"));
                rendered.push(']');
            }
            FieldPathSegment::Element => rendered.push_str("[]"),
        }
    }
    rendered
}

fn fractional_literal(literal: &str) -> bool {
    let (mantissa, exponent) = literal.split_once(['e', 'E']).unwrap_or((literal, "0"));
    let Some(last_nonzero) = mantissa.rfind(|c: char| matches!(c, '1'..='9')) else {
        return false;
    };
    let trailing_zeroes = mantissa[last_nonzero + 1..]
        .bytes()
        .filter(|&b| b == b'0')
        .count();
    let fraction_digits = mantissa
        .split_once('.')
        .map_or(0, |(_, digits)| digits.len());
    let exponent = exponent.parse::<i128>().unwrap_or_else(|_| {
        if exponent.starts_with('-') {
            i128::MIN
        } else {
            i128::MAX
        }
    });
    fraction_digits as i128 - trailing_zeroes as i128 > exponent
}

fn inspect_json_records(
    schema: &arrow::datatypes::Schema,
    records: &[Value],
) -> Result<BTreeSet<String>, FaucetError> {
    let check = JsonCheck::object(schema.fields());
    let mut path = Vec::new();
    let mut unknown = BTreeSet::new();
    for (row, record) in records.iter().enumerate() {
        check
            .inspect(record, &mut path, &mut unknown)
            .map_err(|field| {
                FaucetError::Sink(format!(
                    "parquet chunk row {}: fractional number for integer field {field}",
                    row + 1
                ))
            })?;
    }
    Ok(unknown)
}

fn warn_on_unknown_fields(
    already_warned: &mut std::collections::HashSet<String>,
    unknown: BTreeSet<String>,
) {
    for field in unknown {
        if !already_warned.contains(&field) {
            tracing::warn!(
                field = %field,
                "parquet sink: dropping field absent from this file's schema; it can be written in a later file"
            );
            already_warned.insert(field);
        }
    }
}

/// Whether this decoder error can be a JSON-value ↔ Arrow-schema type
/// conflict. Classified from the error's *variant*, never its rendered text: a
/// substring probe like `msg.contains("type")` matches nearly every arrow
/// message, so an unrelated I/O or memory failure used to be reported as type
/// drift (#654 L28).
fn is_type_conflict(err: &arrow::error::ArrowError) -> bool {
    use arrow::error::ArrowError as E;
    matches!(
        err,
        // `JsonError` is what the arrow-json decoder raises for a value that
        // does not fit the locked field type ("whilst decoding field 'a':
        // expected string got 1"); the other three cover the same conflict
        // reported by the schema/cast/parse layers underneath it.
        E::JsonError(_) | E::SchemaError(_) | E::CastError(_) | E::ParseError(_)
    )
}

/// Map a decoder error to `FaucetError::Sink`. For a type-conflict variant we
/// re-shape it to name both sides of the drift so the user can diagnose it
/// without reading arrow internals; anything else keeps the raw message.
fn classify_decoder_error(
    schema: &SchemaRef,
    records: &[Value],
    err: arrow::error::ArrowError,
) -> FaucetError {
    let msg = err.to_string();
    if is_type_conflict(&err)
        && let Some(field) = guess_drifting_field(schema, records)
    {
        let schema_type = schema
            .field_with_name(&field)
            .map(|f| f.data_type().to_string())
            .unwrap_or_else(|_| "<unknown>".to_string());
        let record_type = sample_field_type(records, &field).unwrap_or("<absent>".to_string());
        return FaucetError::Sink(format!(
            "parquet type drift for field '{field}': schema declares {schema_type}, batch contains {record_type} (raw: {msg})"
        ));
    }
    FaucetError::Sink(format!("parquet encode failed: {msg}"))
}

fn guess_drifting_field(schema: &SchemaRef, records: &[Value]) -> Option<String> {
    for r in records {
        if let Value::Object(map) = r {
            for (k, v) in map {
                let Ok(field) = schema.field_with_name(k) else {
                    continue;
                };
                if !matches_data_type(field.data_type(), v) && !matches!(v, Value::Null) {
                    return Some(k.clone());
                }
            }
        }
    }
    None
}

fn matches_data_type(dt: &arrow::datatypes::DataType, value: &Value) -> bool {
    use arrow::datatypes::DataType as DT;
    match (dt, value) {
        (_, Value::Null) => true,
        (DT::Boolean, Value::Bool(_)) => true,
        (DT::Int64 | DT::Int32 | DT::Int16 | DT::Int8, Value::Number(n)) => n.is_i64(),
        (DT::UInt64 | DT::UInt32 | DT::UInt16 | DT::UInt8, Value::Number(n)) => n.is_u64(),
        (DT::Float64 | DT::Float32, Value::Number(_)) => true,
        (DT::Utf8 | DT::LargeUtf8, Value::String(_)) => true,
        (DT::List(_) | DT::LargeList(_), Value::Array(_)) => true,
        (DT::Struct(_), Value::Object(_)) => true,
        _ => false,
    }
}

fn sample_field_type(records: &[Value], field: &str) -> Option<String> {
    for r in records {
        if let Value::Object(map) = r
            && let Some(v) = map.get(field)
            && !v.is_null()
        {
            return Some(json_value_type_name(v).to_string());
        }
    }
    None
}

fn json_value_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) if n.is_i64() => "integer",
        Value::Number(n) if n.is_u64() => "unsigned integer",
        Value::Number(_) => "float",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Determine single-file mode from the config: a fixed `*.parquet` local path
/// with neither rollover threshold set. Pure helper so the value can be
/// computed once at construction and reused without `&self`.
fn compute_single_file_mode(config: &ParquetSinkConfig) -> bool {
    match &config.destination {
        ParquetDestination::LocalPath { path } => {
            let p = FsPath::new(path);
            p.extension().and_then(|s| s.to_str()) == Some("parquet")
                && config.max_rows_per_file.is_none()
                && config.max_bytes_per_file.is_none()
        }
        ParquetDestination::S3(_) => false,
    }
}

async fn build_local_store(path: &str) -> Result<(Arc<dyn ObjectStore>, PathBuf), FaucetError> {
    let target = FsPath::new(path);
    let parent = if target.extension().and_then(|e| e.to_str()) == Some("parquet") {
        target.parent().map(|p| p.to_path_buf())
    } else {
        Some(target.to_path_buf())
    }
    .unwrap_or_else(|| PathBuf::from("."));

    tokio::fs::create_dir_all(&parent).await.map_err(|e| {
        FaucetError::Sink(format!(
            "could not create directory {}: {e}",
            parent.display()
        ))
    })?;

    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
    Ok((store, parent))
}

fn s3_writes_through_the_backend() -> FaucetError {
    FaucetError::Sink("parquet sink: an S3 destination writes through the S3 backend".into())
}

/// The shared write settings of an S3 destination: uniquely named Parquet
/// objects under `prefix`, one per `flush` or per rollover cap.
pub(crate) fn s3_write_config(
    config: &ParquetSinkConfig,
    s3: &crate::config::ParquetS3Destination,
) -> WriteConfig {
    WriteConfig {
        connector: "parquet sink",
        path_field: "destination.path",
        prefix: s3.prefix.clone(),
        path: None,
        file_extension: ".parquet".into(),
        format: Some(faucet_core::FileFormat::Parquet),
        parquet: faucet_common_file::write::ParquetOptions {
            compression: Some(config.compression.as_codec()),
            row_group_size: config.row_group_size,
            schema: None,
        },
        max_records_per_file: config.max_rows_per_file,
        max_bytes_per_file: config.max_bytes_per_file,
        object_per_flush: true,
        ..WriteConfig::default()
    }
}

/// An S3 destination: a [`FileSink`] over an [`S3Backend`] (RFC 0013, #886).
async fn build_remote(
    config: &ParquetSinkConfig,
    s3: &crate::config::ParquetS3Destination,
) -> Result<FileSink<S3Backend>, FaucetError> {
    if matches!(config.schema, Some(SchemaSource::Explicit {})) {
        return Err(FaucetError::Config(
            "explicit parquet schemas are not supported yet; use inferred".to_string(),
        ));
    }
    let write = s3_write_config(config, s3);
    let mut settings = write.settings()?;
    settings.object_per_write = false;
    let (base, template) = write.object_layout(&settings)?;
    let client = faucet_common_s3::build_client_with(
        s3.region.as_deref(),
        s3.endpoint_url.as_deref(),
        &s3.credentials,
    )
    .await?;
    let backend = S3Backend::builder(client, s3.bucket.clone())
        .concurrency(S3_CONCURRENCY)
        .build(base, &template)?;
    let identity = ParquetS3Identity {
        bucket: s3.bucket.clone(),
        prefix: s3.prefix.clone(),
    };
    FileSink::build(settings, template, Arc::new(backend), identity)
}

/// Objects (and parts) an S3 destination uploads at once.
const S3_CONCURRENCY: usize = 4;

/// What an S3 destination supplies to the shared file sink.
struct ParquetS3Identity {
    bucket: String,
    prefix: String,
}

impl SinkIdentity for ParquetS3Identity {
    fn connector_name(&self) -> &'static str {
        "parquet"
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(ParquetSinkConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        format!("s3://{}/{}", self.bucket, self.prefix)
    }
}

/// Write the footer and complete the upload; when that fails, abort the
/// upload so an S3 multipart's parts are not left behind (billed, invisible).
async fn finish_or_abort(mut writer: AsyncArrowWriter<AbortableUpload>) -> Result<(), FaucetError> {
    if let Err(e) = writer.finish().await {
        if let Err(abort) = writer.into_inner().abort().await {
            tracing::warn!(error = %abort, "parquet sink: aborting the failed upload also failed");
        }
        return Err(FaucetError::Sink(format!(
            "could not close parquet writer: {e}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
