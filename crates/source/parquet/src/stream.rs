//! Parquet source stream executor.
//!
//! Reads one or more Parquet files (local file, local glob, or S3 object /
//! prefix) and yields each row as a `serde_json::Value::Object`. RecordBatches
//! are streamed and converted incrementally — no whole-file buffering.

use std::collections::HashMap;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use faucet_core::file_format::parquet_io::{RangeRead, RangedParquetReader};
use faucet_core::shard::{HashShard, ShardSpec, parse_hash_shard, plan_hash_shards};
use faucet_core::{FaucetError, Stream, StreamPage};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt as _};
use parquet::arrow::ProjectionMask;
use parquet::arrow::async_reader::ParquetRecordBatchStreamBuilder;
use serde_json::Value;

use crate::config::{ParquetLocation, ParquetS3Config, ParquetSourceConfig};
use crate::convert::record_batch_to_json;

/// A source that reads Parquet files into JSON records.
#[deprecated(
    since = "1.4.0",
    note = "use faucet-source-file (FileSourceConfig with `format: parquet`), or faucet-source-s3 for S3 locations"
)]
pub struct ParquetSource {
    config: ParquetSourceConfig,
    /// Eagerly-constructed object store used for S3 sources. `None` for
    /// local file / glob sources.
    s3_store: Option<Arc<dyn ObjectStore>>,
    /// Shard applied by the cluster coordinator (Mode B). `None` (or a
    /// degenerate single-shard set) reads every resolved file. Stored behind a
    /// `Mutex` so `apply_shard(&self, …)` can record it before streaming.
    applied_shard: Mutex<Option<HashShard>>,
}

impl ParquetSource {
    /// Build a new Parquet source from `config`.
    ///
    /// Performs eager validation (concurrency > 0, mutually exclusive S3
    /// `key`/`prefix`) and pre-builds the S3 client when applicable so it can
    /// be reused across concurrent file reads.
    pub async fn new(config: ParquetSourceConfig) -> Result<Self, FaucetError> {
        // `batch_size == 0` is the "no batching" sentinel — accepted, and
        // means "let the file's native row-group size drive page cadence".
        // See `ParquetSourceConfig::batch_size` for the full contract.
        if config.concurrency == 0 {
            return Err(FaucetError::Config(
                "parquet source: concurrency must be > 0".into(),
            ));
        }
        faucet_core::ParquetReadOptions {
            columns: config.columns.clone(),
        }
        .validate()
        .map_err(|e| match e {
            FaucetError::Config(m) => FaucetError::Config(format!(
                "parquet source: {}",
                m.trim_start_matches("parquet.")
            )),
            other => other,
        })?;

        let s3_store = match &config.source {
            ParquetLocation::S3(s3) => Some(build_s3_store(s3).await?),
            _ => None,
        };

        Ok(Self {
            config,
            s3_store,
            applied_shard: Mutex::new(None),
        })
    }

    /// Resolve the configured `source` into the full (unsharded) list of files.
    ///
    /// For S3 prefix mode this issues a list-objects call. For glob mode this
    /// expands the pattern. The result is sorted for deterministic ordering.
    async fn resolve_all_files(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<FileTarget>, FaucetError> {
        match &self.config.source {
            ParquetLocation::LocalPath { path } => {
                let resolved = substitute(path, context);
                Ok(vec![FileTarget::Local(PathBuf::from(resolved))])
            }
            ParquetLocation::Glob { pattern } => {
                let resolved = substitute(pattern, context);
                expand_glob(&resolved)
            }
            ParquetLocation::S3(s3) => self.resolve_s3_files(s3, context).await,
        }
    }

    /// Resolve the configured `source` into the concrete list of files to read,
    /// narrowed to the applied shard (if any).
    async fn resolve_files(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<FileTarget>, FaucetError> {
        Ok(self.shard_filter(self.resolve_all_files(context).await?))
    }

    /// Retain only the files belonging to the applied shard (hash of the
    /// file's display path modulo `shards`). A no-op when no shard is applied.
    /// Every worker resolves the same sorted file list and hashes the same
    /// deterministic path strings, so the partition is disjoint and complete.
    fn shard_filter(&self, targets: Vec<FileTarget>) -> Vec<FileTarget> {
        match self.shard_member() {
            Some(member) => targets
                .into_iter()
                .filter(|t| member.contains(&t.display()))
                .collect(),
            None => targets,
        }
    }

    fn shard_member(&self) -> Option<HashShard> {
        *self.applied_shard.lock().expect("shard mutex poisoned")
    }

    async fn resolve_s3_files(
        &self,
        s3: &ParquetS3Config,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<FileTarget>, FaucetError> {
        match (&s3.key, &s3.prefix) {
            (Some(_), Some(_)) => Err(FaucetError::Config(
                "parquet source: S3 config cannot set both `key` and `prefix`".into(),
            )),
            (None, None) => Err(FaucetError::Config(
                "parquet source: S3 config requires one of `key` or `prefix`".into(),
            )),
            (Some(key), None) => {
                let key = substitute(key, context);
                Ok(vec![FileTarget::S3(faucet_core::object_path(&key))])
            }
            (None, Some(prefix)) => {
                let prefix = substitute(prefix, context);
                let store = self.s3_store.as_ref().ok_or_else(|| {
                    FaucetError::Source("parquet source: S3 store not initialised".into())
                })?;
                list_s3_prefix(store.as_ref(), &prefix).await
            }
        }
    }

    /// Read a single resolved file, returning the rows it yields plus the
    /// Arrow schema used to decode it (so the caller can detect divergence
    /// across multiple files).
    async fn read_file(&self, target: &FileTarget) -> Result<FileOutput, FaucetError> {
        let display = target.display();
        match target {
            FileTarget::Local(path) => {
                let file = tokio::fs::File::open(path).await.map_err(|e| {
                    FaucetError::Source(format!("failed to open parquet file '{display}': {e}"))
                })?;
                self.decode(file, &display).await
            }
            FileTarget::S3(path) => {
                let reader = self.s3_reader(path, &display).await?;
                self.decode(reader, &display).await
            }
        }
    }

    /// A ranged reader over an S3 object, every read pinned to the ETag the
    /// `head` saw, so an object replaced mid-read fails instead of mixing row
    /// groups from two versions.
    async fn s3_reader(
        &self,
        path: &object_store::path::Path,
        display: &str,
    ) -> Result<RangedParquetReader<PinnedRange>, FaucetError> {
        let store = self.s3_store.as_ref().ok_or_else(|| {
            FaucetError::Source("parquet source: S3 store not initialised".into())
        })?;
        let meta = store.head(path).await.map_err(|e| {
            FaucetError::Source(format!("failed to stat parquet object '{display}': {e}"))
        })?;
        Ok(RangedParquetReader::new(
            PinnedRange {
                store: store.clone(),
                path: path.clone(),
                etag: meta.e_tag,
            },
            meta.size,
            display,
        ))
    }

    async fn decode<R>(&self, reader: R, display: &str) -> Result<FileOutput, FaucetError>
    where
        R: parquet::arrow::async_reader::AsyncFileReader + Send + Unpin + 'static,
    {
        let TargetStream {
            mut batches,
            output_schema,
            ..
        } = self.build_batch_stream(reader, display).await?;

        let mut rows: Vec<Value> = Vec::new();
        while let Some(batch) = batches.next().await {
            let batch = batch.map_err(|e| {
                FaucetError::Source(format!("parquet decode error in '{display}': {e}"))
            })?;
            let batch_rows = record_batch_to_json(&batch)?;
            rows.extend(batch_rows);
        }

        Ok(FileOutput {
            path: display.to_string(),
            rows,
            arrow_schema: output_schema,
        })
    }

    /// Build a per-file Arrow `RecordBatch` stream from a low-level
    /// `AsyncFileReader`. Applies the configured projection and `batch_size`
    /// hint. A zero size uses the largest row group in the footer.
    ///
    /// Used by both [`decode`](Self::decode) (which materialises all rows
    /// into a `FileOutput`) and [`stream_pages`](
    /// faucet_core::Source::stream_pages) (which yields one `StreamPage`
    /// per `RecordBatch`).
    async fn build_batch_stream<R>(
        &self,
        reader: R,
        display: &str,
    ) -> Result<TargetStream, FaucetError>
    where
        R: parquet::arrow::async_reader::AsyncFileReader + Send + Unpin + 'static,
    {
        let mut builder = ParquetRecordBatchStreamBuilder::new(reader)
            .await
            .map_err(|e| {
                FaucetError::Source(format!(
                    "failed to read parquet metadata for '{display}': {e}"
                ))
            })?;

        let batch_size = if self.config.batch_size == 0 {
            builder
                .metadata()
                .row_groups()
                .iter()
                .try_fold(1, |max, group| {
                    let rows = usize::try_from(group.num_rows()).map_err(|_| {
                        FaucetError::Source(format!(
                            "invalid parquet row group size in '{display}'"
                        ))
                    })?;
                    Ok::<_, FaucetError>(max.max(rows))
                })?
        } else {
            self.config.batch_size
        };
        builder = builder.with_batch_size(batch_size);

        if let Some(cols) = self.config.columns.as_deref() {
            let parquet_schema = builder.parquet_schema();
            validate_projection(cols, parquet_schema, display)?;
            let mask = ProjectionMask::columns(parquet_schema, cols.iter().map(String::as_str));
            builder = builder.with_projection(mask);
        }

        let full_schema = builder.schema().clone();

        let stream = builder.build().map_err(|e| {
            FaucetError::Source(format!(
                "failed to build parquet stream for '{display}': {e}"
            ))
        })?;

        Ok(TargetStream {
            full_schema,
            output_schema: stream.schema().clone(),
            batches: Box::pin(stream),
        })
    }

    async fn open_target_stream(
        &self,
        target: &FileTarget,
        display: &str,
    ) -> Result<TargetStream, FaucetError> {
        match target {
            FileTarget::Local(path) => {
                let file = tokio::fs::File::open(path).await.map_err(|e| {
                    FaucetError::Source(format!("failed to open parquet file '{display}': {e}"))
                })?;
                self.build_batch_stream(file, display).await
            }
            FileTarget::S3(path) => {
                let reader = self.s3_reader(path, display).await?;
                self.build_batch_stream(reader, display).await
            }
        }
    }

    async fn preflight(
        &self,
        targets: Vec<FileTarget>,
    ) -> Result<Vec<(FileTarget, arrow::datatypes::SchemaRef)>, FaucetError> {
        let member = self.shard_member();
        let mut selected = Vec::new();
        let mut reference: Option<(String, arrow::datatypes::SchemaRef)> = None;
        // Footers are opened `concurrency` at a time (a 20,000-file glob
        // otherwise pays one round trip per file before the first row); results
        // are taken in file order, so the reference schema, the mismatch error
        // and the shard selection are unchanged, and each opened stream is
        // dropped right after its schemas are read (memory is bounded by
        // `concurrency`, not by the file count).
        let mut opened_all = futures::stream::iter(targets)
            .map(|target| async move {
                let display = target.display();
                let opened = self.open_target_stream(&target, &display).await;
                (target, display, opened)
            })
            .buffered(self.config.concurrency.max(1));
        while let Some((target, display, opened)) = opened_all.next().await {
            let opened = opened?;
            if let Some((first_path, first_schema)) = &reference {
                if first_schema.fields() != opened.output_schema.fields() {
                    return Err(FaucetError::Source(schema_mismatch_message_pair(
                        first_path,
                        first_schema,
                        &display,
                        &opened.output_schema,
                    )));
                }
            } else {
                reference = Some((display.clone(), opened.output_schema));
            }
            if member.is_none_or(|member| member.contains(&display)) {
                selected.push((target, opened.full_schema));
            }
        }
        Ok(selected)
    }

    async fn open_checked(
        &self,
        target: &FileTarget,
        expected: &arrow::datatypes::SchemaRef,
        display: &str,
    ) -> Result<BatchStream, FaucetError> {
        let opened = self.open_target_stream(target, display).await?;
        if expected.fields() != opened.full_schema.fields() {
            let before = format!("{display} before reopening");
            return Err(FaucetError::Source(schema_mismatch_message_pair(
                &before,
                expected,
                display,
                &opened.full_schema,
            )));
        }
        Ok(opened.batches)
    }
}

struct TargetStream {
    full_schema: arrow::datatypes::SchemaRef,
    output_schema: arrow::datatypes::SchemaRef,
    batches: BatchStream,
}

/// Byte ranges of one object, each read carrying the ETag the `head` saw as
/// `If-Match`.
struct PinnedRange {
    store: Arc<dyn ObjectStore>,
    path: object_store::path::Path,
    etag: Option<String>,
}

impl PinnedRange {
    /// One pinned `get` of `range` (shared by both read paths).
    async fn get_pinned(
        &self,
        range: std::ops::Range<u64>,
    ) -> Result<faucet_core::file_format::parquet_io::Bytes, FaucetError> {
        let opts = object_store::GetOptions {
            if_match: self.etag.clone(),
            range: Some(object_store::GetRange::Bounded(range)),
            ..Default::default()
        };
        let err = |e: object_store::Error| match e {
            object_store::Error::Precondition { .. } => FaucetError::Source(format!(
                "parquet object '{}' was replaced while it was being read (its ETag no \
                 longer matches); rerun to read the new version",
                self.path
            )),
            e => FaucetError::Source(format!("parquet object '{}': {e}", self.path)),
        };
        let got = self.store.get_opts(&self.path, opts).await.map_err(err)?;
        got.bytes().await.map_err(err)
    }
}

impl RangeRead for PinnedRange {
    fn read_range(
        &mut self,
        range: std::ops::Range<u64>,
    ) -> futures::future::BoxFuture<
        '_,
        Result<faucet_core::file_format::parquet_io::Bytes, FaucetError>,
    > {
        use futures::FutureExt as _;
        async move { self.get_pinned(range).await }.boxed()
    }

    /// Merged ranges run `RANGE_CONCURRENCY` at a time, each with the ETag
    /// pin, so an object replaced mid-read still fails the read.
    fn read_ranges(
        &mut self,
        ranges: Vec<std::ops::Range<u64>>,
    ) -> futures::future::BoxFuture<
        '_,
        Result<Vec<faucet_core::file_format::parquet_io::Bytes>, FaucetError>,
    > {
        use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _};
        let this = &*self;
        async move {
            futures::stream::iter(ranges)
                .map(|range| this.get_pinned(range))
                .buffered(faucet_core::file_format::ranges::RANGE_CONCURRENCY)
                .try_collect()
                .await
        }
        .boxed()
    }
}

/// Boxed Arrow `RecordBatch` stream returned by
/// [`ParquetSource::build_batch_stream`].
type BatchStream =
    Pin<Box<dyn futures::Stream<Item = parquet::errors::Result<arrow::array::RecordBatch>> + Send>>;

#[async_trait]
impl faucet_core::Source for ParquetSource {
    async fn fetch_with_context(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let targets = self.resolve_files(context).await?;

        tracing::info!(files = targets.len(), "Parquet source resolved files");

        if targets.is_empty() {
            return Ok(Vec::new());
        }

        let concurrency = self.config.concurrency.max(1);

        // `buffered` (NOT `buffer_unordered`) so decoded files come back in the
        // deterministic order `resolve_files` sorted them into — concurrency is
        // unchanged (up to `concurrency` reads in flight), only the result order
        // is pinned. This keeps eager-fetch row order stable and makes the
        // schema-mismatch error name a deterministic (first, other) pair (F42).
        let outputs: Vec<FileOutput> = stream::iter(targets)
            .map(|target| async move {
                let out = self.read_file(&target).await?;
                tracing::debug!(file = %out.path, rows = out.rows.len(), "Parquet file decoded");
                Ok::<FileOutput, FaucetError>(out)
            })
            .buffered(concurrency)
            .try_collect()
            .await?;

        if outputs.len() > 1 {
            let first = &outputs[0];
            for other in &outputs[1..] {
                if first.arrow_schema.fields() != other.arrow_schema.fields() {
                    return Err(FaucetError::Source(schema_mismatch_message(first, other)));
                }
            }
        }

        let total: usize = outputs.iter().map(|o| o.rows.len()).sum();
        let mut all = Vec::with_capacity(total);
        for out in outputs {
            all.extend(out.rows);
        }

        tracing::info!(total_records = all.len(), "Parquet source fetch complete");
        Ok(all)
    }

    /// Stream RecordBatches from each resolved file, yielding one
    /// [`StreamPage`] per Arrow `RecordBatch` so client-side memory is
    /// bounded at `O(batch_size * row_width)` regardless of total file size.
    ///
    /// The trait-level `batch_size` argument is ignored in favour of
    /// [`ParquetSourceConfig::batch_size`] — the config is the user-facing
    /// knob the README documents, and routing the pipeline-supplied hint
    /// through it would silently override an explicit config value.
    ///
    /// **Cadence:**
    /// - `batch_size > 0` — passed to
    ///   [`ParquetRecordBatchStreamBuilder::with_batch_size`]. Arrow may
    ///   emit a *smaller* batch at row-group boundaries, so an emitted page
    ///   can be smaller than `batch_size`.
    /// - `batch_size == 0` — emit one page for each nonempty row group.
    ///
    /// **Multi-file scans** (glob / S3 prefix) iterate sequentially in
    /// sorted order. The first file's projected Arrow schema is the reference; any
    /// subsequent file with a different schema surfaces as
    /// [`FaucetError::Source`] naming both paths and the first diverging
    /// field — matching the eager `fetch_with_context` behaviour. The full
    /// schema of each reopened target must also match its preflight schema.
    ///
    /// Every page carries `bookmark: None` — the Parquet source has no
    /// incremental-replication mode.
    fn stream_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        Box::pin(async_stream::try_stream! {
            // Resolve the FULL file set first: schema validation must cover
            // every file even under Mode B sharding, then only this shard's
            // subset is streamed. Validating just the shard's files would let
            // a cross-shard schema mismatch slip through (each worker would
            // see an internally-consistent subset) and silently mix shapes
            // downstream — the exact failure the unsharded path rejects.
            let all_targets = self.resolve_all_files(context).await?;
            let resolved = all_targets.len();
            let targets = self.preflight(all_targets).await?;
            tracing::info!(files = targets.len(), resolved, "Parquet source resolved files");

            let mut total_records = 0usize;
            let mut total_pages = 0usize;
            for (target, expected) in &targets {
                let display = target.display();
                let mut batches = self.open_checked(target, expected, &display).await?;
                while let Some(batch) = batches.next().await {
                    let batch = batch.map_err(|e| {
                        FaucetError::Source(format!(
                            "parquet decode error in '{display}': {e}"
                        ))
                    })?;
                    let rows = record_batch_to_json(&batch)?;
                    if rows.is_empty() {
                        continue;
                    }
                    total_records += rows.len();
                    total_pages += 1;
                    yield StreamPage { records: rows, bookmark: None };
                }
            }

            tracing::info!(
                pages = total_pages,
                total_records,
                batch_size = self.config.batch_size,
                "Parquet source stream complete",
            );
        })
    }

    /// The Parquet source natively produces Arrow `RecordBatch`es, so it opts
    /// into the columnar fast path (RFC 0002 / #375). A `parquet -> parquet`
    /// chain can then move batches end-to-end without materializing
    /// `serde_json::Value` rows.
    #[cfg(feature = "arrow")]
    fn supports_columnar(&self) -> bool {
        true
    }

    /// Stream Arrow `RecordBatch`es directly, one
    /// [`ColumnarPage`](faucet_core::columnar::ColumnarPage) per batch. Mirrors
    /// [`stream_pages`](faucet_core::Source::stream_pages) exactly — same file
    /// resolution, same up-front cross-file schema validation, same file-by-file
    /// iteration — but skips the `RecordBatch` → JSON conversion entirely.
    ///
    /// Every page carries `bookmark: None` (the Parquet source has no
    /// incremental-replication mode). Empty batches are skipped.
    #[cfg(feature = "arrow")]
    fn stream_batches<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<
        Box<
            dyn Stream<Item = Result<faucet_core::columnar::ColumnarPage, FaucetError>> + Send + 'a,
        >,
    > {
        Box::pin(async_stream::try_stream! {
            // Resolve the FULL file set first: schema validation must cover
            // every file even under Mode B sharding, then only this shard's
            // subset is streamed. Validating just the shard's files would let
            // a cross-shard schema mismatch slip through (each worker would
            // see an internally-consistent subset) and silently mix shapes
            // downstream — the exact failure the unsharded path rejects.
            let all_targets = self.resolve_all_files(context).await?;
            let resolved = all_targets.len();
            let targets = self.preflight(all_targets).await?;
            tracing::info!(files = targets.len(), resolved, "Parquet source resolved files");

            let mut total_records = 0usize;
            let mut total_pages = 0usize;
            for (target, expected) in &targets {
                let display = target.display();
                let mut batches = self.open_checked(target, expected, &display).await?;
                while let Some(batch) = batches.next().await {
                    let batch = batch.map_err(|e| {
                        FaucetError::Source(format!(
                            "parquet decode error in '{display}': {e}"
                        ))
                    })?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    total_records += batch.num_rows();
                    total_pages += 1;
                    yield faucet_core::columnar::ColumnarPage { batch, bookmark: None };
                }
            }

            tracing::info!(
                pages = total_pages,
                total_records,
                batch_size = self.config.batch_size,
                "Parquet source columnar stream complete",
            );
        })
    }

    fn connector_name(&self) -> &'static str {
        "parquet"
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(ParquetSourceConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        use crate::config::ParquetLocation;
        match &self.config.source {
            ParquetLocation::LocalPath { path } => format!("file://{path}"),
            ParquetLocation::Glob { pattern } => format!("file://{pattern}"),
            ParquetLocation::S3(s3) => match (&s3.key, &s3.prefix) {
                (Some(k), _) => format!("s3://{}/{}", s3.bucket, k),
                (_, Some(p)) => format!("s3://{}/{}", s3.bucket, p),
                _ => format!("s3://{}", s3.bucket),
            },
        }
    }

    /// The Parquet source is always shardable: any resolved file set (glob or
    /// S3 prefix) can be split by hash-of-path. Sharding only takes effect when
    /// the cluster coordinator calls `apply_shard`; a plain `faucet run` reads
    /// every file. A single-file source still enumerates — the extra shards
    /// simply resolve to zero files.
    fn is_shardable(&self) -> bool {
        true
    }

    /// Enumerate `target` hash-modulo shards. Each shard `i` will read the
    /// files whose path hashes to `i (mod target)`. No I/O: the partition is
    /// defined by the hash function, so enumeration is cheap and stable as new
    /// files appear. `target <= 1` yields a single whole-dataset shard.
    async fn enumerate_shards(&self, target: usize) -> Result<Vec<ShardSpec>, FaucetError> {
        Ok(plan_hash_shards(target))
    }

    /// Narrow this source to one hash-modulo shard. The whole-dataset shard
    /// clears any filter (reads every file).
    async fn apply_shard(&self, shard: &ShardSpec) -> Result<(), FaucetError> {
        *self.applied_shard.lock().expect("shard mutex poisoned") =
            parse_hash_shard(shard, "parquet")?;
        Ok(())
    }
}

/// Per-file decode output, kept around long enough to validate cross-file
/// schema consistency.
struct FileOutput {
    path: String,
    rows: Vec<Value>,
    arrow_schema: arrow::datatypes::SchemaRef,
}

/// Resolved file location ready for reading.
#[derive(Debug, Clone)]
enum FileTarget {
    Local(PathBuf),
    S3(ObjectPath),
}

impl FileTarget {
    fn display(&self) -> String {
        match self {
            FileTarget::Local(p) => p.display().to_string(),
            FileTarget::S3(p) => format!("s3://{p}"),
        }
    }
}

/// Apply context substitution only when there is something to substitute.
fn substitute(template: &str, context: &HashMap<String, Value>) -> String {
    if context.is_empty() {
        template.to_string()
    } else {
        faucet_core::util::substitute_context(template, context)
    }
}

/// Expand a glob pattern into a sorted list of local file paths.
fn expand_glob(pattern: &str) -> Result<Vec<FileTarget>, FaucetError> {
    let entries = glob::glob(pattern)
        .map_err(|e| FaucetError::Config(format!("invalid glob '{pattern}': {e}")))?;

    let mut paths = Vec::new();
    for entry in entries {
        let p = entry
            .map_err(|e| FaucetError::Source(format!("glob entry error for '{pattern}': {e}")))?;
        if p.is_file() && !is_file_sink_side_path(&p) {
            paths.push(p);
        }
    }
    paths.sort();
    Ok(paths.into_iter().map(FileTarget::Local).collect())
}

/// Whether `p` is a file sink's unfinished or hidden output: a scratch file,
/// or anything under a `.faucet-overwrite-…` directory (swap areas, the
/// commit ledger and lock, writers' scratch directories).
fn is_file_sink_side_path(p: &std::path::Path) -> bool {
    p.components().any(|c| {
        c.as_os_str()
            .to_str()
            .is_some_and(|n| n.starts_with(".faucet-overwrite-") || n.contains(".faucet-tmp"))
    })
}

/// List S3 objects under `prefix` and turn them into `FileTarget::S3` entries.
async fn list_s3_prefix(
    store: &dyn ObjectStore,
    prefix: &str,
) -> Result<Vec<FileTarget>, FaucetError> {
    // `object_store` matches a list prefix by whole path segments, while an
    // S3 key prefix is a plain string prefix (`events/2024-10` selects
    // `events/2024-10-01.parquet`). List the directory the prefix sits in and
    // keep the keys that start with it. Keys never start with `/`, so a
    // leading one (`/events/`) is dropped, as `object_store` paths drop it.
    let prefix = prefix.trim_start_matches('/');
    let base = listing_base(prefix);
    let base_path = (!base.is_empty()).then(|| faucet_core::object_path(base));

    let mut listing = store.list(base_path.as_ref());
    let mut keys = Vec::new();
    while let Some(item) = listing.next().await {
        let meta = item.map_err(|e| {
            FaucetError::Source(format!("S3 list error for prefix '{prefix}': {e}"))
        })?;
        if meta.location.as_ref().starts_with(prefix)
            && is_data_object(meta.location.as_ref(), meta.size, prefix)
        {
            keys.push(meta.location);
        }
    }
    keys.sort();
    Ok(keys.into_iter().map(FileTarget::S3).collect())
}

/// The directory part of an S3 key prefix (everything up to its last `/`),
/// which `object_store` can list by segment.
fn listing_base(prefix: &str) -> &str {
    prefix.rfind('/').map_or("", |i| &prefix[..i])
}

/// Whether a listed key is a data file: not a zero-byte folder marker and
/// without a `_`- or `.`-prefixed segment below `prefix` (`_SUCCESS`,
/// `_temporary/…`, `.crc`).
fn is_data_object(key: &str, size: u64, prefix: &str) -> bool {
    if size == 0 || key.ends_with('/') {
        return false;
    }
    !is_hidden(key, prefix)
}

/// Whether a segment of `key` after the whole `prefix` starts with `_` or `.`.
fn is_hidden(key: &str, prefix: &str) -> bool {
    let hidden = |s: &str| s.starts_with('_') || s.starts_with('.');
    let Some(rest) = key.strip_prefix(prefix) else {
        return key.split('/').any(hidden);
    };
    let mut segments = rest.split('/');
    if !prefix.is_empty() && !prefix.ends_with('/') {
        // The rest of a segment the prefix names in part is the caller's choice.
        segments.next();
    }
    segments.any(hidden)
}

/// Build an `AmazonS3` `object_store` client from a `ParquetS3Config`.
async fn build_s3_store(s3: &ParquetS3Config) -> Result<Arc<dyn ObjectStore>, FaucetError> {
    use faucet_common_s3::S3Credentials;
    if s3.bucket.trim().is_empty() {
        return Err(FaucetError::Config(
            "parquet source: S3 bucket must not be empty".into(),
        ));
    }
    let region = s3.region.as_deref();
    faucet_common_s3::check_host_identity("parquet", region, &s3.credentials)?;
    let mut builder = match &s3.credentials {
        S3Credentials::Default | S3Credentials::WebIdentity => AmazonS3Builder::from_env(),
        S3Credentials::AccessKey {
            access_key_id,
            secret_access_key,
            session_token,
        } => {
            let builder = env_region(AmazonS3Builder::new())
                .with_access_key_id(access_key_id)
                .with_secret_access_key(secret_access_key);
            match session_token {
                Some(token) => builder.with_token(token),
                None => builder,
            }
        }
        S3Credentials::Anonymous => env_region(AmazonS3Builder::new()).with_skip_signature(true),
        S3Credentials::Profile { .. } | S3Credentials::AssumeRole { .. } => {
            let conf = faucet_common_s3::sdk_config(region, None, &s3.credentials).await?;
            let builder = match conf.region() {
                Some(r) => AmazonS3Builder::new().with_region(r.as_ref()),
                None => AmazonS3Builder::new(),
            };
            let provider = conf.credentials_provider().ok_or_else(|| {
                FaucetError::Config("parquet source: no S3 credentials provider".into())
            })?;
            builder.with_credentials(Arc::new(SdkCredentials::new(provider)))
        }
    }
    .with_bucket_name(&s3.bucket);
    if let Some(region) = region {
        builder = builder.with_region(region);
    }
    if let Some(endpoint) = &s3.endpoint_url {
        builder = builder.with_endpoint(endpoint);
        if endpoint.starts_with("http://") {
            builder = builder.with_allow_http(true);
        }
    }

    let store = builder
        .build()
        .map_err(|e| FaucetError::Config(format!("failed to build S3 client: {e}")))?;
    Ok(Arc::new(store))
}

/// The region the process environment names, for a builder that does not
/// read the rest of the environment.
fn env_region(builder: AmazonS3Builder) -> AmazonS3Builder {
    match ["AWS_REGION", "AWS_DEFAULT_REGION"]
        .iter()
        .find_map(|k| std::env::var(k).ok().filter(|v| !v.trim().is_empty()))
    {
        Some(region) => builder.with_region(region),
        None => builder,
    }
}

/// AWS SDK credentials (a profile, an assumed role) for `object_store`,
/// refreshed before they expire.
#[derive(Debug)]
struct SdkCredentials {
    provider: aws_sdk_s3::config::SharedCredentialsProvider,
    cached: tokio::sync::Mutex<
        Option<(
            Arc<object_store::aws::AwsCredential>,
            Option<std::time::SystemTime>,
        )>,
    >,
}

impl SdkCredentials {
    fn new(provider: aws_sdk_s3::config::SharedCredentialsProvider) -> Self {
        Self {
            provider,
            cached: tokio::sync::Mutex::new(None),
        }
    }
}

#[async_trait]
impl object_store::CredentialProvider for SdkCredentials {
    type Credential = object_store::aws::AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<Self::Credential>> {
        use aws_sdk_s3::config::ProvideCredentials as _;
        let mut cached = self.cached.lock().await;
        let fresh = |expiry: &Option<std::time::SystemTime>| {
            expiry.is_none_or(|e| {
                e > std::time::SystemTime::now() + std::time::Duration::from_secs(300)
            })
        };
        if let Some((cred, expiry)) = cached.as_ref()
            && fresh(expiry)
        {
            return Ok(cred.clone());
        }
        let creds = self.provider.provide_credentials().await.map_err(|e| {
            object_store::Error::Generic {
                store: "S3",
                source: Box::new(e),
            }
        })?;
        let cred = Arc::new(object_store::aws::AwsCredential {
            key_id: creds.access_key_id().to_string(),
            secret_key: creds.secret_access_key().to_string(),
            token: creds.session_token().map(str::to_string),
        });
        *cached = Some((cred.clone(), creds.expiry()));
        Ok(cred)
    }
}

/// Verify every requested column exists in the file's Parquet schema. The
/// `ProjectionMask::columns` API silently ignores unknown names, so we
/// pre-validate here to surface a clear error to the caller.
fn validate_projection(
    requested: &[String],
    parquet_schema: &parquet::schema::types::SchemaDescriptor,
    display: &str,
) -> Result<(), FaucetError> {
    let root = parquet_schema.root_schema();
    let parquet::schema::types::Type::GroupType { fields, .. } = root else {
        return Err(FaucetError::Source(format!(
            "parquet root schema for '{display}' is not a group"
        )));
    };

    let known: std::collections::HashSet<&str> = fields.iter().map(|f| f.name()).collect();

    for name in requested {
        if !known.contains(name.as_str()) {
            return Err(FaucetError::Source(format!(
                "parquet source: projected column '{name}' not found in file '{display}' \
                 (available: {})",
                known.iter().copied().collect::<Vec<_>>().join(", ")
            )));
        }
    }

    Ok(())
}

/// Compose a descriptive cross-file schema mismatch error.
fn schema_mismatch_message(first: &FileOutput, other: &FileOutput) -> String {
    schema_mismatch_message_pair(
        &first.path,
        &first.arrow_schema,
        &other.path,
        &other.arrow_schema,
    )
}

/// Same as [`schema_mismatch_message`] but works on raw `(path, schema)`
/// pairs so it can be called from the streaming path where no `FileOutput`
/// exists.
fn schema_mismatch_message_pair(
    first_path: &str,
    first_schema: &arrow::datatypes::SchemaRef,
    other_path: &str,
    other_schema: &arrow::datatypes::SchemaRef,
) -> String {
    let first_fields: Vec<String> = first_schema
        .fields()
        .iter()
        .map(|f| format!("{}:{}", f.name(), f.data_type()))
        .collect();
    let other_fields: Vec<String> = other_schema
        .fields()
        .iter()
        .map(|f| format!("{}:{}", f.name(), f.data_type()))
        .collect();

    // Identify the first diverging field for a focused hint.
    let max_len = first_fields.len().max(other_fields.len());
    let mut first_diff = None;
    for i in 0..max_len {
        let a = first_fields
            .get(i)
            .map(String::as_str)
            .unwrap_or("<missing>");
        let b = other_fields
            .get(i)
            .map(String::as_str)
            .unwrap_or("<missing>");
        if a != b {
            first_diff = Some((i, a.to_string(), b.to_string()));
            break;
        }
    }

    let detail = match first_diff {
        Some((i, a, b)) => format!(" (field #{i}: '{a}' vs '{b}')"),
        None => String::new(),
    };

    format!("parquet source: schema mismatch between '{first_path}' and '{other_path}'{detail}")
}

#[cfg(test)]
mod side_path_tests {
    #[test]
    fn a_glob_skips_file_sink_side_files() {
        let dir = tempfile::tempdir().unwrap();
        let side = dir.path().join(".faucet-overwrite-x.commits");
        std::fs::create_dir(&side).unwrap();
        std::fs::write(side.join("lock-1"), b"").unwrap();
        std::fs::write(dir.path().join("a.parquet"), b"").unwrap();
        std::fs::write(dir.path().join("a.parquet.faucet-tmp"), b"").unwrap();
        let found = super::expand_glob(&format!("{}/**/*", dir.path().display())).unwrap();
        assert_eq!(found.len(), 1, "{found:?}");
    }
}

#[cfg(test)]
mod tests {
    /// #862 L-164: an empty projection would decode every row as `{}`.
    #[tokio::test]
    async fn an_empty_column_list_is_refused_at_construction() {
        use super::*;
        let mut cfg = ParquetSourceConfig::local("x.parquet");
        cfg.columns = Some(Vec::new());
        let err = ParquetSource::new(cfg).await.err().unwrap();
        assert!(
            matches!(&err, FaucetError::Config(m) if m.starts_with("parquet source: ")),
            "{err}"
        );
    }

    /// FILES-M1: keys and prefixes with `%`, `#` and `[` address the object as
    /// configured instead of a percent-encoded twin (which listed nothing and
    /// reported success with zero rows).
    #[tokio::test]
    async fn special_characters_in_a_prefix_list_the_configured_directory() {
        use super::*;
        let store = object_store::memory::InMemory::new();
        for key in ["d%1/a#b[1].parquet", "d%1/a#c.parquet", "other/a#b.parquet"] {
            store
                .put(&faucet_core::object_path(key), b"data".to_vec().into())
                .await
                .unwrap();
        }
        let names = |targets: Vec<FileTarget>| -> Vec<String> {
            targets
                .into_iter()
                .map(|t| t.display().strip_prefix("s3://").unwrap().to_string())
                .collect()
        };
        assert_eq!(
            names(list_s3_prefix(&store, "d%1/a#b").await.unwrap()),
            ["d%1/a#b[1].parquet"]
        );
        assert_eq!(
            names(list_s3_prefix(&store, "d%1/").await.unwrap()).len(),
            2
        );
        // A single key resolves to the same raw path the store holds.
        assert!(
            store
                .head(&faucet_core::object_path("d%1/a#c.parquet"))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn a_prefix_that_ends_mid_segment_matches_keys_as_a_string_prefix() {
        use super::*;
        let store = object_store::memory::InMemory::new();
        for key in [
            "events/2024-10-01.parquet",
            "events/2024-10-02.parquet",
            "events/2024-11-01.parquet",
            "events/2024-10/inner.parquet",
            "other/2024-10-01.parquet",
        ] {
            store
                .put(&ObjectPath::from(key), b"data".to_vec().into())
                .await
                .unwrap();
        }
        let names = |targets: Vec<FileTarget>| -> Vec<String> {
            targets
                .into_iter()
                .map(|t| {
                    t.display()
                        .strip_prefix("s3://")
                        .expect("an s3 target")
                        .to_string()
                })
                .collect()
        };
        assert_eq!(
            names(list_s3_prefix(&store, "events/2024-10").await.unwrap()),
            [
                "events/2024-10-01.parquet",
                "events/2024-10-02.parquet",
                "events/2024-10/inner.parquet",
            ]
        );
        assert_eq!(
            names(list_s3_prefix(&store, "events/2024-10/").await.unwrap()),
            ["events/2024-10/inner.parquet"]
        );
        assert_eq!(
            names(list_s3_prefix(&store, "even").await.unwrap()).len(),
            4
        );
        assert_eq!(names(list_s3_prefix(&store, "").await.unwrap()).len(), 5);
        assert_eq!(
            names(list_s3_prefix(&store, "/events/2024-10/").await.unwrap()),
            names(list_s3_prefix(&store, "events/2024-10/").await.unwrap()),
            "a leading slash selects the same keys"
        );
        assert_eq!(listing_base("a/b/c"), "a/b");
        assert_eq!(listing_base("abc"), "");
    }

    #[tokio::test]
    async fn ranged_reads_are_pinned_to_the_etag_the_head_saw() {
        use super::*;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = ObjectPath::from("d/o.parquet");
        store
            .put(&path, b"0123456789".to_vec().into())
            .await
            .unwrap();
        let etag = store.head(&path).await.unwrap().e_tag;
        let mut pinned = PinnedRange {
            store: store.clone(),
            path: path.clone(),
            etag,
        };
        assert_eq!(&pinned.read_range(2..5).await.unwrap()[..], b"234");
        store
            .put(&path, b"abcdefghij".to_vec().into())
            .await
            .unwrap();
        let err = pinned.read_range(2..5).await.unwrap_err().to_string();
        assert!(err.contains("was replaced"), "{err}");
        let mut missing = PinnedRange {
            store,
            path: ObjectPath::from("d/missing"),
            etag: None,
        };
        let err = missing.read_range(0..1).await.unwrap_err().to_string();
        assert!(err.contains("d/missing"), "{err}");
    }

    #[test]
    fn markers_and_hidden_objects_are_not_data() {
        use super::is_data_object;
        assert!(is_data_object("out/part-0.parquet", 10, "out/"));
        assert!(!is_data_object("out/_SUCCESS", 0, "out/"));
        assert!(is_data_object(
            "exports/_daily-1.parquet",
            4,
            "exports/_daily"
        ));
        assert!(is_data_object(
            "exports/_daily/p.parquet",
            4,
            "exports/_daily"
        ));
        assert!(!is_data_object(
            "exports/_daily/_t/p.parquet",
            4,
            "exports/_daily"
        ));
        assert!(!is_data_object("other/_p.parquet", 4, "out/"));
        assert!(!is_data_object("out/_common_metadata", 10, "out/"));
        assert!(!is_data_object("out/.part-0.parquet.crc", 8, "out/"));
        assert!(!is_data_object("out/_temporary/0/part.parquet", 8, "out/"));
        assert!(!is_data_object("out/sub/", 0, "out/"));
        assert!(is_data_object("_raw/a.parquet", 4, "_raw/"));
    }

    use super::*;
    use crate::config::ParquetSourceConfig;
    use faucet_core::Source;

    #[test]
    fn substitute_passes_through_when_context_empty() {
        let ctx = HashMap::new();
        assert_eq!(substitute("/tmp/{x}.parquet", &ctx), "/tmp/{x}.parquet");
    }

    #[test]
    fn substitute_replaces_placeholders() {
        let mut ctx = HashMap::new();
        ctx.insert("region".to_string(), Value::String("us".into()));
        assert_eq!(
            substitute("data/{region}/x.parquet", &ctx),
            "data/us/x.parquet"
        );
    }

    #[tokio::test]
    async fn accepts_zero_batch_size_as_sentinel() {
        // `batch_size = 0` is the "no batching" sentinel — page cadence
        // falls back to the file's native row-group size. The source
        // constructor must accept it.
        let cfg = ParquetSourceConfig::local("/tmp/x.parquet").batch_size(0);
        let source = ParquetSource::new(cfg)
            .await
            .expect("batch_size=0 must be accepted as the no-batching sentinel");
        assert_eq!(source.config.batch_size, 0);
    }

    #[tokio::test]
    async fn rejects_zero_concurrency() {
        let cfg = ParquetSourceConfig::local("/tmp/x.parquet").concurrency(0);
        match ParquetSource::new(cfg).await {
            Err(FaucetError::Config(msg)) => assert!(msg.contains("concurrency")),
            other => panic!("expected Config error, got {:?}", other.err()),
        }
    }

    #[tokio::test]
    async fn rejects_s3_with_both_key_and_prefix() {
        let mut s3 = ParquetS3Config::object("b", "k.parquet");
        s3.prefix = Some("p/".into());
        let cfg = ParquetSourceConfig::s3(s3);
        let source = ParquetSource::new(cfg).await.unwrap();
        let err = source.resolve_files(&HashMap::new()).await.unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
    }

    #[tokio::test]
    async fn rejects_s3_with_neither_key_nor_prefix() {
        let s3 = ParquetS3Config {
            bucket: "b".into(),
            key: None,
            prefix: None,
            region: None,
            endpoint_url: None,
            credentials: Default::default(),
        };
        let cfg = ParquetSourceConfig::s3(s3);
        let source = ParquetSource::new(cfg).await.unwrap();
        let err = source.resolve_files(&HashMap::new()).await.unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
    }

    #[tokio::test]
    async fn s3_stores_build_from_the_named_credentials() {
        use faucet_common_s3::S3Credentials;
        let with = |c: S3Credentials| {
            ParquetS3Config::object("b", "k.parquet")
                .region("eu-west-1")
                .credentials(c)
        };
        let keys = S3Credentials::AccessKey {
            access_key_id: "a".into(),
            secret_access_key: "s".into(),
            session_token: Some("t".into()),
        };
        faucet_core::resolve::with_host_credentials(false, async {
            for c in [
                S3Credentials::Default,
                S3Credentials::Profile { name: "p".into() },
            ] {
                let err = build_s3_store(&with(c)).await.expect_err("refused");
                assert!(err.to_string().contains("`credentials`"), "{err}");
            }
            assert!(build_s3_store(&with(keys.clone())).await.is_ok());
            assert!(
                build_s3_store(&with(S3Credentials::Anonymous))
                    .await
                    .is_ok()
            );
        })
        .await;
        for c in [
            S3Credentials::Default,
            S3Credentials::Profile {
                name: "no-such-profile".into(),
            },
            S3Credentials::AssumeRole {
                role_arn: "arn:aws:iam::123456789012:role/x".into(),
                session_name: None,
                external_id: None,
            },
            keys,
        ] {
            let store = with(c).endpoint_url("http://127.0.0.1:9");
            assert!(build_s3_store(&store).await.is_ok());
        }
    }

    #[tokio::test]
    async fn sdk_credentials_are_cached_until_they_near_expiry() {
        use object_store::CredentialProvider as _;
        let provider = aws_sdk_s3::config::SharedCredentialsProvider::new(
            aws_sdk_s3::config::Credentials::new("a", "s", Some("t".into()), None, "test"),
        );
        let creds = SdkCredentials::new(provider);
        let first = creds.get_credential().await.unwrap();
        assert_eq!(
            (first.key_id.as_str(), first.token.as_deref()),
            ("a", Some("t"))
        );
        let again = creds.get_credential().await.unwrap();
        assert!(Arc::ptr_eq(&first, &again));
        let expiring = SdkCredentials::new(aws_sdk_s3::config::SharedCredentialsProvider::new(
            aws_sdk_s3::config::Credentials::new(
                "b",
                "s",
                None,
                Some(std::time::SystemTime::now()),
                "test",
            ),
        ));
        let one = expiring.get_credential().await.unwrap();
        let two = expiring.get_credential().await.unwrap();
        assert!(
            !Arc::ptr_eq(&one, &two),
            "near-expired credentials are fetched again"
        );
    }

    #[tokio::test]
    async fn empty_bucket_rejected() {
        let s3 = ParquetS3Config::object("", "k.parquet");
        let err = build_s3_store(&s3).await.unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
    }

    #[tokio::test]
    async fn dataset_uri_local_path() {
        let cfg = ParquetSourceConfig::local("/tmp/data.parquet");
        let source = ParquetSource::new(cfg).await.unwrap();
        assert_eq!(source.dataset_uri(), "file:///tmp/data.parquet");
    }

    #[tokio::test]
    async fn dataset_uri_glob() {
        let cfg = ParquetSourceConfig::glob("/tmp/data/*.parquet");
        let source = ParquetSource::new(cfg).await.unwrap();
        assert_eq!(source.dataset_uri(), "file:///tmp/data/*.parquet");
    }

    #[tokio::test]
    async fn dataset_uri_s3_with_key() {
        let s3 = ParquetS3Config::object("my-bucket", "path/to/file.parquet");
        let cfg = ParquetSourceConfig::s3(s3);
        let source = ParquetSource::new(cfg).await.unwrap();
        assert_eq!(source.dataset_uri(), "s3://my-bucket/path/to/file.parquet");
    }

    // ── Hash-modulo file sharding (Mode B, #262) ─────────────────────────────

    /// Create `n` empty `part-XX.parquet` files in a temp dir and return the
    /// dir. `resolve_files` only globs (no footer read), so empty files are
    /// enough to exercise the shard partition logic.
    fn glob_fixture(n: usize) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        for i in 0..n {
            std::fs::write(dir.path().join(format!("part-{i:02}.parquet")), b"").expect("touch");
        }
        dir
    }

    /// The union of every shard's resolved file set equals the full set, with
    /// no file in two shards — the core no-dup / no-loss guarantee.
    #[tokio::test]
    async fn shards_partition_resolved_files_disjointly_and_completely() {
        let dir = glob_fixture(12);
        let pattern = format!("{}/*.parquet", dir.path().display());
        let source = ParquetSource::new(ParquetSourceConfig::glob(&pattern))
            .await
            .unwrap();

        assert!(source.is_shardable());
        let shards = source.enumerate_shards(3).await.unwrap();
        assert_eq!(shards.len(), 3);

        let ctx = HashMap::new();
        let all: Vec<String> = source
            .resolve_files(&ctx)
            .await
            .unwrap()
            .iter()
            .map(FileTarget::display)
            .collect();
        assert_eq!(all.len(), 12);

        let mut union: Vec<String> = Vec::new();
        for shard in &shards {
            source.apply_shard(shard).await.unwrap();
            union.extend(
                source
                    .resolve_files(&ctx)
                    .await
                    .unwrap()
                    .iter()
                    .map(FileTarget::display),
            );
        }
        union.sort();
        let mut expected = all.clone();
        expected.sort();
        assert_eq!(
            union, expected,
            "shards must union to the full file set, disjointly"
        );
    }

    #[tokio::test]
    async fn whole_shard_and_target_one_read_everything() {
        let dir = glob_fixture(4);
        let pattern = format!("{}/*.parquet", dir.path().display());
        let source = ParquetSource::new(ParquetSourceConfig::glob(&pattern))
            .await
            .unwrap();

        // target <= 1 enumerates to the single whole-dataset shard.
        let shards = source.enumerate_shards(1).await.unwrap();
        assert_eq!(shards.len(), 1);
        assert!(shards[0].is_whole());

        let ctx = HashMap::new();
        source.apply_shard(&shards[0]).await.unwrap();
        assert_eq!(source.resolve_files(&ctx).await.unwrap().len(), 4);
    }

    #[tokio::test]
    async fn apply_shard_rejects_malformed_descriptor() {
        let source = ParquetSource::new(ParquetSourceConfig::local("/tmp/x.parquet"))
            .await
            .unwrap();
        let bad = faucet_core::ShardSpec::new("0", serde_json::json!({ "index": 0 }));
        assert!(source.apply_shard(&bad).await.is_err());
    }
}
