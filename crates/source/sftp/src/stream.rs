//! SFTP source stream executor.
//!
//! The one place that performs SFTP I/O. Construction is lazy — [`SftpSource::new`]
//! only stores (and validates) the config; the SSH transport is opened on the
//! first `fetch_*` / `stream_pages` call, so an unreachable host surfaces as a
//! typed error on first poll rather than at construction time.

use crate::config::{SftpFormat, SftpSourceConfig, glob_match};
use async_trait::async_trait;
use faucet_common_sftp::{
    ChunkedReader, ListedEntry, SftpFile, SftpHandle, SftpLister, SftpMetadata, SftpSession,
    authenticate,
};
#[cfg(feature = "arrow")]
use faucet_core::CallExt as _;
use faucet_core::file_format::JsonLineError;
use faucet_core::{FaucetError, Stream, StreamPage};
use futures::stream::StreamExt;
use serde_json::Value;
use std::collections::HashMap;
use std::pin::Pin;

/// One remote file's payload, fetched in the shape its `format` decodes from.
///
/// Prefetching these with a bounded look-ahead is what makes `concurrency`
/// real (#619). The bound differs by format and that difference is the point:
/// `Jsonl` overlaps only the `open` round-trip — the handle is read
/// line-by-line afterwards, so memory stays O(batch) — while the whole-file
/// formats hold at most `concurrency` bodies at once.
enum Fetched {
    Lines(Box<SftpFile>),
    RawText(String),
    JsonArray(String),
    /// A whole file already decoded into records by
    /// [`faucet_core::file_format`] (#604) — CSV, XML and Excel. Decoding at
    /// fetch time keeps the per-format work in one place; the page loop then
    /// chunks these exactly as it chunks a JSON array's.
    #[cfg(any(
        feature = "file-format-csv",
        feature = "file-format-xml",
        feature = "file-format-excel",
        feature = "file-format-avro",
        feature = "file-format-orc"
    ))]
    Records(Vec<Value>),
    /// A whole Avro or ORC file (#719). Decoded in listing order by the page
    /// loop's [`ContainerDecoder`](faucet_core::ContainerDecoder), not at
    /// fetch time, because every file is resolved against the first one's
    /// schema and prefetch completes out of order.
    #[cfg(any(feature = "file-format-avro", feature = "file-format-orc"))]
    Container(Vec<u8>),
    /// A Parquet file as Arrow batches, read over byte ranges one row group
    /// at a time (#783).
    #[cfg(feature = "arrow")]
    Parquet(faucet_core::file_format::parquet_io::BatchStream),
}

/// Byte ranges of one open remote file, for the shared ranged Parquet
/// reader (#783).
#[cfg(feature = "arrow")]
struct FileRange {
    file: SftpFile,
    path: String,
    calls: faucet_core::CallContext,
    primed: bool,
}

#[cfg(feature = "arrow")]
impl faucet_core::file_format::parquet_io::RangeRead for FileRange {
    fn read_range(
        &mut self,
        range: std::ops::Range<u64>,
    ) -> futures::future::BoxFuture<
        '_,
        Result<faucet_core::file_format::parquet_io::Bytes, FaucetError>,
    > {
        use futures::FutureExt as _;
        use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};
        async move {
            let path = self.path.clone();
            let failed =
                |e: std::io::Error| FaucetError::Source(format!("SFTP read '{path}' failed: {e}"));
            let file = &mut self.file;
            let primed = &mut self.primed;
            let read = async {
                if !*primed {
                    // The client sizes later reads by its first reply: read the start first.
                    file.read(&mut [0u8; 1]).await.map_err(failed)?;
                    *primed = true;
                }
                file.seek(std::io::SeekFrom::Start(range.start))
                    .await
                    .map_err(failed)?;
                let wanted = range.end.saturating_sub(range.start);
                let mut buf = Vec::with_capacity(initial_range_capacity(wanted));
                ChunkedReader::new(file)
                    .take(wanted)
                    .read_to_end(&mut buf)
                    .await
                    .map_err(failed)?;
                Ok(buf.into())
            };
            self.calls.call_once("get", read).await
        }
        .boxed()
    }
}

#[cfg(feature = "arrow")]
type ColumnarStream<'a> = Pin<
    Box<dyn Stream<Item = Result<faucet_core::columnar::ColumnarPage, FaucetError>> + Send + 'a>,
>;

/// An SFTP source that lists and reads remote files.
pub struct SftpSource {
    config: SftpSourceConfig,
    /// Backend-call context (#880): the connection, listing and every file
    /// read run through it.
    calls: faucet_core::CallSlot,
}

impl SftpSource {
    /// Create a new SFTP source. Lazy: performs no I/O and never connects here.
    /// The batch size is validated up front so a bad config fails fast.
    pub fn new(config: SftpSourceConfig) -> Result<Self, FaucetError> {
        faucet_core::validate_batch_size(config.batch_size)?;
        if config.max_listed_entries == 0 {
            return Err(FaucetError::Config(
                "SFTP source: max_listed_entries must be at least 1".into(),
            ));
        }
        config.parquet.validate()?;
        Ok(Self {
            config,
            calls: faucet_core::CallSlot::new(faucet_core::CallContext::new().without_timeout()),
        })
    }

    /// Resolve the effective remote path, substituting parent-context tokens
    /// when a non-empty context is supplied (parent/child matrix runs).
    fn effective_path(&self, context: &HashMap<String, Value>) -> String {
        if context.is_empty() {
            self.config.path.clone()
        } else {
            faucet_core::util::substitute_context(&self.config.path, context)
        }
    }

    /// Authenticate, list the files to read for `path` on a listing channel
    /// (closed before anything else opens), then open the read session.
    async fn open_and_list(
        &self,
        calls: &faucet_core::CallContext,
        path: &str,
    ) -> Result<(SftpHandle, SftpSession, Vec<String>), FaucetError> {
        let handle = calls
            .call_once("connect", authenticate(&self.config.connection))
            .await?;
        let limit = std::time::Duration::from_secs(self.config.list_timeout_secs.max(1));
        let files = calls
            .clone()
            .with_timeout(limit)
            .call_once("list", self.resolve_files(&handle, path))
            .await
            .map_err(|e| listing_timeout(e, path, limit))?;
        let sftp = calls
            .clone()
            .with_roundtrip_metering(false)
            .call_once("connect", handle.open_session())
            .await?;
        Ok((handle, sftp, files))
    }

    /// List the files to read for `path`: the directory's regular files
    /// (glob-filtered, sorted for a deterministic order) when `path` is a
    /// directory, or `[path]` when it is a single file. Runs on its own
    /// channel, closed before returning.
    async fn resolve_files(
        &self,
        handle: &SftpHandle,
        path: &str,
    ) -> Result<Vec<String>, FaucetError> {
        let lister = handle.lister().await.map_err(source_err)?;
        let files = self.list_files(&lister, path).await;
        lister.close().await;
        files
    }

    async fn list_files(
        &self,
        lister: &SftpLister,
        path: &str,
    ) -> Result<Vec<String>, FaucetError> {
        let meta = lister.metadata(path).await.map_err(source_err)?;
        if !meta.file_type().is_dir() {
            return Ok(vec![path.to_string()]);
        }
        let glob = self.config.glob.as_deref();
        let entries = lister
            .list_dir(path, self.config.max_listed_entries, |name, attrs| {
                !attrs.file_type().is_dir()
                    && !faucet_common_file::write::is_unfinished_output_name(name)
                    && glob.is_none_or(|pattern| glob_match(pattern, name))
            })
            .await
            .map_err(source_err)?;
        select_directory_files(entries, |path| async move {
            // An entry removed since the listing, or a dangling link, has
            // nothing to read: skip it rather than failing every run.
            match lister.metadata(&path).await {
                Ok(meta) => Ok(Some(meta)),
                Err(e) if e.is_no_such_file() => {
                    tracing::warn!(path = %path, "SFTP source: skipping an entry that vanished or is a dangling link");
                    Ok(None)
                }
                Err(e) => Err(source_err(e)),
            }
        })
        .await
    }

    /// Read a whole remote file into a UTF-8 `String` (used by `raw_text` and
    /// `json_array`, which cannot be parsed incrementally).
    async fn read_file_text(
        sftp: &SftpSession,
        path: &str,
        max: u64,
    ) -> Result<String, FaucetError> {
        let bytes = Self::read_file(sftp, path, max).await?;
        String::from_utf8(bytes)
            .map_err(|e| FaucetError::Source(format!("SFTP file '{path}' is not valid UTF-8: {e}")))
    }

    /// Fetch one remote file in the shape its configured `format` needs.
    async fn fetch(
        #[cfg_attr(not(feature = "arrow"), allow(unused_variables))]
        calls: &faucet_core::CallContext,
        sftp: &SftpSession,
        path: &str,
        config: &SftpSourceConfig,
        #[cfg_attr(
            not(any(
                feature = "file-format-csv",
                feature = "file-format-xml",
                feature = "file-format-excel"
            )),
            allow(unused_variables)
        )]
        opts: &faucet_core::FormatOptions,
        #[cfg_attr(not(feature = "arrow"), allow(unused_variables))] batch_size: usize,
    ) -> Result<Fetched, FaucetError> {
        let format = config.format;
        let max = config.max_object_bytes;
        Ok(match format {
            SftpFormat::Jsonl => {
                Fetched::Lines(Box::new(sftp.open(path).await.map_err(|e| {
                    FaucetError::Source(format!("SFTP open '{path}' failed: {e}"))
                })?))
            }
            SftpFormat::RawText => Fetched::RawText(Self::read_file_text(sftp, path, max).await?),
            SftpFormat::JsonArray => {
                Fetched::JsonArray(Self::read_file_text(sftp, path, max).await?)
            }
            #[cfg(feature = "file-format-csv")]
            SftpFormat::Csv => {
                Self::fetch_decoded(sftp, path, format, opts, max, config.decoded_bytes_limit())
                    .await?
            }
            #[cfg(feature = "file-format-xml")]
            SftpFormat::Xml => {
                Self::fetch_decoded(sftp, path, format, opts, max, config.decoded_bytes_limit())
                    .await?
            }
            #[cfg(feature = "file-format-excel")]
            SftpFormat::Xlsx => {
                Self::fetch_decoded(sftp, path, format, opts, max, config.decoded_bytes_limit())
                    .await?
            }
            #[cfg(feature = "file-format-avro")]
            SftpFormat::Avro => Fetched::Container(Self::read_file(sftp, path, max).await?),
            #[cfg(feature = "file-format-orc")]
            SftpFormat::Orc => Fetched::Container(Self::read_file(sftp, path, max).await?),
            #[cfg(feature = "arrow")]
            SftpFormat::Parquet => Fetched::Parquet(
                Self::open_parquet(calls, sftp, path, config, batch_size)
                    .await?
                    .1,
            ),
        })
    }

    /// A remote file's whole body, refusing one larger than `max` bytes
    /// (`max_object_bytes`): the size the server reports is checked before
    /// reading, and the read itself stops one byte past `max`, so a file that
    /// grows (or a server that reports no size) still cannot exhaust memory.
    async fn read_file(sftp: &SftpSession, path: &str, max: u64) -> Result<Vec<u8>, FaucetError> {
        let file = sftp
            .open(path)
            .await
            .map_err(|e| FaucetError::Source(format!("SFTP open '{path}' failed: {e}")))?;
        if let Some(size) = file.metadata().await.ok().and_then(|m| m.size) {
            check_file_size(size, max, path)?;
        }
        faucet_core::file_format::read_to_end_capped(ChunkedReader::new(file), max, path)
            .await
            .map_err(|e| FaucetError::Source(format!("SFTP read '{path}' failed: {e}")))
    }

    /// Open one Parquet file, projected by `parquet.columns`, as its Arrow schema and
    /// a stream of batches of at most `batch_size` rows, read over byte
    /// ranges one row group at a time so memory stays bounded by a row group
    /// rather than the file (#783).
    #[cfg(feature = "arrow")]
    async fn open_parquet(
        calls: &faucet_core::CallContext,
        sftp: &SftpSession,
        path: &str,
        config: &SftpSourceConfig,
        batch_size: usize,
    ) -> Result<
        (
            arrow::datatypes::SchemaRef,
            faucet_core::file_format::parquet_io::BatchStream,
        ),
        FaucetError,
    > {
        let file = sftp
            .open(path)
            .await
            .map_err(|e| FaucetError::Source(format!("SFTP open '{path}' failed: {e}")))?;
        let len = file
            .metadata()
            .await
            .map_err(|e| FaucetError::Source(format!("SFTP stat '{path}' failed: {e}")))?
            .size
            .ok_or_else(|| {
                FaucetError::Source(format!(
                    "SFTP server reports no size for '{path}', so its Parquet footer cannot be \
                     located"
                ))
            })?;
        let reader = faucet_core::file_format::parquet_io::RangedParquetReader::new(
            FileRange {
                file,
                path: path.to_string(),
                calls: calls.clone(),
                primed: false,
            },
            len,
            path,
        )
        .with_max_range_bytes(config.max_object_bytes);
        faucet_core::file_format::parquet_io::open_ranged(reader, &config.parquet, batch_size).await
    }

    /// Avro / ORC files as Arrow batches, each resolved against the first
    /// file's schema.
    #[cfg(all(
        feature = "arrow",
        any(feature = "file-format-avro", feature = "file-format-orc")
    ))]
    fn container_batches<'a>(
        &'a self,
        sftp: &'a SftpSession,
        files: Vec<String>,
    ) -> Result<ColumnarStream<'a>, FaucetError> {
        let decoder = self.container_decoder()?.ok_or_else(|| {
            FaucetError::Source(
                "SFTP source: stream_batches needs format avro, orc or parquet".into(),
            )
        })?;
        Ok(Box::pin(
            faucet_core::file_format::container::columnar_pages(
                files,
                self.config.concurrency,
                decoder,
                self.config.batch_size,
                move |file| async move {
                    self.calls
                        .call_once(
                            "get",
                            Self::read_file(sftp, &file, self.config.max_object_bytes),
                        )
                        .await
                },
            ),
        ))
    }

    #[cfg(all(
        feature = "arrow",
        not(any(feature = "file-format-avro", feature = "file-format-orc"))
    ))]
    fn container_batches<'a>(
        &'a self,
        _sftp: &'a SftpSession,
        _files: Vec<String>,
    ) -> Result<ColumnarStream<'a>, FaucetError> {
        Err(FaucetError::Source(
            "SFTP source: stream_batches needs format avro, orc or parquet".into(),
        ))
    }

    /// A decoder for the configured container format, or `None` for every
    /// other format.
    #[cfg(any(feature = "file-format-avro", feature = "file-format-orc"))]
    fn container_decoder(&self) -> Result<Option<faucet_core::ContainerDecoder>, FaucetError> {
        match self.config.format.shared() {
            Some(f) if f.is_container() => Ok(Some(
                faucet_core::ContainerDecoder::new(f, &self.config.format_options())?
                    .with_max_decoded_bytes(self.config.decoded_bytes_limit()),
            )),
            _ => Ok(None),
        }
    }

    /// Read one remote file whole and decode it through the shared format
    /// layer.
    ///
    /// Whole-file for all three: a workbook's directory sits at the end of a
    /// zip container, an XML document is a tree, and a CSV's records are
    /// chunked by the same page loop either way.
    #[cfg(any(
        feature = "file-format-csv",
        feature = "file-format-xml",
        feature = "file-format-excel"
    ))]
    async fn fetch_decoded(
        sftp: &SftpSession,
        path: &str,
        format: SftpFormat,
        opts: &faucet_core::FormatOptions,
        max: u64,
        decoded: u64,
    ) -> Result<Fetched, FaucetError> {
        let bytes = Self::read_file(sftp, path, max).await?;
        let shared = format
            .shared()
            .ok_or_else(|| FaucetError::Source(format!("SFTP '{path}': format has no decoder")))?;
        let records = faucet_core::file_format::decode_owned_bounded(bytes, shared, opts, decoded)
            .await
            .map_err(|e| FaucetError::Source(format!("SFTP '{path}': {e}")))?;
        Ok(Fetched::Records(records))
    }
}

impl SftpSource {
    fn pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _whole_container: bool,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        let batch_size = self.config.batch_size;

        Box::pin(async_stream::try_stream! {
            let calls = self.calls.get();
            let path = self.effective_path(context);
            let (conn, sftp, files) = self.open_and_list(&calls, &path).await?;
            tracing::info!(path = %path, files = files.len(), "SFTP source listed files");

            let chunk = if batch_size == 0 { usize::MAX } else { batch_size };
            let initial_capacity = if batch_size == 0 { 1024 } else { batch_size };
            let mut buffer: Vec<Value> = Vec::with_capacity(initial_capacity);
            let mut total = 0usize;

            // Overlap the file reads (#619). `buffered` keeps listing order,
            // so a file that fails surfaces at exactly the point it would have
            // serially — concurrency changes throughput, not semantics. The
            // path is moved into each future rather than borrowed: a closure
            // returning a borrow-capturing async block is not higher-ranked
            // enough for `buffered`.
            let config = &self.config;
            let opts = self.config.format_options();
            let opts = &opts;
            let concurrency = self.config.concurrency.max(1);
            let reads = calls.clone().with_roundtrip_metering(false);
            let calls = &calls;
            let mut fetched = futures::stream::iter(files.iter().cloned())
                .map(|file| {
                    let sftp = &sftp;
                    async move {
                        let payload = calls
                            .call_once(
                                "get",
                                Self::fetch(calls, sftp, &file, config, opts, batch_size),
                            )
                            .await;
                        (file, payload)
                    }
                })
                .buffered(concurrency);
            #[cfg(any(feature = "file-format-avro", feature = "file-format-orc"))]
            let mut container = self.container_decoder()?;
            #[cfg(any(feature = "file-format-avro", feature = "file-format-orc"))]
            let mut page_budget = faucet_core::file_format::DecodeBudget::new(self.config.decoded_bytes_limit());

            while let Some((file, payload)) = fetched.next().await {
                let file = &file;
                let payload = payload.map_err(|e| explained(&conn, e))?;
                #[cfg(any(feature = "file-format-avro", feature = "file-format-orc"))]
                let payload = match payload {
                    Fetched::Container(bytes) => {
                        let decoder = container
                            .take()
                            .expect("a container payload implies a container format");
                        if !_whole_container && batch_size != 0 {
                            let mut read = decoder.records_offloaded(
                                file.to_string(),
                                faucet_core::FileInput::Bytes(bytes),
                                batch_size,
                            );
                            while let Some(rows) = read.next_chunk().await {
                                for row in rows {
                                    page_budget.charge_value(&row, "a container row page")?;
                                    buffer.push(row);
                                    if buffer.len() == batch_size {
                                        let records = std::mem::replace(
                                            &mut buffer,
                                            Vec::with_capacity(initial_capacity),
                                        );
                                        page_budget.reset();
                                        total += records.len();
                                        yield StreamPage { records, bookmark: None };
                                    }
                                }
                            }
                            container = Some(read.finish().await?);
                            continue;
                        }
                        let (d, rows) = decoder
                            .decode_all_offloaded(file.to_string(), faucet_core::FileInput::Bytes(bytes))
                            .await?;
                        container = Some(d);
                        Fetched::Records(rows)
                    }
                    other => other,
                };
                match payload {
                    Fetched::Lines(handle) => {
                        // One line is bounded by `max_object_bytes`, so a
                        // file with no newline fails instead of being
                        // buffered whole.
                        let mut lines = faucet_core::file_format::json_lines(
                            reads.reader(ChunkedReader::new(*handle)),
                            self.config.max_object_bytes,
                        );
                        while let Some(value) = lines.next_value().await.map_err(|e| match e {
                            JsonLineError::Parse { line: line_num, error: e } => {
                                FaucetError::Source(format!(
                                    "SFTP JSON parse error in '{file}' at line {line_num}: {e}"
                                ))
                            }
                            JsonLineError::Read(e) => explained(
                                &conn,
                                FaucetError::Source(format!("SFTP read '{file}' failed: {e}")),
                            ),
                        })? {
                            buffer.push(value);
                            if batch_size != 0 && buffer.len() >= chunk {
                                let page = std::mem::replace(
                                    &mut buffer,
                                    Vec::with_capacity(initial_capacity),
                                );
                                total += page.len();
                                yield StreamPage { records: page, bookmark: None };
                            }
                        }
                        if batch_size == 0 && !buffer.is_empty() {
                            let page = std::mem::take(&mut buffer);
                            total += page.len();
                            yield StreamPage { records: page, bookmark: None };
                        }
                    }
                    Fetched::RawText(text) => {
                        buffer.push(serde_json::json!({ "path": file, "content": text }));
                        if batch_size == 0 {
                            let page = std::mem::take(&mut buffer);
                            total += page.len();
                            yield StreamPage { records: page, bookmark: None };
                        } else if buffer.len() >= chunk {
                            let page = std::mem::replace(
                                &mut buffer,
                                Vec::with_capacity(initial_capacity),
                            );
                            total += page.len();
                            yield StreamPage { records: page, bookmark: None };
                        }
                    }
                    Fetched::JsonArray(text) => {
                        let value: Value = faucet_core::fidelity::from_str(&text).map_err(|e| {
                            FaucetError::Source(format!("SFTP JSON parse error in '{file}': {e}"))
                        })?;
                        let array = match value {
                            Value::Array(arr) => arr,
                            other => Err(FaucetError::Source(format!(
                                "SFTP expected JSON array in '{file}', got {}",
                                value_type_name(&other)
                            )))?,
                        };
                        if batch_size == 0 {
                            if !buffer.is_empty() {
                                let page = std::mem::take(&mut buffer);
                                total += page.len();
                                yield StreamPage { records: page, bookmark: None };
                            }
                            total += array.len();
                            yield StreamPage { records: array, bookmark: None };
                        } else {
                            for record in array {
                                buffer.push(record);
                                if buffer.len() >= chunk {
                                    let page = std::mem::replace(
                                        &mut buffer,
                                        Vec::with_capacity(initial_capacity),
                                    );
                                    total += page.len();
                                    yield StreamPage { records: page, bookmark: None };
                                }
                            }
                        }
                    }
                    #[cfg(feature = "arrow")]
                    Fetched::Parquet(mut batches) => {
                        while let Some(batch) = batches.next().within_ctx(&reads, "read").await? {
                            for record in faucet_core::columnar::record_batch_to_values(&batch?)? {
                                buffer.push(record);
                                if batch_size != 0 && buffer.len() >= chunk {
                                    let page = std::mem::replace(
                                        &mut buffer,
                                        Vec::with_capacity(initial_capacity),
                                    );
                                    total += page.len();
                                    yield StreamPage { records: page, bookmark: None };
                                }
                            }
                        }
                        if batch_size == 0 && !buffer.is_empty() {
                            let page = std::mem::take(&mut buffer);
                            total += page.len();
                            yield StreamPage { records: page, bookmark: None };
                        }
                    }
                    #[cfg(any(feature = "file-format-avro", feature = "file-format-orc"))]
                    Fetched::Container(_) => unreachable!("decoded above"),
                    #[cfg(any(
                        feature = "file-format-csv",
                        feature = "file-format-xml",
                        feature = "file-format-excel",
                        feature = "file-format-avro",
                        feature = "file-format-orc"
                    ))]
                    Fetched::Records(records) => {
                        // CSV / XML / Excel (#604): already decoded at fetch
                        // time, so chunk exactly as a JSON array is chunked.
                        if batch_size == 0 {
                            if !buffer.is_empty() {
                                let page = std::mem::take(&mut buffer);
                                total += page.len();
                                yield StreamPage { records: page, bookmark: None };
                            }
                            total += records.len();
                            yield StreamPage { records, bookmark: None };
                        } else {
                            for record in records {
                                buffer.push(record);
                                if buffer.len() >= chunk {
                                    let page = std::mem::replace(
                                        &mut buffer,
                                        Vec::with_capacity(initial_capacity),
                                    );
                                    total += page.len();
                                    yield StreamPage { records: page, bookmark: None };
                                }
                            }
                        }
                    }
                }
            }

            if !buffer.is_empty() {
                let page = std::mem::take(&mut buffer);
                total += page.len();
                yield StreamPage { records: page, bookmark: None };
            }

            tracing::info!(total_records = total, files = files.len(), "SFTP source stream complete");
        })
    }
}

#[async_trait]
impl faucet_core::Source for SftpSource {
    async fn fetch_with_context(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        use futures::StreamExt;
        let mut all = Vec::new();
        let mut pages = self.pages(context, true);
        while let Some(page) = pages.next().await {
            all.extend(page?.records);
        }
        Ok(all)
    }

    /// Stream records from the resolved remote files without buffering the full
    /// scan. Each emitted [`StreamPage`] holds up to
    /// [`SftpSourceConfig::batch_size`] records.
    ///
    /// - `jsonl` / `raw_text`: files are decoded incrementally (line-by-line
    ///   for JSONL; one record per file for raw text) so client memory is
    ///   bounded regardless of file size. Multi-file scans flatten — a page
    ///   may carry records from more than one file.
    /// - `json_array`: each file is buffered fully, then its records chunked.
    ///
    /// `batch_size = 0` emits one page per file. Every page carries
    /// `bookmark: None` — the SFTP source is not resumable.
    fn stream_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        self.pages(context, false)
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(SftpSourceConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "sftp"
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

    /// Avro, ORC and Parquet files decode straight to Arrow, so they take the
    /// columnar path; every other format stays on the row path (#719, #777).
    #[cfg(feature = "arrow")]
    fn supports_columnar(&self) -> bool {
        if matches!(self.config.format, SftpFormat::Parquet) {
            return true;
        }
        #[cfg(any(feature = "file-format-avro", feature = "file-format-orc"))]
        return self
            .config
            .format
            .shared()
            .is_some_and(|f| f.is_container());
        #[cfg(not(any(feature = "file-format-avro", feature = "file-format-orc")))]
        false
    }

    /// Stream Avro / ORC files (each resolved against the first one's schema)
    /// or Parquet files (projected by `parquet.columns`) as Arrow batches, in
    /// listing order.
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
            let calls = self.calls.get();
            let path = self.effective_path(context);
            let (conn, sftp, files) = self.open_and_list(&calls, &path).await?;
            let reads = calls.clone().with_roundtrip_metering(false);
            if matches!(self.config.format, SftpFormat::Parquet) {
                let mut first: Option<arrow::datatypes::SchemaRef> = None;
                // Prefetch the next files' footers while this one's row
                // groups decode; bodies are never buffered (#783).
                let config = &self.config;
                let batch_size = self.config.batch_size;
                let calls = &calls;
                let mut opened = futures::stream::iter(files)
                    .map(|file| {
                        let sftp = &sftp;
                        async move {
                            let opened = calls
                                .call_once(
                                    "get",
                                    Self::open_parquet(calls, sftp, &file, config, batch_size),
                                )
                                .await;
                            (file, opened)
                        }
                    })
                    .buffered(self.config.concurrency.max(1));
                while let Some((file, opened)) = opened.next().await {
                    let (schema, mut batches) = opened.map_err(|e| explained(&conn, e))?;
                    match &first {
                        Some(f) if !faucet_core::columnar::schema_eq(f, &schema) => {
                            Err(FaucetError::Source(format!(
                                "SFTP parquet file '{file}' has a different schema from the \
                                 first file in the listing"
                            )))?;
                        }
                        Some(_) => {}
                        None => first = Some(schema),
                    }
                    while let Some(batch) = batches.next().within_ctx(&reads, "read").await? {
                        let batch = batch?;
                        if batch.num_rows() > 0 {
                            yield faucet_core::columnar::ColumnarPage::new(batch, None);
                        }
                    }
                }
                return;
            }
            let mut pages = self.container_batches(&sftp, files)?;
            while let Some(page) = pages.next().await {
                yield page?;
            }
        })
    }

    fn dataset_uri(&self) -> String {
        format!(
            "sftp://{}:{}/{}",
            self.config.connection.host,
            self.config.connection.port,
            self.config.path.trim_start_matches('/')
        )
    }
}

/// A listing call that ran out of time, as an error naming the setting.
fn listing_timeout(e: FaucetError, path: &str, limit: std::time::Duration) -> FaucetError {
    match e {
        FaucetError::Timeout { .. } => FaucetError::Source(format!(
            "SFTP listing of '{path}' did not finish within {}s (list_timeout_secs)",
            limit.as_secs()
        )),
        other => other,
    }
}

fn has_file_type(metadata: &SftpMetadata) -> bool {
    const FILE_TYPE_MASK: u32 = 0o170000;
    metadata.permissions.unwrap_or_default() & FILE_TYPE_MASK != 0
}

async fn select_directory_files<
    F: std::future::Future<Output = Result<Option<SftpMetadata>, FaucetError>> + Send,
>(
    entries: Vec<ListedEntry>,
    mut stat: impl FnMut(String) -> F,
) -> Result<Vec<String>, FaucetError> {
    let mut files = Vec::with_capacity(entries.len());
    for entry in entries {
        let kind = entry.metadata.file_type();
        let regular = if kind.is_symlink() || !has_file_type(&entry.metadata) {
            let Some(target) = stat(entry.path.clone()).await? else {
                continue;
            };
            if has_file_type(&target) {
                target.file_type().is_file()
            } else {
                // A server that omits the type everywhere: neither skip the
                // entry (silent loss) nor refuse the whole directory. Reading
                // it either works or fails by name, loudly.
                tracing::warn!(
                    path = %entry.path,
                    "SFTP directory scan: the server reports no file type; reading the entry as a file"
                );
                true
            }
        } else {
            kind.is_file()
        };
        if regular {
            files.push(entry.path);
        } else {
            tracing::debug!(
                path = %entry.path,
                "SFTP source: skipping an entry that is not a regular file"
            );
        }
    }
    files.sort();
    Ok(files)
}

/// A listing error as the source's error.
fn source_err(e: faucet_common_sftp::ListError) -> FaucetError {
    FaucetError::Source(e.to_string())
}

/// `e`, or the connection's refused-packet error when it refused one: a read
/// that failed after it failed because of it.
fn explained(conn: &SftpHandle, e: FaucetError) -> FaucetError {
    conn.refusal().map(FaucetError::Source).unwrap_or(e)
}

/// The first allocation for a ranged read of `wanted` bytes: the buffer grows
/// as bytes arrive rather than being sized up front from the request.
#[cfg(feature = "arrow")]
fn initial_range_capacity(wanted: u64) -> usize {
    const MAX_INITIAL: u64 = 8 * 1024 * 1024;
    usize::try_from(wanted.min(MAX_INITIAL)).unwrap_or(0)
}

/// The error for a remote file larger than `max_object_bytes`.
fn check_file_size(size: u64, max: u64, path: &str) -> Result<(), FaucetError> {
    if size > max {
        return Err(FaucetError::Source(format!(
            "SFTP file '{path}' is {size} bytes, larger than `max_object_bytes` ({max} bytes); \
             raise `max_object_bytes` to read it"
        )));
    }
    Ok(())
}

/// Return a human-readable name for a JSON value type.
fn value_type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

#[cfg(test)]
mod tests;
