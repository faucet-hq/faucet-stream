//! JSON Lines file sink.

use crate::config::JsonlSinkConfig;
use async_trait::async_trait;
use faucet_core::driver::{DriverSink, PageWrite, RowPolicy, SinkDriver};
use faucet_core::{CallSlot, FaucetError};
use serde_json::Value;
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

/// A sink that writes JSON records to a file in JSON Lines format.
///
/// Each record is written as a single line of JSON followed by a newline.
/// The file is opened lazily on the first `write_batch` call.
///
/// With the `compression` feature, the writer transparently wraps the file
/// with a gzip / zstd encoder based on the `compression` config field.
/// [`Sink::flush`](faucet_core::Sink::flush) finalises the encoder (writes the trailer) and clears the
/// writer slot — a subsequent `write_batch` reopens the file in append mode
/// (independent of `config.append`) and starts a fresh encoder, producing a
/// multi-member compressed file that decoders read back correctly. This makes
/// the per-page `flush` the pipeline emits for bookmarked pages safe for CDC
/// sources — every transaction appends rather than truncates.
#[deprecated(
    since = "1.4.0",
    note = "use faucet-sink-file: FileSinkConfig writing a `.jsonl` path"
)]
pub struct JsonlSink {
    inner: DriverSink<JsonlDriver>,
}

/// The connector's I/O primitives (RFC 0014).
pub(crate) struct JsonlDriver {
    config: JsonlSinkConfig,
    /// Compiled at-rest encryption (#207), initialized on first use so
    /// `new()` stays infallible. `Err` results surface as typed sink errors.
    #[cfg(feature = "encryption")]
    encryption: tokio::sync::OnceCell<Option<faucet_core::CompiledEncryption>>,
    state: Mutex<WriterState>,
    /// The file this sink opened, for the local-output retention GC (#587).
    /// Recorded at the first open — before the file is created — so a path that
    /// already held someone else's data is flagged `pre_existing` and never
    /// collected. See `faucet_core::local_outputs`.
    outputs: faucet_core::LocalOutputLog,
}

type Writer = std::pin::Pin<Box<dyn tokio::io::AsyncWrite + Send + Unpin>>;

#[derive(Default)]
struct WriterState {
    writer: Option<Writer>,
    opened_once: bool,
    finalization_failure: Option<String>,
}

impl WriterState {
    fn check_finalization(&self) -> Result<(), FaucetError> {
        if let Some(error) = &self.finalization_failure {
            return Err(FaucetError::Sink(error.clone()));
        }
        Ok(())
    }

    async fn finish(&mut self, path: Option<&std::path::Path>) -> Result<(), FaucetError> {
        self.check_finalization()?;
        if self.writer.is_none() {
            return Ok(());
        }
        self.finalization_failure = Some("JSONL finalization ended without a known outcome".into());
        let mut writer = self.writer.take().expect("writer checked above");
        let result = async {
            writer
                .shutdown()
                .await
                .map_err(|e| format!("flush failed: {e}"))?;
            if let Some(path) = path {
                OpenOptions::new()
                    .append(true)
                    .open(path)
                    .await
                    .map_err(|e| format!("fsync open failed: {e}"))?
                    .sync_all()
                    .await
                    .map_err(|e| format!("fsync failed: {e}"))?;
            }
            Ok(())
        }
        .await;
        self.finalization_failure = result.as_ref().err().cloned();
        result.map_err(FaucetError::Sink)
    }
}

impl JsonlSink {
    /// Create a new JSON Lines sink. The file is opened on first write.
    pub fn new(config: JsonlSinkConfig) -> Self {
        Self {
            inner: DriverSink::new(JsonlDriver::new(config)),
        }
    }
}

#[async_trait]
impl faucet_core::Sink for JsonlSink {
    faucet_core::forward_sink!(inner);
}

impl JsonlDriver {
    fn new(config: JsonlSinkConfig) -> Self {
        Self {
            config,
            #[cfg(feature = "encryption")]
            encryption: tokio::sync::OnceCell::new(),
            state: Mutex::new(WriterState::default()),
            outputs: faucet_core::LocalOutputLog::new(),
        }
    }

    /// Compile (once) the configured at-rest encryption, validating the
    /// compression conflict. `Ok(None)` when no `encryption:` block is set.
    #[cfg(feature = "encryption")]
    async fn compiled_encryption(
        &self,
    ) -> Result<&Option<faucet_core::CompiledEncryption>, FaucetError> {
        self.encryption
            .get_or_try_init(|| async {
                let Some(spec) = &self.config.encryption else {
                    return Ok(None);
                };
                #[cfg(feature = "compression")]
                {
                    let path_str = self.config.path.to_string_lossy();
                    if self.config.compression.resolve(&path_str) != faucet_core::Compression::None
                    {
                        return Err(FaucetError::Config(
                            "jsonl sink: `encryption` and `compression` are mutually \
                             exclusive — per-line sealed records cannot form a valid \
                             gzip/zstd stream"
                                .into(),
                        ));
                    }
                }
                faucet_core::CompiledEncryption::compile(spec).map(Some)
            })
            .await
    }

    /// Whether the file holds plain newline-terminated lines (no compression),
    /// so a torn last line can be found and cut.
    fn writes_plain_lines(&self) -> bool {
        #[cfg(feature = "compression")]
        {
            self.config
                .compression
                .resolve(&self.config.path.to_string_lossy())
                == faucet_core::Compression::None
        }
        #[cfg(not(feature = "compression"))]
        true
    }

    async fn ensure_open(&self, state: &mut WriterState) -> Result<(), String> {
        if state.writer.is_some() {
            return Ok(());
        }
        let opened_before = state.opened_once;
        // First open obeys `config.append`. Re-opens (after flush()
        // cleared the writer) always append, so flush-then-write
        // sequences do not truncate previously-written data.
        let (append, truncate) = if opened_before {
            (true, false)
        } else {
            (self.config.append, !self.config.append)
        };
        if let Some(parent) = self.config.path.parent()
            && !parent.as_os_str().is_empty()
        {
            tokio::fs::create_dir_all(parent).await.map_err(|e| {
                format!(
                    "failed to create parent directory '{}': {e}",
                    parent.display()
                )
            })?;
        }
        if append && self.writes_plain_lines() {
            // Only bytes this sink instance wrote itself (a re-open after its
            // own failed write) are provably a torn write of ours; in a file
            // an earlier run or another tool left, nothing is cut unless it
            // is provably a torn JSON Lines record (see `repair_foreign_tail`).
            let trimmed = if self.config.pretty {
                trim_partial_pretty_record(&self.config.path, opened_before).await
            } else if opened_before {
                trim_partial_line(&self.config.path).await
            } else {
                repair_foreign_tail(&self.config.path).await
            };
            trimmed.map_err(|e| {
                format!(
                    "failed to repair a partial last line in {}: {e}",
                    self.config.path.display()
                )
            })?;
        }
        // Provenance for the retention GC (#587): probe before the open, so
        // `create(true)` cannot make a file faucet did not create look like
        // one it did. Idempotent + first-open-wins, so the flush→reopen
        // cycle above never reclassifies it.
        self.outputs
            .record_open_probing_with(&self.config.path, truncate);
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .append(append)
            .truncate(truncate)
            .open(&self.config.path)
            .await
            .map_err(|e| format!("failed to open {}: {e}", self.config.path.display()))?;
        if !opened_before {
            sync_parent_dir(&self.config.path)
                .await
                .map_err(|e| format!("JSONL directory fsync failed: {e}"))?;
        }
        state.opened_once = true;
        let buffered = tokio::io::BufWriter::new(file);
        #[cfg(feature = "compression")]
        let writer: Writer = {
            let path_str = self.config.path.to_string_lossy();
            let codec = self.config.compression.resolve(&path_str);
            faucet_core::compression::warn_mismatch(&path_str, codec);
            faucet_core::compression::wrap_async_writer(buffered, codec)
        };
        #[cfg(not(feature = "compression"))]
        let writer: Writer = Box::pin(buffered);
        state.writer = Some(writer);
        Ok(())
    }
}

/// Make a newly created file's directory entry durable.
async fn sync_parent_dir(path: &std::path::Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."));
        tokio::fs::File::open(parent).await?.sync_all().await
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

/// Refuse to append to a file the file sink wrote with whole-file integrity
/// (its first line is a sealed v2 header): lines this sink appends carry no
/// binding to that file, and a reader then refuses the whole file.
#[cfg(feature = "encryption")]
async fn refuse_sealed_file(
    path: &std::path::Path,
    enc: &faucet_core::CompiledEncryption,
) -> Result<(), FaucetError> {
    use base64::Engine as _;
    use tokio::io::AsyncBufReadExt;
    let file = match tokio::fs::File::open(path).await {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(FaucetError::Sink(format!(
                "failed to open {}: {e}",
                path.display()
            )));
        }
    };
    let mut first = String::new();
    let mut reader = tokio::io::BufReader::new(file);
    if reader.read_line(&mut first).await.is_err() {
        return Ok(());
    }
    let Ok(sealed) = base64::engine::general_purpose::STANDARD.decode(first.trim()) else {
        return Ok(());
    };
    if matches!(
        enc.open_line(&sealed),
        Ok(faucet_core::SealedLine::Header(_))
    ) {
        return Err(FaucetError::Sink(format!(
            "{} was written by the file sink with whole-file integrity; the jsonl sink cannot \
             append to it without making it unreadable — write it with the file sink",
            path.display()
        )));
    }
    Ok(())
}

/// Cut a torn last record of pretty-printed output, where one record spans
/// several lines: keep everything through the last line that ends a
/// top-level value (a complete line starting at column 0 that does not open
/// an object or array). `own_write`: this sink wrote the file in this run; if
/// not, a cut that would empty the file is not made.
async fn trim_partial_pretty_record(
    path: &std::path::Path,
    own_write: bool,
) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    let mut file = match OpenOptions::new().read(true).write(true).open(path).await {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let len = file.metadata().await?.len();
    let mut tail: Vec<u8> = Vec::new();
    let mut tail_start = len;
    let mut chunk = vec![0u8; 8192];
    let keep = loop {
        if let Some(end) = last_value_end(&tail, tail_start == 0) {
            break tail_start + end as u64;
        }
        if tail_start == 0 {
            break 0;
        }
        let start = tail_start.saturating_sub(chunk.len() as u64);
        let n = (tail_start - start) as usize;
        file.seek(std::io::SeekFrom::Start(start)).await?;
        file.read_exact(&mut chunk[..n]).await?;
        tail.splice(0..0, chunk[..n].iter().copied());
        tail_start = start;
    };
    // In a file this run did not write, never empty it: with no complete
    // record before the cut there is nothing to show the file is ours.
    if keep == 0 && !own_write {
        return Ok(());
    }
    if keep < len {
        tracing::warn!(
            path = %path.display(),
            bytes = len - keep,
            "jsonl sink: cutting a partial last record left by an interrupted write"
        );
        file.set_len(keep).await?;
        file.sync_all().await?;
    }
    Ok(())
}

/// The offset just past the newline of the last complete line in `buf` that
/// ends a top-level value; a line counts only when its start is known (after
/// a newline in `buf`, or at offset 0 when `at_file_start`).
fn last_value_end(buf: &[u8], at_file_start: bool) -> Option<usize> {
    let mut end = buf.iter().rposition(|b| *b == b'\n')?;
    loop {
        let line_start = match buf[..end].iter().rposition(|b| *b == b'\n') {
            Some(i) => i + 1,
            None if at_file_start => 0,
            None => return None,
        };
        let line = &buf[line_start..end];
        if line.first().is_some_and(|b| !b.is_ascii_whitespace()) && line != b"{" && line != b"[" {
            return Some(end + 1);
        }
        if line_start == 0 {
            return None;
        }
        end = line_start - 1;
    }
}

/// The most an unterminated last record may span before it is treated as
/// something other than a torn record of ours.
const MAX_TORN_RECORD: u64 = 8 * 1024 * 1024;

/// Add the newline a file lacks at its end, so the next record starts on a
/// line of its own. Nothing already in the file is changed.
async fn terminate_last_line(path: &std::path::Path) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
    let mut file = match OpenOptions::new().read(true).append(true).open(path).await {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let len = file.metadata().await?.len();
    if len == 0 {
        return Ok(());
    }
    let mut last = [0u8; 1];
    file.seek(std::io::SeekFrom::Start(len - 1)).await?;
    file.read_exact(&mut last).await?;
    if last[0] != b'\n' {
        file.write_all(b"\n").await?;
        file.sync_all().await?;
    }
    Ok(())
}

/// Make a file an earlier run or another tool left ready to append to.
///
/// An unterminated last line is cut only when it is provably a torn record of
/// a JSON Lines file: it is not a complete JSON value, it is small, and the line
/// before it is one. In every other case (a one-line file, a hand-made file
/// whose last record lacks its newline, anything that is not JSON Lines) the
/// bytes stay and the line is terminated, so nothing of the file is deleted.
async fn repair_foreign_tail(path: &std::path::Path) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    let mut file = match OpenOptions::new().read(true).write(true).open(path).await {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let len = file.metadata().await?.len();
    if len == 0 {
        return Ok(());
    }
    let mut last = [0u8; 1];
    file.seek(std::io::SeekFrom::Start(len - 1)).await?;
    file.read_exact(&mut last).await?;
    if last[0] == b'\n' {
        return Ok(());
    }
    let window = len.min(MAX_TORN_RECORD * 2 + 1);
    let mut buf = vec![0u8; window as usize];
    file.seek(std::io::SeekFrom::Start(len - window)).await?;
    file.read_exact(&mut buf).await?;
    drop(file);
    let tail_start = buf.iter().rposition(|b| *b == b'\n').map(|i| i + 1);
    let provably_torn = tail_start.is_some_and(|start| {
        let tail = &buf[start..];
        let before = &buf[..start - 1];
        let previous = before
            .iter()
            .rposition(|b| *b == b'\n')
            .map(|i| &before[i + 1..])
            .or((window == len).then_some(before));
        tail.len() as u64 <= MAX_TORN_RECORD
            && serde_json::from_slice::<serde::de::IgnoredAny>(tail).is_err()
            // JSON Lines records are objects: a file of bare numbers or
            // strings is not shown to be one of ours by a valid value.
            && previous
                .is_some_and(|line| serde_json::from_slice::<Value>(line).is_ok_and(|v| v.is_object()))
    });
    if provably_torn {
        trim_partial_line(path).await
    } else {
        terminate_last_line(path).await
    }
}

/// Cut a torn last line (bytes after the final newline) left by a write that
/// failed part-way, so an appending run starts on a line boundary.
async fn trim_partial_line(path: &std::path::Path) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    let mut file = match OpenOptions::new().read(true).write(true).open(path).await {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let len = file.metadata().await?.len();
    let mut end = len;
    let mut buf = vec![0u8; 8192];
    let keep = loop {
        if end == 0 {
            break 0;
        }
        let start = end.saturating_sub(buf.len() as u64);
        let n = (end - start) as usize;
        file.seek(std::io::SeekFrom::Start(start)).await?;
        file.read_exact(&mut buf[..n]).await?;
        if let Some(i) = buf[..n].iter().rposition(|b| *b == b'\n') {
            break start + i as u64 + 1;
        }
        end = start;
    };
    if keep < len {
        tracing::warn!(
            path = %path.display(),
            bytes = len - keep,
            "jsonl sink: cutting a partial last line left by an interrupted write"
        );
        file.set_len(keep).await?;
        file.sync_all().await?;
    }
    Ok(())
}

#[async_trait]
impl SinkDriver for JsonlDriver {
    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    fn connector_name(&self) -> &'static str {
        "jsonl"
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::to_value(faucet_core::schema_for!(JsonlSinkConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        format!("file://{}", self.config.path.display())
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

    async fn flush(&self, _calls: &CallSlot) -> Result<(), FaucetError> {
        self.state
            .lock()
            .await
            .finish(Some(&self.config.path))
            .await
    }

    /// A successful empty overwrite produces an empty file or compression stream.
    async fn complete_run(&self, _calls: &CallSlot) -> Result<(), FaucetError> {
        let mut state = self.state.lock().await;
        state.check_finalization()?;
        if self.config.append || state.opened_once {
            return Ok(());
        }
        state.finalization_failure =
            Some("JSONL empty overwrite ended without a known outcome".into());
        let opened = self.ensure_open(&mut state).await;
        state.finalization_failure = opened.as_ref().err().cloned();
        opened.map_err(FaucetError::Sink)?;
        state.finish(Some(&self.config.path)).await
    }

    /// Preflight probe for `faucet doctor`. Verifies the configured output
    /// path's parent directory exists and is writable by creating, then
    /// immediately removing, a uniquely-named temp file there. Never touches
    /// the user's actual output file, so it is fully idempotent.
    async fn check(
        &self,
        _calls: &CallSlot,
        _ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::CheckReport;
        let start = std::time::Instant::now();
        let probe = crate::probe::probe_parent_writable(&self.config.path, start).await;
        Ok(CheckReport::single(probe))
    }
}

impl JsonlDriver {
    async fn write_records(&self, records: &[Value]) -> Result<usize, FaucetError> {
        let mut state = self.state.lock().await;
        state.check_finalization()?;
        if records.is_empty() {
            return Ok(0);
        }

        // Validate/compile encryption before touching the file so a bad
        // `encryption:` block never creates an empty output file.
        #[cfg(feature = "encryption")]
        let encryption = self.compiled_encryption().await?;

        #[cfg(feature = "encryption")]
        if let Some(enc) = encryption
            && self.config.append
            && !state.opened_once
        {
            refuse_sealed_file(&self.config.path, enc).await?;
        }

        self.ensure_open(&mut state)
            .await
            .map_err(FaucetError::Sink)?;
        let writer = state.writer.as_mut().expect("writer opened in ensure_open");

        // One buffer reused for every record of the page.
        let mut line: Vec<u8> = Vec::new();
        for record in records {
            line.clear();
            if self.config.pretty {
                serde_json::to_writer_pretty(&mut line, record)
            } else {
                serde_json::to_writer(&mut line, record)
            }
            .map_err(|e| FaucetError::Sink(format!("JSON serialization failed: {e}")))?;

            #[cfg(feature = "encryption")]
            if let Some(enc) = encryption {
                use base64::Engine as _;
                let sealed = base64::engine::general_purpose::STANDARD.encode(enc.encrypt(&line));
                line.clear();
                line.extend_from_slice(sealed.as_bytes());
            }

            line.push(b'\n');
            if let Err(e) = writer.write_all(&line).await {
                // Close the file: the next write reopens it and cuts any torn
                // last line rather than continuing after it.
                let _ = state.finish(None).await;
                return Err(FaucetError::Sink(format!("write failed: {e}")));
            }
        }

        tracing::debug!(records = records.len(), "JSONL batch written");
        Ok(records.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::Sink;
    use serde_json::json;
    use tempfile::NamedTempFile;

    use std::future::{Future, poll_fn};
    use std::io;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::AsyncWrite;

    struct ControlledWriter {
        fail_write: bool,
        shutdown: Poll<Result<(), io::ErrorKind>>,
    }

    impl AsyncWrite for ControlledWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.fail_write {
                return Poll::Ready(Err(io::Error::other("injected write failure")));
            }
            Poll::Ready(Ok(bytes.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.shutdown.map(|result| result.map_err(io::Error::from))
        }
    }

    async fn assert_finalization_refused(sink: &JsonlSink, expected: &str) {
        for result in [
            sink.flush().await,
            sink.write_batch(&[json!(1)]).await.map(|_| ()),
            sink.write_batch(&[]).await.map(|_| ()),
            sink.complete_run().await,
        ] {
            assert!(
                matches!(&result, Err(FaucetError::Sink(message)) if message.contains(expected)),
                "{result:?}"
            );
        }
    }

    #[tokio::test]
    async fn shutdown_failure_is_retained_after_the_writer_is_taken() {
        let file = NamedTempFile::new().unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(file.path()));
        sink.inner.driver().state.lock().await.writer = Some(Box::pin(ControlledWriter {
            fail_write: false,
            shutdown: Poll::Ready(Err(io::ErrorKind::BrokenPipe)),
        }));
        let error = sink.flush().await.unwrap_err();
        let FaucetError::Sink(message) = error else {
            panic!("expected a sink error, got {error}");
        };
        assert!(message.starts_with("flush failed:"));
        assert_finalization_refused(&sink, &message).await;
    }

    #[tokio::test]
    async fn cancelled_flush_keeps_the_finalization_marker() {
        let file = NamedTempFile::new().unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(file.path()));
        sink.inner.driver().state.lock().await.writer = Some(Box::pin(ControlledWriter {
            fail_write: false,
            shutdown: Poll::Pending,
        }));
        {
            let mut flush = std::pin::pin!(sink.flush());
            poll_fn(|cx| {
                assert!(flush.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        assert!(sink.inner.driver().state.lock().await.writer.is_none());
        assert_finalization_refused(&sink, "finalization ended without a known outcome").await;
    }

    #[tokio::test]
    async fn sync_open_failure_is_retained_after_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.jsonl");
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path));
        sink.inner.driver().state.lock().await.writer = Some(Box::pin(tokio::io::sink()));
        let error = sink.flush().await.unwrap_err();
        let FaucetError::Sink(message) = error else {
            panic!("expected a sink error, got {error}");
        };
        assert!(message.starts_with("fsync open failed:"));
        assert_finalization_refused(&sink, &message).await;
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn empty_overwrite_failure_is_retained() {
        let file = NamedTempFile::new().unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(file.path().join("out.jsonl")));
        let error = sink.complete_run().await.unwrap_err();
        let FaucetError::Sink(message) = error else {
            panic!("expected a sink error, got {error}");
        };
        assert!(message.starts_with("failed to create parent directory"));
        assert_finalization_refused(&sink, &message).await;
    }

    #[tokio::test]
    async fn successful_shutdown_after_write_error_allows_tail_repair() {
        let file = NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "1\n{").unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(file.path()));
        {
            let mut state = sink.inner.driver().state.lock().await;
            state.opened_once = true;
            state.writer = Some(Box::pin(ControlledWriter {
                fail_write: true,
                shutdown: Poll::Ready(Ok(())),
            }));
        }
        let error = sink.write_batch(&[json!(2)]).await.unwrap_err();
        assert!(
            matches!(error, FaucetError::Sink(message) if message.contains("injected write failure"))
        );
        assert_eq!(sink.write_batch(&[json!(3)]).await.unwrap(), 1);
        sink.flush().await.unwrap();
        assert_eq!(std::fs::read_to_string(file.path()).unwrap(), "1\n3\n");
    }

    #[tokio::test]
    async fn an_append_run_cuts_a_torn_last_line_first() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.jsonl");
        std::fs::write(&path, "{\"id\":1}\n{\"id\":2,\"na").unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path).append(true));
        sink.write_batch(&[json!({"id": 3})]).await.unwrap();
        sink.flush().await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "{\"id\":1}\n{\"id\":3}\n"
        );

        let long = dir.path().join("long.jsonl");
        let torn = "x".repeat(20_000);
        std::fs::write(&long, &torn).unwrap();
        trim_partial_line(&long).await.unwrap();
        assert_eq!(std::fs::read(&long).unwrap().len(), 0);

        // The same torn line in a file this run did not start (a one-line
        // file, a hand-made file whose last record has no newline, anything
        // that is not JSON Lines) is kept and terminated, never deleted.
        for (before, after) in [
            ("{\"id\":1}", "{\"id\":1}\n"),
            ("{\"id\":1}\n{\"id\":2}", "{\"id\":1}\n{\"id\":2}\n"),
            ("{\"id\":2,\"na", "{\"id\":2,\"na\n"),
            ("a,b\n1,\"x", "a,b\n1,\"x\n"),
            ("{\"id\":1}\n{\"id\":2,\"na", "{\"id\":1}\n"),
            ("{\"id\":1}\n", "{\"id\":1}\n"),
            ("1\n2\nabc", "1\n2\nabc\n"),
        ] {
            let p = dir.path().join("foreign.jsonl");
            std::fs::write(&p, before).unwrap();
            repair_foreign_tail(&p).await.unwrap();
            assert_eq!(std::fs::read_to_string(&p).unwrap(), after, "{before:?}");
        }
        repair_foreign_tail(&dir.path().join("missing.jsonl"))
            .await
            .unwrap();
        terminate_last_line(&dir.path().join("missing.jsonl"))
            .await
            .unwrap();
        let empty = dir.path().join("empty.jsonl");
        std::fs::write(&empty, "").unwrap();
        repair_foreign_tail(&empty).await.unwrap();
        assert_eq!(std::fs::read(&empty).unwrap().len(), 0);
        let one = dir.path().join("one.jsonl");
        std::fs::write(&one, "{\"id\":1}").unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(&one).append(true));
        sink.write_batch(&[json!({"id": 2})]).await.unwrap();
        sink.flush().await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&one).unwrap(),
            "{\"id\":1}\n{\"id\":2}\n",
            "a single-line file is never emptied"
        );
        trim_partial_line(&dir.path().join("missing.jsonl"))
            .await
            .unwrap();
    }

    /// #862 L-156: a torn pretty-printed record spans several lines; the cut
    /// goes back to the end of the last whole record.
    #[tokio::test]
    async fn a_pretty_append_run_cuts_a_torn_multi_line_record() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.jsonl");
        std::fs::write(&path, "{\n  \"id\": 1\n}\n7\n{\n  \"id\": 2,\n  \"o\": {\n").unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path).append(true).pretty(true));
        sink.write_batch(&[json!({"id": 3})]).await.unwrap();
        sink.flush().await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "{\n  \"id\": 1\n}\n7\n{\n  \"id\": 3\n}\n"
        );
        let whole = dir.path().join("whole.jsonl");
        std::fs::write(&whole, "[]\n").unwrap();
        trim_partial_pretty_record(&whole, false).await.unwrap();
        assert_eq!(std::fs::read_to_string(&whole).unwrap(), "[]\n");
        trim_partial_pretty_record(&dir.path().join("missing.jsonl"), false)
            .await
            .unwrap();
    }

    /// The pretty repair reads the file backwards in chunks: a torn record
    /// larger than one chunk is cut, and a record before it is kept.
    #[tokio::test]
    async fn a_pretty_repair_scans_back_across_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("big.jsonl");
        let torn_body = format!("{{\n  \"blob\": \"{}\",\n", "y".repeat(30_000));
        std::fs::write(&path, format!("{{\n  \"id\": 1\n}}\n{torn_body}")).unwrap();
        trim_partial_pretty_record(&path, false).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "{\n  \"id\": 1\n}\n"
        );

        let only_torn = dir.path().join("torn.jsonl");
        std::fs::write(&only_torn, &torn_body).unwrap();
        trim_partial_pretty_record(&only_torn, false).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(&only_torn).unwrap(),
            torn_body,
            "a file with no whole record before the cut is not emptied"
        );
        trim_partial_pretty_record(&only_torn, true).await.unwrap();
        assert_eq!(
            std::fs::read(&only_torn).unwrap().len(),
            0,
            "this run's own torn write is cut"
        );
    }

    #[test]
    fn last_value_end_needs_a_known_line_start() {
        assert_eq!(last_value_end(b"}\n", true), Some(2));
        assert_eq!(last_value_end(b"}\n", false), None);
        assert_eq!(last_value_end(b"x\n}\n  \"a\": 1\n", false), Some(4));
        assert_eq!(last_value_end(b"{\n  \"a\": 1\n", true), None);
        assert_eq!(last_value_end(b"no newline", true), None);
    }

    #[test]
    fn dataset_uri_uses_display_on_pathbuf() {
        let sink = JsonlSink::new(JsonlSinkConfig::new("/tmp/output.jsonl"));
        assert_eq!(sink.dataset_uri(), "file:///tmp/output.jsonl");
    }

    #[tokio::test]
    async fn writes_jsonl_records() {
        let tmp = NamedTempFile::new().unwrap();
        let path = tmp.path().to_path_buf();
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path));

        let records = vec![
            json!({"id": 1, "name": "Alice"}),
            json!({"id": 2, "name": "Bob"}),
        ];
        let count = sink.write_batch(&records).await.unwrap();
        sink.flush().await.unwrap();

        assert_eq!(count, 2);
        let content = tokio::fs::read_to_string(&path).await.unwrap();
        let lines: Vec<&str> = content.trim().split('\n').collect();
        assert_eq!(lines.len(), 2);

        let first: Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(first["id"], 1);
    }

    #[tokio::test]
    async fn append_mode() {
        let tmp = NamedTempFile::new().unwrap();
        let path = tmp.path().to_path_buf();

        // Write first batch.
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path));
        sink.write_batch(&[json!({"id": 1})]).await.unwrap();
        sink.flush().await.unwrap();
        drop(sink);

        // Write second batch in append mode.
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path).append(true));
        sink.write_batch(&[json!({"id": 2})]).await.unwrap();
        sink.flush().await.unwrap();

        let content = tokio::fs::read_to_string(&path).await.unwrap();
        let lines: Vec<&str> = content.trim().split('\n').collect();
        assert_eq!(lines.len(), 2);
    }

    #[tokio::test]
    async fn empty_batch_returns_zero() {
        let tmp = NamedTempFile::new().unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(tmp.path()));
        let count = sink.write_batch(&[]).await.unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn flush_without_write_is_noop() {
        let tmp = NamedTempFile::new().unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(tmp.path()));
        assert!(sink.flush().await.is_ok());
    }

    #[tokio::test]
    async fn multiple_batches_accumulate() {
        let tmp = NamedTempFile::new().unwrap();
        let path = tmp.path().to_path_buf();
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path));

        sink.write_batch(&[json!({"a": 1})]).await.unwrap();
        sink.write_batch(&[json!({"b": 2}), json!({"c": 3})])
            .await
            .unwrap();
        sink.flush().await.unwrap();

        let content = tokio::fs::read_to_string(&path).await.unwrap();
        let lines: Vec<&str> = content.trim().split('\n').collect();
        assert_eq!(lines.len(), 3);
    }

    #[tokio::test]
    async fn jsonl_sink_connector_name_is_jsonl() {
        use faucet_core::Sink;
        let tmp = NamedTempFile::new().unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(tmp.path()));
        assert_eq!(sink.connector_name(), "jsonl");
    }

    #[tokio::test]
    async fn check_passes_when_parent_dir_exists() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.jsonl");
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path));
        let report = sink
            .check(&faucet_core::check::CheckContext::default())
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 0);
        assert_eq!(report.probes[0].name, "io");
        // The probe must not have created the user's output file.
        assert!(!path.exists(), "check() must not create the output file");
    }

    #[tokio::test]
    async fn check_passes_when_a_missing_parent_can_be_created() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nope").join("deeper").join("out.jsonl");
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path));
        let report = sink
            .check(&faucet_core::check::CheckContext::default())
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 0, "the sink creates the directory");
        assert!(!dir.path().join("nope").exists(), "check() creates nothing");

        let file = dir.path().join("a-file");
        std::fs::write(&file, "x").unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(file.join("out.jsonl")));
        let report = sink
            .check(&faucet_core::check::CheckContext::default())
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 1);
        assert_eq!(report.probes[0].name, "io");
    }

    #[tokio::test]
    async fn creates_missing_parent_directories() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("a").join("b").join("out.jsonl");
        let sink = JsonlSink::new(JsonlSinkConfig::new(&nested));

        let records = vec![json!({"id": 1})];
        let count = sink.write_batch(&records).await.unwrap();
        sink.flush().await.unwrap();

        assert_eq!(count, 1);
        assert!(nested.exists(), "output file must exist after write");
        let content = tokio::fs::read_to_string(&nested).await.unwrap();
        let first: Value = serde_json::from_str(content.trim()).unwrap();
        assert_eq!(first["id"], 1);
    }

    #[cfg(feature = "compression")]
    #[tokio::test]
    async fn roundtrip_gzip() {
        use faucet_core::CompressionConfig;
        let tmp = NamedTempFile::with_suffix(".jsonl.gz").unwrap();
        let path = tmp.path().to_path_buf();
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path).compression(CompressionConfig::Auto));

        let records = vec![
            json!({"id": 1, "name": "Alice"}),
            json!({"id": 2, "name": "Bob"}),
        ];
        sink.write_batch(&records).await.unwrap();
        sink.flush().await.unwrap();

        // Read raw bytes, decompress via faucet_core, parse JSONL.
        let bytes = tokio::fs::read(&path).await.unwrap();
        use tokio::io::AsyncReadExt;
        let mut decoded = Vec::new();
        let mut r = faucet_core::compression::wrap_async_reader(
            tokio::io::BufReader::new(&bytes[..]),
            faucet_core::Compression::Gzip,
        );
        r.read_to_end(&mut decoded).await.unwrap();
        let text = String::from_utf8(decoded).unwrap();
        let lines: Vec<&str> = text.trim().split('\n').collect();
        assert_eq!(lines.len(), 2);
        let first: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(first["id"], 1);
    }

    #[cfg(feature = "compression")]
    #[tokio::test]
    async fn roundtrip_zstd() {
        use faucet_core::CompressionConfig;
        let tmp = NamedTempFile::with_suffix(".jsonl.zst").unwrap();
        let path = tmp.path().to_path_buf();
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path).compression(CompressionConfig::Auto));
        sink.write_batch(&[json!({"x": 42})]).await.unwrap();
        sink.flush().await.unwrap();

        let bytes = tokio::fs::read(&path).await.unwrap();
        use tokio::io::AsyncReadExt;
        let mut decoded = Vec::new();
        let mut r = faucet_core::compression::wrap_async_reader(
            tokio::io::BufReader::new(&bytes[..]),
            faucet_core::Compression::Zstd,
        );
        r.read_to_end(&mut decoded).await.unwrap();
        let text = String::from_utf8(decoded).unwrap();
        let v: serde_json::Value = serde_json::from_str(text.trim()).unwrap();
        assert_eq!(v["x"], 42);
    }

    #[tokio::test]
    async fn write_flush_write_does_not_truncate() {
        // Regression: flush() clears the writer; the next write_batch
        // must reopen in append mode regardless of config.append (which
        // defaults to false). Without the opened_once guard, the second
        // open would truncate and lose the first batch's records.
        let tmp = NamedTempFile::new().unwrap();
        let path = tmp.path().to_path_buf();
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path));

        sink.write_batch(&[json!({"first": 1})]).await.unwrap();
        sink.flush().await.unwrap();
        sink.write_batch(&[json!({"second": 2})]).await.unwrap();
        sink.flush().await.unwrap();

        let content = tokio::fs::read_to_string(&path).await.unwrap();
        let lines: Vec<&str> = content.trim().split('\n').collect();
        assert_eq!(
            lines.len(),
            2,
            "both batches must survive the mid-stream flush"
        );
        let first: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(first["first"], 1);
        let second: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(second["second"], 2);
    }

    #[cfg(feature = "compression")]
    #[tokio::test]
    async fn write_flush_write_produces_multi_member_gzip() {
        // With compression, flush() finalises one gzip member; the
        // next write_batch starts a fresh member appended after it.
        // The decoder reads both members back correctly.
        use faucet_core::CompressionConfig;
        let tmp = NamedTempFile::with_suffix(".jsonl.gz").unwrap();
        let path = tmp.path().to_path_buf();
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path).compression(CompressionConfig::Auto));
        sink.write_batch(&[json!({"first": 1})]).await.unwrap();
        sink.flush().await.unwrap();
        sink.write_batch(&[json!({"second": 2})]).await.unwrap();
        sink.flush().await.unwrap();

        let bytes = tokio::fs::read(&path).await.unwrap();
        use tokio::io::AsyncReadExt;
        let mut decoded = Vec::new();
        let mut r = faucet_core::compression::wrap_async_reader(
            tokio::io::BufReader::new(&bytes[..]),
            faucet_core::Compression::Gzip,
        );
        r.read_to_end(&mut decoded).await.unwrap();
        let text = String::from_utf8(decoded).unwrap();
        let lines: Vec<&str> = text.trim().split('\n').collect();
        assert_eq!(lines.len(), 2);
    }

    #[cfg(feature = "encryption")]
    mod encryption_at_rest {
        use super::*;
        use base64::Engine as _;
        use faucet_core::{EncryptionSpec, Sink};
        use serde_json::json;
        use tempfile::NamedTempFile;

        fn spec(key: &str) -> EncryptionSpec {
            EncryptionSpec {
                key: key.into(),
                previous_keys: vec![],
                algorithm: Default::default(),
            }
        }

        fn decrypt_lines(path: &std::path::Path, key: &str) -> Vec<Value> {
            let enc = faucet_core::CompiledEncryption::compile(&spec(key)).unwrap();
            std::fs::read_to_string(path)
                .unwrap()
                .lines()
                .map(|line| {
                    let sealed = base64::engine::general_purpose::STANDARD
                        .decode(line)
                        .expect("line is base64");
                    let plain = enc.decrypt(&sealed).expect("line decrypts");
                    serde_json::from_slice(&plain).expect("plaintext is JSON")
                })
                .collect()
        }

        #[tokio::test]
        async fn per_line_encrypted_output_round_trips() {
            let tmp = NamedTempFile::new().unwrap();
            let path = tmp.path().to_path_buf();
            let sink = JsonlSink::new(JsonlSinkConfig::new(&path).encryption(spec("dlq-key")));
            let records = vec![json!({"id": 1, "pii": "s3cr3t"}), json!({"id": 2})];
            sink.write_batch(&records).await.unwrap();
            sink.flush().await.unwrap();

            // Raw file: no plaintext leakage, every line base64.
            let raw = std::fs::read_to_string(&path).unwrap();
            assert!(!raw.contains("s3cr3t"));
            assert_eq!(raw.trim().lines().count(), 2);

            assert_eq!(decrypt_lines(&path, "dlq-key"), records);
        }

        #[tokio::test]
        async fn append_across_flush_reopen_keeps_all_sealed_lines() {
            let tmp = NamedTempFile::new().unwrap();
            let path = tmp.path().to_path_buf();
            let sink = JsonlSink::new(JsonlSinkConfig::new(&path).encryption(spec("k")));
            sink.write_batch(&[json!({"first": 1})]).await.unwrap();
            sink.flush().await.unwrap();
            sink.write_batch(&[json!({"second": 2})]).await.unwrap();
            sink.flush().await.unwrap();

            let lines = decrypt_lines(&path, "k");
            assert_eq!(lines, vec![json!({"first": 1}), json!({"second": 2})]);
        }

        /// #862 L-158: appending to a file the file sink sealed whole would
        /// make every line of it unreadable.
        #[tokio::test]
        async fn appending_to_a_sealed_v2_file_is_refused() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("sealed.jsonl");
            let enc = faucet_core::CompiledEncryption::compile(&spec("k")).unwrap();
            let header = base64::engine::general_purpose::STANDARD.encode(
                enc.encrypt_bound(b"{}", faucet_core::encryption::SEALED_LINES_HEADER_CONTEXT),
            );
            std::fs::write(&path, format!("{header}\n")).unwrap();
            let sink = JsonlSink::new(
                JsonlSinkConfig::new(&path)
                    .append(true)
                    .encryption(spec("k")),
            );
            let err = sink.write_batch(&[json!({"a": 1})]).await.unwrap_err();
            assert!(err.to_string().contains("whole-file integrity"), "{err}");
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                format!("{header}\n")
            );

            let legacy = dir.path().join("legacy.jsonl");
            let line = base64::engine::general_purpose::STANDARD.encode(enc.encrypt(b"{}"));
            std::fs::write(&legacy, format!("{line}\nnot base64\n")).unwrap();
            let sink = JsonlSink::new(
                JsonlSinkConfig::new(&legacy)
                    .append(true)
                    .encryption(spec("k")),
            );
            sink.write_batch(&[json!({"a": 1})]).await.unwrap();
            sink.flush().await.unwrap();
            let missing = dir.path().join("new.jsonl");
            refuse_sealed_file(&missing, &enc).await.unwrap();
            std::fs::write(&missing, "%%%\n").unwrap();
            refuse_sealed_file(&missing, &enc).await.unwrap();
        }

        #[tokio::test]
        async fn empty_key_is_a_typed_error_before_any_file_io() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("out.jsonl");
            let sink = JsonlSink::new(JsonlSinkConfig::new(&path).encryption(spec(" ")));
            let err = sink.write_batch(&[json!(1)]).await.unwrap_err();
            assert!(matches!(err, FaucetError::Config(_)));
            assert!(!path.exists(), "a bad config must not create the file");
        }

        #[cfg(feature = "compression")]
        #[tokio::test]
        async fn compression_and_encryption_are_mutually_exclusive() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("out.jsonl.gz"); // Auto resolves gzip
            let sink = JsonlSink::new(JsonlSinkConfig::new(&path).encryption(spec("k")));
            let err = sink.write_batch(&[json!(1)]).await.unwrap_err();
            assert!(err.to_string().contains("mutually"), "{err}");
        }

        #[cfg(feature = "compression")]
        #[tokio::test]
        async fn encryption_with_plain_path_and_auto_compression_is_fine() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("out.jsonl"); // Auto resolves None
            let sink = JsonlSink::new(JsonlSinkConfig::new(&path).encryption(spec("k")));
            sink.write_batch(&[json!({"ok": true})]).await.unwrap();
            sink.flush().await.unwrap();
            assert_eq!(decrypt_lines(&path, "k"), vec![json!({"ok": true})]);
        }
    }
    #[tokio::test]
    async fn local_outputs_reports_a_file_faucet_created() {
        // Retention GC provenance (#587): a path that did not exist before the
        // run is faucet's own output and is collectable.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.jsonl");
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path));
        assert!(
            sink.local_outputs().await.is_empty(),
            "nothing is recorded before the first write — the file does not exist yet"
        );

        sink.write_batch(&[json!({"id": 1})]).await.unwrap();
        sink.flush().await.unwrap();

        let outs = sink.local_outputs().await;
        assert_eq!(outs.len(), 1);
        assert_eq!(outs[0].path, path);
        assert!(!outs[0].pre_existing);
    }

    #[tokio::test]
    async fn local_outputs_flags_a_file_faucet_did_not_create() {
        // `NamedTempFile` already exists on disk, so faucet is appending to (or
        // truncating) someone else's file — the GC must never delete it.
        let tmp = NamedTempFile::new().unwrap();
        let sink = JsonlSink::new(JsonlSinkConfig::new(tmp.path()));
        sink.write_batch(&[json!({"id": 1})]).await.unwrap();

        let outs = sink.local_outputs().await;
        assert_eq!(outs.len(), 1);
        assert!(outs[0].pre_existing);
    }

    #[tokio::test]
    async fn local_outputs_stays_one_entry_across_the_flush_reopen_cycle() {
        // The per-page flush clears the writer and the next write re-opens the
        // path — which now exists. That re-open must neither add a second entry
        // nor reclassify the file as pre-existing (which would make it
        // permanently un-collectable).
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.jsonl");
        let sink = JsonlSink::new(JsonlSinkConfig::new(&path));
        sink.write_batch(&[json!({"id": 1})]).await.unwrap();
        sink.flush().await.unwrap();
        sink.write_batch(&[json!({"id": 2})]).await.unwrap();
        sink.flush().await.unwrap();

        let outs = sink.local_outputs().await;
        assert_eq!(outs.len(), 1);
        assert!(!outs[0].pre_existing);
    }
    #[tokio::test]
    async fn local_outputs_marks_a_truncated_existing_file_replaced_and_an_appended_one_not() {
        // Truncating a file faucet did not create leaves only faucet's bytes in
        // it — safe to preview, still never collected. Appending keeps the
        // original owner's content, so it stays plain pre-existing.
        for (append, replaced) in [(false, true), (true, false)] {
            let tmp = NamedTempFile::new().unwrap();
            let sink = JsonlSink::new(JsonlSinkConfig::new(tmp.path()).append(append));
            sink.write_batch(&[json!({"id": 1})]).await.unwrap();
            let outs = sink.local_outputs().await;
            assert!(outs[0].pre_existing);
            assert_eq!(outs[0].replaced, replaced, "append = {append}");
        }
    }
}
