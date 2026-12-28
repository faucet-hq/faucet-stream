//! The S3 [`ObjectClient`] behind [`S3Backend`](crate::S3Backend) (#777, #886).
//!
//! A file up to [`PART_BYTES`] is one `PutObject`; a larger one is a
//! multipart upload of `PART_BYTES` parts (up to `concurrency` in flight per
//! object), completed only after every part lands. On failure, cleanup
//! attempts to abort the upload ID. The
//! writer uploads up to `concurrency` objects at once, so at most
//! `concurrency × concurrency` parts are in flight.
//!
//! A rename is a server-side copy and a delete: one `CopyObject` up to
//! [`MAX_COPY_BYTES`], a multipart `UploadPartCopy` above it (#783). Copied
//! parts share the sink's part budget with uploaded ones. Several keys are
//! deleted with `DeleteObjects`, 1,000 keys per request.
//!
//! A failure that carries an HTTP status of 429 or 5xx (`SlowDown`,
//! `ServiceUnavailable`, …) is a typed [`FaucetError::HttpStatus`], so the
//! pipeline's resilience policy retries it.

use async_trait::async_trait;
use aws_sdk_s3::Client;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier};
use faucet_common_file::write::{ObjectClient, content_type};
use faucet_core::FaucetError;
use faucet_core::check::{CheckContext, CheckReport, Probe};
use faucet_core::observability::RoundtripRecorder;
use futures::stream::{StreamExt, TryStreamExt};
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

/// Part size for multipart uploads; also the single-`PutObject` limit.
/// S3 requires every part but the last to be at least 5 MiB.
pub const PART_BYTES: usize = 8 * 1024 * 1024;

/// The largest object one `CopyObject` copies; larger ones are copied in
/// parts.
pub const MAX_COPY_BYTES: u64 = 5 * 1024 * 1024 * 1024;

/// Part size of a multipart copy, grown for very large objects so a copy
/// never needs more than [`MAX_PARTS`] parts.
const COPY_PART_BYTES: u64 = 512 * 1024 * 1024;

/// S3's limit on the parts of one multipart upload.
pub const MAX_PARTS: u64 = 10_000;

/// S3's minimum size of every multipart part but the last.
pub const MIN_PART_BYTES: usize = 5 * 1024 * 1024;

/// How long discarding a multipart upload may take.
const ABORT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// The part size of a whole-file multipart upload of `len` bytes: `part`,
/// grown so the upload never needs more than [`MAX_PARTS`] parts.
pub(crate) fn upload_part_size(part: usize, len: usize) -> usize {
    part.max(len.div_ceil(MAX_PARTS as usize))
}

/// Discard a multipart upload under its own short timeout, apart from the
/// run's context: the run's deadline or cancel has often fired by the time an
/// upload is discarded. A failure is logged with the upload id and returned.
async fn abort_multipart(
    client: &Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
) -> Result<(), FaucetError> {
    let ctx = faucet_core::io::CallContext::new().with_timeout(ABORT_TIMEOUT);
    let result = client
        .abort_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .send()
        .within_ctx(&ctx, "abort")
        .await
        .and_then(|r| match r {
            Ok(_) => Ok(()),
            Err(e) if e.as_service_error().is_some_and(|e| e.is_no_such_upload()) => Ok(()),
            Err(e) => Err(err(
                "abort multipart",
                key,
                aws_sdk_s3::error::DisplayErrorContext(&e),
            )),
        });
    if let Err(e) = &result {
        tracing::warn!(
            bucket,
            key,
            upload_id,
            error = %e,
            "S3: discarding a multipart upload failed; its parts stay stored until a bucket \
             lifecycle rule removes them"
        );
    }
    result
}

pub(crate) struct AbortOnDrop {
    client: Client,
    bucket: String,
    pub(crate) key: String,
    pub(crate) upload_id: String,
    roundtrips: Arc<faucet_core::observability::RecorderSlot>,
    armed: bool,
}

impl AbortOnDrop {
    pub(crate) async fn abort(&mut self) -> Result<(), FaucetError> {
        self.roundtrips.record("abort");
        let result = abort_multipart(&self.client, &self.bucket, &self.key, &self.upload_id).await;
        self.armed = false;
        result
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let (client, bucket, key, id) = (
                self.client.clone(),
                std::mem::take(&mut self.bucket),
                std::mem::take(&mut self.key),
                std::mem::take(&mut self.upload_id),
            );
            let roundtrips = self.roundtrips.clone();
            handle.spawn(async move {
                roundtrips.record("abort");
                let _ = abort_multipart(&client, &bucket, &key, &id).await;
            });
        }
    }
}

/// S3's limit on the keys of one `DeleteObjects` request.
const MAX_DELETE_KEYS: usize = 1_000;

/// The HTTP status a per-key `DeleteObjects` error code stands for, when it
/// is one the store also returns for a whole request that should be retried.
fn delete_error_status(code: &str) -> Option<u16> {
    match code {
        "SlowDown" | "ServiceUnavailable" => Some(503),
        "InternalError" => Some(500),
        _ => None,
    }
}

use faucet_core::CallExt as _;

type SdkError<E> = aws_sdk_s3::error::SdkError<E, aws_sdk_s3::config::http::HttpResponse>;

pub(crate) struct S3Objects {
    pub client: Client,
    pub bucket: String,
    pub concurrency: usize,
    pub part_bytes: usize,
    pub roundtrips: Arc<faucet_core::observability::RecorderSlot>,
    /// The run's call context (#880) every request runs through, once.
    pub calls: Arc<faucet_core::CallSlot>,
    /// Part requests in flight across every upload of this sink.
    pub part_slots: Arc<tokio::sync::Semaphore>,
}

fn err(what: &str, key: &str, e: impl std::fmt::Display) -> FaucetError {
    FaucetError::Sink(format!("S3 {what} error for key '{key}': {e}"))
}

fn list_continuation(
    prefix: &str,
    truncated: Option<bool>,
    next: Option<&str>,
    seen: &mut HashSet<String>,
) -> Result<Option<String>, FaucetError> {
    if truncated != Some(true) {
        return Ok(None);
    }
    let next = next
        .filter(|token| !token.is_empty())
        .ok_or_else(|| err("list", prefix, "truncated page has no continuation token"))?;
    if !seen.insert(next.to_owned()) {
        return Err(err("list", prefix, "repeated continuation token"));
    }
    Ok(Some(next.to_owned()))
}

/// The byte ranges (`start..end`) a multipart copy of `len` bytes copies.
fn copy_ranges(len: u64) -> Vec<std::ops::Range<u64>> {
    let part = COPY_PART_BYTES.max(len.div_ceil(MAX_PARTS));
    (0..len.div_ceil(part))
        .map(|i| i * part..((i + 1) * part).min(len))
        .collect()
}

/// `bucket/key` for `CopySource`, percent-encoding everything but the
/// unreserved characters and `/`.
fn copy_source(bucket: &str, key: &str) -> String {
    let mut out = format!("{bucket}/");
    for b in key.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~/".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

impl S3Objects {
    /// An SDK failure, typed by its HTTP status (see the module docs).
    pub(crate) fn sdk_err<E>(&self, what: &str, key: &str, e: SdkError<E>) -> FaucetError
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        let status = e.raw_response().map(|r| r.status().as_u16());
        FaucetError::sink_status(
            status,
            self.describe(key),
            format!(
                "S3 {what} error for key '{key}': {}",
                aws_sdk_s3::error::DisplayErrorContext(&e)
            ),
        )
    }

    async fn put_single(&self, body: Vec<u8>, key: &str) -> Result<(), FaucetError> {
        self.roundtrips.record("put");
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_type(content_type(key))
            .body(ByteStream::from(body))
            .send()
            .within(&self.calls, "put")
            .await?
            .map_err(|e| self.sdk_err("put object", key, e))?;
        Ok(())
    }

    async fn put_multipart(&self, from: &Path, key: &str, len: usize) -> Result<(), FaucetError> {
        self.roundtrips.record("put");
        let created = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .content_type(content_type(key))
            .send()
            .within(&self.calls, "put")
            .await?
            .map_err(|e| self.sdk_err("start multipart", key, e))?;
        let upload_id = created
            .upload_id()
            .ok_or_else(|| err("start multipart", key, "no upload id"))?
            .to_string();
        let guard = self.multipart_guard(key, upload_id);
        let part = upload_part_size(self.part_bytes, len);
        let parts = self
            .upload_parts(from, key, &guard.upload_id, len, part)
            .await;
        self.finish_multipart(guard, parts).await
    }

    async fn upload_parts(
        &self,
        from: &Path,
        key: &str,
        upload_id: &str,
        len: usize,
        part: usize,
    ) -> Result<Vec<CompletedPart>, FaucetError> {
        let count = len.div_ceil(part);
        let parts: Vec<CompletedPart> = futures::stream::iter(0..count)
            .map(|i| async move {
                let _slot = self
                    .part_slots
                    .acquire()
                    .await
                    .map_err(|e| err("upload part", key, e))?;
                let offset = i * part;
                let size = part.min(len - offset);
                let body = ByteStream::read_from()
                    .path(from)
                    .offset(offset as u64)
                    .length(aws_sdk_s3::primitives::Length::Exact(size as u64))
                    .build()
                    .await
                    .map_err(|e| err("read part", key, e))?;
                let number = i as i32 + 1;
                self.roundtrips.record("put");
                let out = self
                    .client
                    .upload_part()
                    .bucket(&self.bucket)
                    .key(key)
                    .upload_id(upload_id)
                    .part_number(number)
                    .body(body)
                    .send()
                    .within(&self.calls, "put")
                    .await?
                    .map_err(|e| self.sdk_err("upload part", key, e))?;
                Ok::<_, FaucetError>(
                    CompletedPart::builder()
                        .part_number(number)
                        .set_e_tag(out.e_tag().map(str::to_string))
                        .build(),
                )
            })
            .buffer_unordered(self.concurrency.max(1))
            .try_collect()
            .await?;
        Ok(parts)
    }
}

#[async_trait]
impl ObjectClient for S3Objects {
    fn describe(&self, key: &str) -> String {
        format!("s3://{}/{key}", self.bucket)
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, FaucetError> {
        let mut keys = Vec::new();
        let mut token = None;
        let mut seen = HashSet::new();
        loop {
            self.roundtrips.record("list");
            let page = self
                .client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix)
                .set_continuation_token(token.take())
                .send()
                .within(&self.calls, "list")
                .await?
                .map_err(|e| self.sdk_err("list", prefix, e))?;
            token = list_continuation(
                prefix,
                page.is_truncated(),
                page.next_continuation_token(),
                &mut seen,
            )?;
            keys.extend(
                page.contents()
                    .iter()
                    .filter_map(|o| o.key().map(str::to_string)),
            );
            if token.is_none() {
                return Ok(keys);
            }
        }
    }

    async fn exists(&self, key: &str) -> Result<bool, FaucetError> {
        self.roundtrips.record("head");
        match self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .within(&self.calls, "head")
            .await?
        {
            Ok(_) => Ok(true),
            Err(e) => match e.as_service_error() {
                Some(se) if se.is_not_found() => Ok(false),
                _ => Err(self.sdk_err("head object", key, e)),
            },
        }
    }

    async fn download(&self, key: &str, to: &Path) -> Result<(), FaucetError> {
        self.roundtrips.record("get");
        let out = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .within(&self.calls, "get")
            .await?
            .map_err(|e| self.sdk_err("get object", key, e))?;
        let mut reader = self.calls.get().reader(out.body.into_async_read());
        let mut file = tokio::fs::File::create(to)
            .await
            .map_err(|e| err("create local copy", key, e))?;
        tokio::io::copy(&mut reader, &mut file)
            .await
            .map_err(|e| err("download", key, e))?;
        Ok(())
    }

    fn supports_create_new(&self) -> bool {
        true
    }

    async fn create_new(&self, key: &str, bytes: &[u8]) -> Result<bool, FaucetError> {
        self.roundtrips.record("claim");
        let sent = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_type("text/plain")
            .if_none_match("*")
            .body(ByteStream::from(bytes.to_vec()))
            .send()
            .within(&self.calls, "claim")
            .await?;
        match sent {
            Ok(_) => Ok(true),
            Err(e) => match e.raw_response().map(|r| r.status().as_u16()) {
                Some(412 | 409) => Ok(false),
                _ => Err(self.sdk_err("create object", key, e)),
            },
        }
    }

    async fn upload(&self, from: &Path, key: &str) -> Result<(), FaucetError> {
        let len = tokio::fs::metadata(from)
            .await
            .map_err(|e| err("stat local file", key, e))?
            .len() as usize;
        if len <= self.part_bytes {
            let body = tokio::fs::read(from)
                .await
                .map_err(|e| err("read local file", key, e))?;
            self.put_single(body, key).await?;
        } else {
            self.put_multipart(from, key, len).await?;
        }
        tracing::debug!(key = %key, bytes = len, "Uploaded S3 object");
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), FaucetError> {
        self.roundtrips.record("delete");
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .within(&self.calls, "delete")
            .await?
            .map_err(|e| self.sdk_err("delete object", key, e))?;
        Ok(())
    }

    async fn delete_many(&self, keys: &[String]) -> Result<(), FaucetError> {
        let batches: Vec<_> = keys
            .chunks(MAX_DELETE_KEYS)
            .map(|batch| self.delete_batch(batch))
            .collect();
        futures::stream::iter(batches)
            .buffer_unordered(self.concurrency.max(1))
            .try_collect::<()>()
            .await
    }

    async fn rename(&self, from: &str, to: &str) -> Result<(), FaucetError> {
        self.roundtrips.record("head");
        let head = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(from)
            .send()
            .within(&self.calls, "head")
            .await?
            .map_err(|e| self.sdk_err("head object", from, e))?;
        let len = head.content_length().and_then(|l| u64::try_from(l).ok());
        if let Some(len) = len.filter(|&l| l > MAX_COPY_BYTES) {
            self.copy_multipart(from, to, len).await?;
        } else {
            self.roundtrips.record("copy");
            self.client
                .copy_object()
                .bucket(&self.bucket)
                .key(to)
                .copy_source(copy_source(&self.bucket, from))
                .send()
                .within(&self.calls, "copy")
                .await?
                .map_err(|e| self.sdk_err("copy object", to, e))?;
        }
        self.delete(from).await
    }

    fn set_roundtrip_recorder(&self, recorder: Arc<RoundtripRecorder>) {
        self.roundtrips.install(recorder.clone());
        self.calls.install_recorder(recorder);
    }

    fn set_call_context(&self, ctx: faucet_core::CallContext) {
        self.calls.install(ctx);
    }

    /// A non-mutating `HeadBucket`: the bucket is reachable and the
    /// credentials work. Uploads nothing.
    async fn check(&self, ctx: &CheckContext) -> Result<Option<CheckReport>, FaucetError> {
        let started = std::time::Instant::now();
        let request = self.client.head_bucket().bucket(&self.bucket);
        let sent = request.send().within(&self.calls, "head");
        let probe = match tokio::time::timeout(ctx.timeout, sent).await {
            Ok(Err(e)) => Probe::fail("auth", started.elapsed(), e.to_string()),
            Ok(Ok(Ok(_))) => Probe::pass("auth", started.elapsed()),
            Ok(Ok(Err(e))) => Probe::fail_hint(
                "auth",
                started.elapsed(),
                e.to_string(),
                "check bucket name, credentials, and network",
            ),
            Err(_) => Probe::fail("network", started.elapsed(), "timed out"),
        };
        Ok(Some(CheckReport::single(probe)))
    }
}

impl S3Objects {
    /// One `DeleteObjects` request for up to [`MAX_DELETE_KEYS`] keys. A key
    /// the store failed to delete fails the batch, typed like a request
    /// failure so a throttled key is retried.
    async fn delete_batch(&self, keys: &[String]) -> Result<(), FaucetError> {
        let Some(first) = keys.first() else {
            return Ok(());
        };
        let objects = keys
            .iter()
            .map(|k| ObjectIdentifier::builder().key(k).build())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| err("delete objects", first, e))?;
        let delete = Delete::builder()
            .set_objects(Some(objects))
            .quiet(true)
            .build()
            .map_err(|e| err("delete objects", first, e))?;
        self.roundtrips.record("delete");
        let out = self
            .client
            .delete_objects()
            .bucket(&self.bucket)
            .delete(delete)
            .send()
            .within(&self.calls, "delete")
            .await?
            .map_err(|e| self.sdk_err("delete objects", first, e))?;
        let Some(failed) = out.errors().first() else {
            return Ok(());
        };
        let key = failed.key().unwrap_or(first);
        let code = failed.code().unwrap_or("unknown");
        Err(FaucetError::sink_status(
            delete_error_status(code),
            self.describe(key),
            format!(
                "S3 delete objects error for key '{key}': {code}: {} ({} of {} keys not deleted)",
                failed.message().unwrap_or(""),
                out.errors().len(),
                keys.len()
            ),
        ))
    }

    /// Copy an object above [`MAX_COPY_BYTES`] with `UploadPartCopy`, up to
    /// `concurrency` parts at once; aborted on any failure, so `to` is either
    /// the whole copy or untouched.
    async fn copy_multipart(&self, from: &str, to: &str, len: u64) -> Result<(), FaucetError> {
        self.roundtrips.record("copy");
        let created = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(to)
            .content_type(content_type(to))
            .send()
            .within(&self.calls, "copy")
            .await?
            .map_err(|e| self.sdk_err("start multipart copy", to, e))?;
        let upload_id = created
            .upload_id()
            .ok_or_else(|| err("start multipart copy", to, "no upload id"))?
            .to_string();
        let guard = self.multipart_guard(to, upload_id);
        let source = copy_source(&self.bucket, from);
        let parts: Result<Vec<CompletedPart>, FaucetError> =
            futures::stream::iter(copy_ranges(len).into_iter().enumerate())
                .map(|(i, range)| {
                    let (source, upload_id) = (&source, &guard.upload_id);
                    async move {
                        let _slot = self
                            .part_slots
                            .acquire()
                            .await
                            .map_err(|e| err("copy part", to, e))?;
                        let number = i as i32 + 1;
                        self.roundtrips.record("copy");
                        let out = self
                            .client
                            .upload_part_copy()
                            .bucket(&self.bucket)
                            .key(to)
                            .upload_id(upload_id)
                            .part_number(number)
                            .copy_source(source)
                            .copy_source_range(format!("bytes={}-{}", range.start, range.end - 1))
                            .send()
                            .within(&self.calls, "copy")
                            .await?
                            .map_err(|e| self.sdk_err("copy part", to, e))?;
                        Ok(CompletedPart::builder()
                            .part_number(number)
                            .set_e_tag(
                                out.copy_part_result()
                                    .and_then(|r| r.e_tag())
                                    .map(str::to_string),
                            )
                            .build())
                    }
                })
                .buffer_unordered(self.concurrency.max(1))
                .try_collect()
                .await;
        self.finish_multipart(guard, parts).await
    }

    pub(crate) fn multipart_guard(&self, key: &str, upload_id: String) -> AbortOnDrop {
        AbortOnDrop {
            client: self.client.clone(),
            bucket: self.bucket.clone(),
            key: key.to_string(),
            upload_id,
            roundtrips: self.roundtrips.clone(),
            armed: true,
        }
    }

    pub(crate) async fn finish_multipart(
        &self,
        mut guard: AbortOnDrop,
        parts: Result<Vec<CompletedPart>, FaucetError>,
    ) -> Result<(), FaucetError> {
        let result = match parts {
            Ok(mut parts) => {
                parts.sort_by_key(|p| p.part_number());
                self.roundtrips.record("put");
                self.client
                    .complete_multipart_upload()
                    .bucket(&self.bucket)
                    .key(&guard.key)
                    .upload_id(&guard.upload_id)
                    .multipart_upload(
                        CompletedMultipartUpload::builder()
                            .set_parts(Some(parts))
                            .build(),
                    )
                    .send()
                    .within(&self.calls, "put")
                    .await
                    .and_then(|r| {
                        r.map(|_| ())
                            .map_err(|e| self.sdk_err("complete multipart", &guard.key, e))
                    })
            }
            Err(e) => Err(e),
        };
        if result.is_ok() {
            guard.armed = false;
        } else {
            let _ = guard.abort().await;
        }
        result
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)] // tests drive time and raw clients directly
mod tests {
    use super::*;

    #[test]
    fn copy_sources_are_percent_encoded() {
        assert_eq!(copy_source("b", "d/a b+c.jsonl"), "b/d/a%20b%2Bc.jsonl");
    }

    #[test]
    fn s3_list_continuation_requires_a_token_on_truncated_pages() {
        let mut seen = HashSet::new();
        for next in [None, Some("")] {
            let error = list_continuation("exports/", Some(true), next, &mut seen).unwrap_err();
            assert!(matches!(&error, FaucetError::Sink(_)));
            assert!(
                error
                    .to_string()
                    .contains("truncated page has no continuation token")
            );
        }
        assert_eq!(
            list_continuation("exports/", Some(true), Some("page-2"), &mut seen).unwrap(),
            Some("page-2".into())
        );
        for truncated in [None, Some(false)] {
            assert_eq!(
                list_continuation("exports/", truncated, Some("page-2"), &mut seen).unwrap(),
                None
            );
        }
    }

    #[test]
    fn s3_list_continuation_rejects_adjacent_and_earlier_tokens() {
        for previous in [&["opaque-a"][..], &["opaque-a", "opaque-b"][..]] {
            let mut seen = HashSet::new();
            for token in previous {
                list_continuation("exports/", Some(true), Some(token), &mut seen).unwrap();
            }
            let error = list_continuation("exports/", Some(true), Some("opaque-a"), &mut seen)
                .unwrap_err()
                .to_string();
            assert!(error.contains("repeated continuation token"), "{error}");
            assert!(!error.contains("opaque-a"), "{error}");
        }
    }

    fn objects(endpoint: &str) -> S3Objects {
        let conf = aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .endpoint_url(endpoint)
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                "k", "s", None, None, "test",
            ))
            .force_path_style(true)
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .build();
        S3Objects {
            client: Client::from_conf(conf),
            bucket: "b".into(),
            concurrency: 1,
            part_bytes: PART_BYTES,
            roundtrips: Arc::new(faucet_core::observability::RecorderSlot::new()),
            calls: Arc::new(faucet_core::CallSlot::default()),
            part_slots: Arc::new(tokio::sync::Semaphore::new(1)),
        }
    }

    #[tokio::test]
    async fn local_file_failures_name_the_step_and_the_key() {
        let o = objects("http://127.0.0.1:9");
        let dir = tempfile::tempdir().unwrap();
        let e = o
            .upload(&dir.path().join("missing"), "k1")
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("S3 stat local file error for key 'k1'"), "{e}");
        let e = o.upload(dir.path(), "k2").await.unwrap_err().to_string();
        assert!(e.contains("S3 read local file error for key 'k2'"), "{e}");
    }

    #[tokio::test]
    async fn a_download_into_a_missing_directory_is_an_error() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("GET"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_string("x"))
            .mount(&server)
            .await;
        let o = objects(&server.uri());
        let dir = tempfile::tempdir().unwrap();
        let e = o
            .download("k", &dir.path().join("no/such/file"))
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains("S3 create local copy error for key 'k'"), "{e}");
    }

    #[tokio::test]
    async fn create_new_sends_if_none_match_and_reads_a_conflict_as_exists() {
        use wiremock::matchers::{header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path("/b/new"))
            .and(header("if-none-match", "*"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/b/taken"))
            .and(header("if-none-match", "*"))
            .respond_with(ResponseTemplate::new(412))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/b/racing"))
            .respond_with(ResponseTemplate::new(409))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/b/denied"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&server)
            .await;
        let o = objects(&server.uri());
        assert!(o.supports_create_new());
        assert!(o.create_new("new", b"x").await.unwrap());
        assert!(!o.create_new("taken", b"x").await.unwrap());
        assert!(!o.create_new("racing", b"x").await.unwrap());
        let e = o.create_new("denied", b"x").await.unwrap_err().to_string();
        assert!(e.contains("create object"), "{e}");
    }

    #[test]
    fn whole_file_parts_never_exceed_the_part_limit() {
        assert_eq!(upload_part_size(PART_BYTES, 10 * PART_BYTES), PART_BYTES);
        let big = 90 * 1024 * 1024 * 1024_usize;
        let part = upload_part_size(PART_BYTES, big);
        assert!(part > PART_BYTES);
        assert!(big.div_ceil(part) as u64 <= MAX_PARTS);
    }

    #[tokio::test]
    async fn an_abort_runs_after_the_run_context_is_spent() {
        use wiremock::matchers::{method, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(query_param("uploadId", "u1"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        let o = objects(&server.uri());
        let token = faucet_core::CancellationToken::new();
        token.cancel();
        o.calls
            .install(faucet_core::io::CallContext::new().with_cancel(token));
        let parts = Err(FaucetError::Sink("a part failed".into()));
        let guard = o.multipart_guard("k", "u1".into());
        let e = o.finish_multipart(guard, parts).await.unwrap_err();
        assert!(e.to_string().contains("a part failed"), "{e}");
    }

    #[tokio::test]
    async fn a_failed_abort_is_reported() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("DELETE"))
            .respond_with(wiremock::ResponseTemplate::new(403))
            .mount(&server)
            .await;
        let o = objects(&server.uri());
        let e = abort_multipart(&o.client, "b", "k", "u2")
            .await
            .unwrap_err();
        assert!(e.to_string().contains("abort multipart"), "{e}");
    }

    #[tokio::test]
    async fn a_dropped_whole_file_upload_is_discarded() {
        use wiremock::matchers::{method, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("DELETE"))
            .and(query_param("uploadId", "u3"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        let o = objects(&server.uri());
        drop(o.multipart_guard("k", "u3".into()));
        let mut completed = o.multipart_guard("k", "not-sent".into());
        completed.armed = false;
        drop(completed);
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        server.verify().await;
    }

    #[test]
    fn copy_ranges_are_contiguous_and_bounded() {
        let six = 6 * 1024 * 1024 * 1024_u64;
        let r = copy_ranges(six);
        assert_eq!(r.len(), 12);
        assert_eq!(r[0], 0..COPY_PART_BYTES);
        assert_eq!(r.last().unwrap().end, six);
        assert!(r.windows(2).all(|w| w[0].end == w[1].start));
        let huge = 50 * 1024 * 1024 * 1024 * 1024_u64;
        let r = copy_ranges(huge);
        assert!(r.len() as u64 <= MAX_PARTS);
        assert_eq!(r.last().unwrap().end, huge);
    }

    fn xml(body: &str) -> wiremock::ResponseTemplate {
        wiremock::ResponseTemplate::new(200)
            .insert_header("content-type", "application/xml")
            .set_body_string(body.to_string())
    }

    async fn streamed_upload(
        server: &wiremock::MockServer,
        objects: Arc<S3Objects>,
    ) -> Box<dyn faucet_common_file::write::MultipartUpload> {
        use faucet_common_file::write::MultipartClient as _;
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, ResponseTemplate};

        Mock::given(method("POST"))
            .and(path("/b/stream"))
            .and(query_param("uploads", ""))
            .respond_with(xml(
                "<InitiateMultipartUploadResult><UploadId>stream-id</UploadId></InitiateMultipartUploadResult>",
            ))
            .expect(1)
            .mount(server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/b/stream"))
            .and(query_param("uploadId", "stream-id"))
            .and(query_param("partNumber", "1"))
            .respond_with(ResponseTemplate::new(200).insert_header("etag", "\"part\""))
            .expect(1)
            .mount(server)
            .await;
        let upload = crate::parts::S3Parts(objects)
            .start("stream")
            .await
            .unwrap();
        upload.put_part(1, b"new data".to_vec()).await.unwrap();
        upload
    }

    #[tokio::test]
    async fn streamed_completion_rejection_aborts_the_upload_id() {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let upload = streamed_upload(&server, Arc::new(objects(&server.uri()))).await;
        Mock::given(method("POST"))
            .and(path("/b/stream"))
            .and(query_param("uploadId", "stream-id"))
            .respond_with(
                ResponseTemplate::new(400)
                    .insert_header("content-type", "application/xml")
                    .set_body_string(
                        "<Error><Code>InvalidPart</Code><Message>Part rejected</Message></Error>",
                    ),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/b/stream"))
            .and(query_param("uploadId", "stream-id"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        let error = upload.complete().await.unwrap_err();
        assert!(error.to_string().contains("complete multipart"), "{error}");
        assert_eq!(server.received_requests().await.unwrap().len(), 4);
    }

    #[tokio::test]
    async fn streamed_completion_with_an_unconfirmed_response_preserves_the_object() {
        use std::time::Duration;
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let objects = Arc::new(objects(&server.uri()));
        let cancel = faucet_core::CancellationToken::new();
        objects
            .calls
            .install(faucet_core::io::CallContext::new().with_cancel(cancel.clone()));
        let upload = streamed_upload(&server, objects.clone()).await;
        let published = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let complete_object = published.clone();
        let completion = Mock::given(method("POST"))
            .and(path("/b/stream"))
            .and(query_param("uploadId", "stream-id"))
            .respond_with(move |_: &wiremock::Request| {
                complete_object.store(true, std::sync::atomic::Ordering::SeqCst);
                xml("<CompleteMultipartUploadResult><Key>stream</Key></CompleteMultipartUploadResult>")
                    .set_delay(Duration::from_secs(30))
            })
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/b/stream"))
            .and(query_param("uploadId", "stream-id"))
            .respond_with(
                ResponseTemplate::new(404)
                    .insert_header("content-type", "application/xml")
                    .set_body_string(
                        "<Error><Code>NoSuchUpload</Code><Message>Upload already ended</Message></Error>",
                    ),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/b/stream"))
            .respond_with(move |_: &wiremock::Request| {
                if published.load(std::sync::atomic::Ordering::SeqCst) {
                    ResponseTemplate::new(200).set_body_string("new data")
                } else {
                    ResponseTemplate::new(404)
                }
            })
            .expect(1)
            .mount(&server)
            .await;

        let task = tokio::spawn(upload.complete());
        tokio::time::timeout(Duration::from_secs(5), completion.wait_until_satisfied())
            .await
            .unwrap();
        cancel.cancel();
        let error = task.await.unwrap().unwrap_err();
        assert!(matches!(error, FaucetError::Cancelled { .. }), "{error}");
        let body = objects
            .client
            .get_object()
            .bucket("b")
            .key("stream")
            .send()
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap()
            .into_bytes();
        assert_eq!(body.as_ref(), b"new data");
        assert_eq!(server.received_requests().await.unwrap().len(), 5);
    }

    #[tokio::test]
    async fn dropping_a_streamed_completion_aborts_the_upload_id() {
        use std::time::Duration;
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let upload = streamed_upload(&server, Arc::new(objects(&server.uri()))).await;
        let completion = Mock::given(method("POST"))
            .and(path("/b/stream"))
            .and(query_param("uploadId", "stream-id"))
            .respond_with(
                xml("<CompleteMultipartUploadResult/>").set_delay(Duration::from_secs(30)),
            )
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        let abort = Mock::given(method("DELETE"))
            .and(path("/b/stream"))
            .and(query_param("uploadId", "stream-id"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount_as_scoped(&server)
            .await;

        let task = tokio::spawn(upload.complete());
        tokio::time::timeout(Duration::from_secs(5), completion.wait_until_satisfied())
            .await
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(5), abort.wait_until_satisfied())
            .await
            .unwrap();
        assert_eq!(server.received_requests().await.unwrap().len(), 4);
    }

    #[tokio::test]
    async fn confirmed_streamed_completion_does_not_abort() {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        let upload = streamed_upload(&server, Arc::new(objects(&server.uri()))).await;
        Mock::given(method("POST"))
            .and(path("/b/stream"))
            .and(query_param("uploadId", "stream-id"))
            .respond_with(xml(
                "<CompleteMultipartUploadResult><Key>stream</Key></CompleteMultipartUploadResult>",
            ))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/b/stream"))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&server)
            .await;
        upload.complete().await.unwrap();
        assert_eq!(server.received_requests().await.unwrap().len(), 3);
    }

    /// C5 (#783): a promote of an object above 5 GiB — which one `CopyObject`
    /// refuses — is a multipart `UploadPartCopy` of 512 MiB ranges.
    #[tokio::test]
    async fn an_object_above_five_gib_is_copied_in_parts() {
        use wiremock::matchers::{header_exists, method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("HEAD"))
            .and(path("/b/stage/big"))
            .respond_with(ResponseTemplate::new(200).insert_header("content-length", "6442450944"))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/b/out/big"))
            .and(query_param("uploads", ""))
            .respond_with(xml(
                "<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>out/big</Key>\
                 <UploadId>u1</UploadId></InitiateMultipartUploadResult>",
            ))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/b/out/big"))
            .and(query_param("uploadId", "u1"))
            .and(header_exists("x-amz-copy-source-range"))
            .respond_with(xml("<CopyPartResult><ETag>\"e\"</ETag></CopyPartResult>"))
            .expect(12)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/b/out/big"))
            .and(query_param("uploadId", "u1"))
            .respond_with(xml(
                "<CompleteMultipartUploadResult><Key>out/big</Key></CompleteMultipartUploadResult>",
            ))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/b/stage/big"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        let o = objects(&server.uri());
        o.rename("stage/big", "out/big").await.unwrap();
        let ranges: Vec<String> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter_map(|r| r.headers.get("x-amz-copy-source-range"))
            .map(|v| v.to_str().unwrap().to_string())
            .collect();
        assert!(
            ranges.contains(&"bytes=0-536870911".to_string()),
            "{ranges:?}"
        );
        assert!(
            ranges.contains(&"bytes=5905580032-6442450943".to_string()),
            "{ranges:?}"
        );
    }

    #[tokio::test]
    async fn a_failed_part_copy_aborts_and_small_objects_use_one_copy() {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("HEAD"))
            .and(path("/b/big"))
            .respond_with(ResponseTemplate::new(200).insert_header("content-length", "6442450944"))
            .mount(&server)
            .await;
        Mock::given(method("HEAD"))
            .and(path("/b/small"))
            .respond_with(ResponseTemplate::new(200).insert_header("content-length", "10"))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/b/dst"))
            .and(query_param("uploads", ""))
            .respond_with(xml(
                "<InitiateMultipartUploadResult><UploadId>u2</UploadId></InitiateMultipartUploadResult>",
            ))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/b/dst"))
            .and(query_param("uploadId", "u2"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/b/dst"))
            .and(query_param("uploadId", "u2"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/b/dst2"))
            .respond_with(xml(
                "<CopyObjectResult><ETag>\"e\"</ETag></CopyObjectResult>",
            ))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/b/small"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        let o = objects(&server.uri());
        let e = o.rename("big", "dst").await.unwrap_err();
        assert!(
            matches!(e, FaucetError::Sink(ref m) if m.contains("copy part")),
            "{e}"
        );
        o.rename("small", "dst2").await.unwrap();
    }

    /// M5 (#783): a 503 `SlowDown` is a typed `HttpStatus`, which the
    /// resilience policy retries; a 403 stays a plain sink error.
    #[tokio::test]
    async fn throttling_is_a_typed_retryable_status() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path("/b/slow"))
            .respond_with(ResponseTemplate::new(503).set_body_string(
                "<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>",
            ))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/b/denied"))
            .respond_with(ResponseTemplate::new(403))
            .mount(&server)
            .await;
        let o = objects(&server.uri());
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("f");
        std::fs::write(&src, b"x").unwrap();
        let e = o.upload(&src, "slow").await.unwrap_err();
        match &e {
            FaucetError::HttpStatus { status, url, body } => {
                assert_eq!(*status, 503);
                assert_eq!(url, "s3://b/slow");
                assert!(
                    body.contains("S3 put object error for key 'slow'"),
                    "{body}"
                );
            }
            other => panic!("expected HttpStatus, got {other:?}"),
        }
        assert_eq!(
            faucet_core::resilience::classify(&e),
            Some(faucet_core::resilience::RetryClass::Http5xx)
        );
        let e = o.upload(&src, "denied").await.unwrap_err();
        assert!(matches!(e, FaucetError::Sink(_)), "{e:?}");
    }

    /// #783: `delete_many` sends one `DeleteObjects` per 1,000 keys.
    #[tokio::test]
    async fn deletes_are_batched_a_thousand_keys_per_request() {
        use wiremock::matchers::{method, path_regex, query_param};
        use wiremock::{Mock, MockServer};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path_regex("^/b/?$"))
            .and(query_param("delete", ""))
            .respond_with(xml("<DeleteResult></DeleteResult>"))
            .expect(3)
            .mount(&server)
            .await;
        let o = objects(&server.uri());
        let keys: Vec<String> = (0..2_500).map(|i| format!("p/{i}.jsonl")).collect();
        o.delete_many(&keys).await.unwrap();
        let mut sizes: Vec<usize> = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .map(|r| String::from_utf8_lossy(&r.body).matches("<Key>").count())
            .collect();
        sizes.sort_unstable();
        assert_eq!(sizes, vec![500, 1_000, 1_000]);
        o.delete_many(&[]).await.unwrap();
        o.delete_batch(&[]).await.unwrap();
    }

    /// #783: a key `DeleteObjects` did not delete fails the call; a throttled
    /// key is a typed retryable status, a denied one a plain sink error.
    #[tokio::test]
    async fn a_key_that_was_not_deleted_is_an_error() {
        use wiremock::matchers::{body_string_contains, method, path_regex, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path_regex("^/b/?$"))
            .and(query_param("delete", ""))
            .and(body_string_contains("slow"))
            .respond_with(xml(
                "<DeleteResult><Error><Key>slow</Key><Code>SlowDown</Code>\
                 <Message>Reduce your request rate.</Message></Error></DeleteResult>",
            ))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path_regex("^/b/?$"))
            .and(query_param("delete", ""))
            .and(body_string_contains("denied"))
            .respond_with(xml(
                "<DeleteResult><Error><Key>denied</Key><Code>AccessDenied</Code>\
                 <Message>Access Denied</Message></Error></DeleteResult>",
            ))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path_regex("^/b/?$"))
            .and(query_param("delete", ""))
            .and(body_string_contains("broken"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;
        let o = objects(&server.uri());
        let e = o
            .delete_many(&["a".into(), "slow".into()])
            .await
            .unwrap_err();
        match &e {
            FaucetError::HttpStatus { status, url, body } => {
                assert_eq!(*status, 503);
                assert_eq!(url, "s3://b/slow");
                assert!(body.contains("SlowDown"), "{body}");
                assert!(body.contains("1 of 2 keys not deleted"), "{body}");
            }
            other => panic!("expected HttpStatus, got {other:?}"),
        }
        let e = o.delete_many(&["denied".into()]).await.unwrap_err();
        assert!(
            matches!(e, FaucetError::Sink(ref m) if m.contains("AccessDenied")),
            "{e:?}"
        );
        let e = o.delete_many(&["broken".into()]).await.unwrap_err();
        assert!(
            matches!(e, FaucetError::HttpStatus { status: 500, .. }),
            "{e:?}"
        );
        assert_eq!(delete_error_status("InternalError"), Some(500));
        assert_eq!(delete_error_status("ServiceUnavailable"), Some(503));
    }

    /// #783: every `UploadPartCopy` takes a permit from the sink's part
    /// budget, so no part is copied while the budget is spent.
    #[tokio::test]
    async fn a_multipart_copy_waits_for_the_part_budget() {
        use wiremock::matchers::{method, path, query_param};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("HEAD"))
            .and(path("/b/big"))
            .respond_with(ResponseTemplate::new(200).insert_header("content-length", "6442450944"))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/b/dst"))
            .and(query_param("uploads", ""))
            .respond_with(xml(
                "<InitiateMultipartUploadResult><UploadId>u3</UploadId></InitiateMultipartUploadResult>",
            ))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path("/b/dst"))
            .and(query_param("uploadId", "u3"))
            .respond_with(xml("<CopyPartResult><ETag>\"e\"</ETag></CopyPartResult>"))
            .expect(12)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/b/dst"))
            .and(query_param("uploadId", "u3"))
            .respond_with(xml(
                "<CompleteMultipartUploadResult><Key>dst</Key></CompleteMultipartUploadResult>",
            ))
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/b/big"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;
        let mut o = objects(&server.uri());
        o.concurrency = 4;
        let o = Arc::new(o);
        let held = o.part_slots.clone().acquire_owned().await.unwrap();
        let task = tokio::spawn({
            let o = o.clone();
            async move { o.rename("big", "dst").await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let copied = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.headers.contains_key("x-amz-copy-source-range"))
            .count();
        assert_eq!(copied, 0, "a part was copied without a permit");
        assert!(!task.is_finished());
        drop(held);
        task.await.unwrap().unwrap();
        o.part_slots.close();
        let e = o
            .copy_multipart("big", "dst", 6_442_450_944)
            .await
            .unwrap_err();
        assert!(e.to_string().contains("copy part"), "{e}");
    }
}
