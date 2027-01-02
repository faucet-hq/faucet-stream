//! Range-reading Parquet adapter (#619).
//!
//! The Parquet formats used to buffer a whole object into `Bytes` before
//! decoding, so peak memory was the size of the largest object — on a
//! multi-gigabyte file, an OOM. Parquet is random-access by design: its footer
//! locates every row group, so a reader that can fetch byte ranges decodes one
//! row group at a time.
//!
//! `object_store`'s `ParquetObjectReader` does this, but this crate talks to S3
//! through `aws-sdk-s3` — with its own credential chain, `endpoint_url`, and
//! checksum options — so adopting `object_store` here would mean a second,
//! divergent way to authenticate. A ranged `GetObject` is the same primitive
//! with none of that cost.
//!
//! **A short range is an error, never a silent truncation.** S3 answers a
//! range request with only the bytes it has, so a truncated object would
//! otherwise surface as a corrupt-Parquet error at best and a wrong value at
//! worst. Every fetch asserts it got exactly the bytes it asked for.

use std::ops::Range;
use std::sync::Arc;

use aws_sdk_s3::Client;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use tokio::io::AsyncReadExt;

/// Reads one S3 object's byte ranges on demand.
pub(crate) struct S3RangeReader {
    client: Client,
    bucket: String,
    key: String,
    len: u64,
    pin: Pin,
    recorder: Option<Arc<faucet_core::observability::RoundtripRecorder>>,
    calls: faucet_core::CallContext,
    max_range_bytes: u64,
}

/// What every range read is tied to, so all of them see the object as the
/// `HeadObject` saw it: the ETag as an `If-Match` precondition (a replaced
/// object gets a new ETag, versioned bucket or not), else the version. A
/// `VersionId` read is authorized as `s3:GetObjectVersion`, which a
/// least-privilege role often lacks, so it is only the fallback.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Pin {
    version_id: Option<String>,
    etag: Option<String>,
}

impl Pin {
    fn apply(
        &self,
        req: aws_sdk_s3::operation::get_object::builders::GetObjectFluentBuilder,
    ) -> aws_sdk_s3::operation::get_object::builders::GetObjectFluentBuilder {
        match (&self.etag, &self.version_id) {
            (Some(e), _) => req.if_match(e),
            (None, Some(v)) => req.version_id(v),
            (None, None) => req,
        }
    }
}

impl S3RangeReader {
    /// Resolve the object's length (one `HeadObject`) so the Parquet footer can
    /// be located. Cheaper than the whole-object `GetObject` it replaces even
    /// counting the extra round trip.
    pub(crate) async fn open(
        client: &Client,
        bucket: &str,
        key: &str,
        recorder: Option<Arc<faucet_core::observability::RoundtripRecorder>>,
        calls: faucet_core::CallContext,
    ) -> Result<Self, faucet_core::FaucetError> {
        if let Some(r) = &recorder {
            r.record("head");
        }
        let head = calls
            .call_once("head", async {
                Ok(client.head_object().bucket(bucket).key(key).send().await)
            })
            .await?
            .map_err(|e| {
                faucet_core::FaucetError::Source(format!(
                    "S3 head object error for key '{key}': {e}"
                ))
            })?;
        let len = head.content_length().ok_or_else(|| {
            faucet_core::FaucetError::Source(format!(
                "S3 object '{key}' reports no Content-Length, so its Parquet footer cannot be \
                 located; set verify_checksum to read it as a whole object instead"
            ))
        })?;
        let len = u64::try_from(len).map_err(|_| {
            faucet_core::FaucetError::Source(format!(
                "S3 object '{key}' reports a negative Content-Length ({len})"
            ))
        })?;
        let pin = Pin {
            version_id: head.version_id().map(str::to_string),
            etag: head.e_tag().map(str::to_string),
        };
        Ok(Self {
            client: client.clone(),
            bucket: bucket.to_string(),
            key: key.to_string(),
            len,
            pin,
            recorder,
            calls,
            max_range_bytes: faucet_core::file_format::DEFAULT_MAX_OBJECT_BYTES,
        })
    }

    /// Refuse a single range longer than `max` bytes (`max_object_bytes`),
    /// or one past the object's end, before any request.
    pub(crate) fn with_max_range_bytes(mut self, max: u64) -> Self {
        self.max_range_bytes = max;
        self
    }

    pub(crate) fn len(&self) -> u64 {
        self.len
    }

    async fn fetch(&self, range: Range<u64>) -> Result<Bytes, ParquetError> {
        let wanted = range.end.saturating_sub(range.start);
        if wanted == 0 {
            return Ok(Bytes::new());
        }
        check_range(&self.key, &range, self.len, self.max_range_bytes)?;
        let header = range_header(&range);
        if let Some(r) = &self.recorder {
            r.record("get");
        }
        let request = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(&self.key)
            .range(&header);
        let fetched = self
            .calls
            .call_once("get", async {
                let response = match self.pin.apply(request).send().await {
                    Ok(r) => r,
                    Err(e) if precondition_failed(&e) => return Ok(Err(replaced(&self.key))),
                    Err(e) => return Ok(Err(failed(&self.key, &header, "", e))),
                };
                if !matches_content_range(response.content_range(), &range, self.len) {
                    return Ok(Err(failed(
                        &self.key,
                        &header,
                        "",
                        format_args!(
                            "missing or invalid Content-Range (expected bytes {}-{}/{})",
                            range.start,
                            range.end - 1,
                            self.len
                        ),
                    )));
                }
                let mut bytes = Vec::new();
                Ok(response
                    .body
                    .into_async_read()
                    .take(wanted.saturating_add(1))
                    .read_to_end(&mut bytes)
                    .await
                    .map(|_| Bytes::from(bytes))
                    .map_err(|e| failed(&self.key, &header, " mid-stream", e)))
            })
            .await
            .map_err(|e| ParquetError::External(Box::new(e)))?;
        let bytes = fetched?;
        let received = bytes.len() as u64;
        if received < wanted {
            return Err(short(&self.key, &header, received, wanted));
        }
        if received > wanted {
            return Err(failed(
                &self.key,
                &header,
                "",
                "body exceeds the requested range",
            ));
        }
        Ok(bytes)
    }
}

fn matches_content_range(value: Option<&str>, range: &Range<u64>, len: u64) -> bool {
    let Some((unit, bounds)) = value.and_then(|text| text.trim().split_once(' ')) else {
        return false;
    };
    let Some((interval, total)) = bounds.split_once('/') else {
        return false;
    };
    let Some((first, last)) = interval.split_once('-') else {
        return false;
    };
    let number = |text: &str| {
        text.bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| text.parse::<u64>().ok())
            .flatten()
    };
    unit.eq_ignore_ascii_case("bytes")
        && number(first) == Some(range.start)
        && number(last) == range.end.checked_sub(1)
        && number(total) == Some(len)
}

/// The inclusive-on-both-ends HTTP range header for `range`.
///
/// Its own function because an off-by-one here reads the wrong bytes rather
/// than failing — the one arithmetic mistake in this file that would corrupt
/// data instead of erroring.
fn range_header(range: &Range<u64>) -> String {
    format!("bytes={}-{}", range.start, range.end.saturating_sub(1))
}

/// Refuse a range past the object's end or longer than `max_object_bytes`
/// before any request: the ranges come from the object's own footer.
fn check_range(key: &str, range: &Range<u64>, len: u64, max: u64) -> Result<(), ParquetError> {
    let wanted = range.end.saturating_sub(range.start);
    let refused = if range.end > len {
        format!(
            "S3 object '{key}' asks for bytes {}..{} but is {len} bytes; its Parquet metadata \
             is corrupt",
            range.start, range.end
        )
    } else if wanted > max {
        format!(
            "range {}..{} of S3 object '{key}' is {wanted} bytes, more than the {max} bytes one \
             read may fetch (max_object_bytes)",
            range.start, range.end
        )
    } else {
        return Ok(());
    };
    Err(ParquetError::External(Box::new(std::io::Error::other(
        refused,
    ))))
}

/// A range read that failed outright.
fn failed(key: &str, header: &str, when: &str, cause: impl std::fmt::Display) -> ParquetError {
    ParquetError::External(Box::new(std::io::Error::other(format!(
        "S3 ranged read for '{key}' ({header}) failed{when}: {cause}"
    ))))
}

fn precondition_failed<E>(e: &aws_sdk_s3::error::SdkError<E>) -> bool {
    e.raw_response().is_some_and(|r| r.status().as_u16() == 412)
}

/// The object changed after the read began.
fn replaced(key: &str) -> ParquetError {
    ParquetError::External(Box::new(std::io::Error::other(format!(
        "S3 object '{key}' was replaced while it was being read (its ETag no longer matches); \
         rerun to read the new version"
    ))))
}

/// A range read that returned fewer bytes than were asked for.
///
/// Its own error rather than a truncated buffer handed to the Parquet decoder:
/// silently short bytes read as corrupt column data, which is a wrong-value bug
/// rather than a failure.
fn short(key: &str, header: &str, got: u64, wanted: u64) -> ParquetError {
    ParquetError::External(Box::new(std::io::Error::other(format!(
        "S3 returned {got} bytes for '{key}' range {header} but {wanted} were requested — the \
         object is truncated or was replaced mid-read"
    ))))
}

impl AsyncFileReader for S3RangeReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, Result<Bytes, ParquetError>> {
        self.fetch(range).boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, Result<Vec<Bytes>, ParquetError>> {
        async move {
            // Every original range is validated before any request.
            for r in &ranges {
                if r.end > r.start {
                    check_range(&self.key, r, self.len, self.max_range_bytes)?;
                }
            }
            let max_merged = self.max_range_bytes.min(32 << 20);
            let this = &*self;
            faucet_core::file_format::ranges::get_coalesced(
                &ranges,
                faucet_core::file_format::ranges::DEFAULT_COALESCE_GAP,
                max_merged,
                |r| this.fetch(r).boxed(),
            )
            .await
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, Result<Arc<ParquetMetaData>, ParquetError>> {
        async move {
            let mut reader = ParquetMetaDataReader::new();
            if let Some(opts) = options {
                reader = reader
                    .with_column_index_policy(opts.column_index_policy())
                    .with_offset_index_policy(opts.offset_index_policy());
            }
            let len = self.len;
            Ok(Arc::new(reader.load_and_finish(self, len).await?))
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_range_header_is_inclusive_on_both_ends() {
        // `0..4` is four bytes: 0,1,2,3. Emitting `bytes=0-4` would read a
        // fifth byte and shift every subsequent column value.
        assert_eq!(range_header(&(0..4)), "bytes=0-3");
        assert_eq!(range_header(&(1_000..1_001)), "bytes=1000-1000");
    }

    #[test]
    fn a_content_range_matches_the_requested_interval_and_object_size() {
        let range = 8..12;
        assert!(matches_content_range(Some("bytes 8-11/32"), &range, 32));
        assert!(matches_content_range(Some("BYTES 08-011/032"), &range, 32));
        for value in [
            None,
            Some("bytes 9-12/32"),
            Some("bytes 8-10/32"),
            Some("bytes 8-11/33"),
            Some("bytes 8-11/*"),
            Some("bytes +8-11/32"),
            Some("items 8-11/32"),
            Some("bytes 8-11/32, bytes 8-11/32"),
        ] {
            assert!(!matches_content_range(value, &range, 32), "{value:?}");
        }
    }

    #[test]
    fn a_range_past_the_end_or_over_the_cap_is_refused() {
        assert!(check_range("k", &(0..10), 10, 10).is_ok());
        let e = check_range("k", &(5..11), 10, 100).unwrap_err().to_string();
        assert!(e.contains("'k'") && e.contains("corrupt"), "{e}");
        let e = check_range("k", &(0..10), 10, 9).unwrap_err().to_string();
        assert!(
            e.contains("10 bytes") && e.contains("max_object_bytes"),
            "{e}"
        );
    }

    #[test]
    fn a_failed_range_names_the_object_and_the_bytes() {
        // Without both, a partial-read bug in a multi-gigabyte scan is
        // undiagnosable.
        let msg = failed("o.parquet", "bytes=128-255", "", "connection refused").to_string();
        assert!(msg.contains("o.parquet"), "{msg}");
        assert!(msg.contains("bytes=128-255"), "{msg}");
        assert!(msg.contains("connection refused"), "{msg}");

        let mid = failed("o.parquet", "bytes=0-63", " mid-stream", "reset").to_string();
        assert!(
            mid.contains("mid-stream"),
            "a failure part-way through must say so: {mid}"
        );
    }

    #[test]
    fn every_range_read_is_pinned_to_the_object_the_head_saw() {
        let client = Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .build(),
        );
        let get = || client.get_object().bucket("b").key("k");
        let versioned = Pin {
            version_id: Some("v1".into()),
            etag: Some("\"e\"".into()),
        };
        let req = versioned.apply(get());
        assert_eq!(req.get_if_match().as_deref(), Some("\"e\""));
        assert_eq!(
            req.get_version_id(),
            &None,
            "no s3:GetObjectVersion needed when an ETag pins the read"
        );
        let version_only = Pin {
            version_id: Some("v1".into()),
            etag: None,
        };
        assert_eq!(
            version_only.apply(get()).get_version_id().as_deref(),
            Some("v1")
        );
        let none = Pin::default().apply(get());
        assert!(none.get_if_match().is_none() && none.get_version_id().is_none());
        assert!(replaced("o.parquet").to_string().contains("replaced"));
    }

    #[test]
    fn a_short_range_reports_both_counts() {
        let msg = short("o.parquet", "bytes=1000-1999", 400, 1_000).to_string();
        assert!(msg.contains("400 bytes"), "{msg}");
        assert!(msg.contains("1000 were requested"), "{msg}");
        assert!(
            msg.contains("truncated"),
            "the message must say what it means: {msg}"
        );
    }
}
