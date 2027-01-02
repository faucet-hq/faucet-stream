//! The SQS `Source` implementation: long-poll `ReceiveMessage`, buffer to
//! `batch_size`, delete each page's receipt handles **after** the page has been
//! written downstream, and terminate on `idle_timeout_secs` / `max_messages`.
//!
//! ## Why deletion happens after the yield
//!
//! In an `async_stream` generator, statements before a `yield` run *before* the
//! consumer sees the page; statements after it resume only once the consumer has
//! come back for the next one — i.e. after the pipeline wrote the page to the
//! sink and persisted it. Deleting on the near side of the `yield` would destroy
//! the messages before anything durable had happened, so a sink error, an abort,
//! or a crash would lose them permanently: at-most-once.
//!
//! So each page's receipt handles are parked in `pending` and deleted at the top
//! of the following iteration (and once more after the final page resumes). A
//! failure anywhere in between simply means the deletes never happen and SQS
//! redelivers after the visibility timeout — at-least-once, as documented. This
//! mirrors the Pub/Sub and NATS sources, which ack the same way (#456 C1).

use crate::config::{MAX_RECEIVE_BATCH, SqsSourceConfig};
use aws_sdk_sqs::Client;
use aws_sdk_sqs::types::{
    ChangeMessageVisibilityBatchRequestEntry, DeleteMessageBatchRequestEntry,
};
use faucet_core::io::{CallContext, CallSlot};
use faucet_core::lease::LeaseExtender;
use faucet_core::{FaucetError, Stream, StreamPage};
use serde_json::Value;
use std::pin::Pin;
use std::time::{Duration, Instant};

/// AWS SQS source. See the crate README for semantics.
pub struct SqsSource {
    config: SqsSourceConfig,
    client: Client,
    calls: CallSlot,
}

/// Decode one SQS message body: the parsed JSON value if the body is valid
/// JSON, otherwise the raw body wrapped as a JSON string. Pure.
pub(crate) fn decode_body(body: &str) -> Value {
    faucet_core::fidelity::from_str(body).unwrap_or_else(|_| Value::String(body.to_string()))
}

/// `DeleteMessageBatch` requests one page may have open at once.
const DELETE_CONCURRENCY: usize = 8;

/// Pause after an empty short-poll receive.
const EMPTY_RECEIVE_BACKOFF: Duration = Duration::from_millis(500);

/// `{ message_id, attributes, payload }` for `include_metadata: true`; string
/// and number attributes keep their value, binary ones are base64. Pure.
pub(crate) fn with_metadata(
    payload: Value,
    message_id: Option<&str>,
    attributes: Option<
        &std::collections::HashMap<String, aws_sdk_sqs::types::MessageAttributeValue>,
    >,
) -> Value {
    use base64::Engine as _;
    let attrs: serde_json::Map<String, Value> = attributes
        .into_iter()
        .flatten()
        .map(|(k, v)| {
            let value = match (v.string_value(), v.binary_value()) {
                (Some(s), _) => Value::String(s.to_string()),
                (None, Some(b)) => {
                    Value::String(base64::engine::general_purpose::STANDARD.encode(b.as_ref()))
                }
                (None, None) => Value::Null,
            };
            (k.clone(), value)
        })
        .collect();
    serde_json::json!({
        "message_id": message_id,
        "attributes": attrs,
        "payload": payload,
    })
}

/// The informational bookmark every page carries. The broker, not faucet,
/// tracks the queue position; the bookmark exists so the pipeline flushes the
/// sink before resuming the generator, which is when the page's messages are
/// deleted (MSG-07). Pure.
pub(crate) fn page_bookmark(queue_url: &str, consumed: usize) -> Value {
    serde_json::json!({ "queue": queue_url, "consumed": consumed })
}

/// Drop `deleted` receipt handles from the lease's held set in one pass.
pub(crate) fn release_handles(held: &mut Vec<String>, deleted: &[String]) {
    if deleted.is_empty() {
        return;
    }
    let gone: std::collections::HashSet<&str> = deleted.iter().map(String::as_str).collect();
    held.retain(|h| !gone.contains(h.as_str()));
}

/// Swap a redelivered message's stale handle for its new one in the lease's
/// held set. Redelivery is rare, so a scan is fine.
pub(crate) fn swap_held_handle(held: &mut [String], old: &str, new: &str) {
    if let Some(slot) = held.iter_mut().find(|h| h.as_str() == old) {
        *slot = new.to_string();
    }
}

/// One message whose visibility could not be renewed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RenewFailure {
    /// Position of the message's handle in the held set.
    pub handle_index: usize,
    /// The service's error code for the entry.
    pub code: String,
    /// The service says the request was at fault: an invalid or expired
    /// receipt handle, i.e. the message has become visible again.
    pub sender_fault: bool,
}

/// What one visibility renewal tick did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct RenewReport {
    /// Messages whose visibility was renewed.
    pub renewed: usize,
    /// Messages the service refused to renew, per entry (a 200 response can
    /// carry failed entries) (#1168 R215).
    pub failed: Vec<RenewFailure>,
}

/// Renew the visibility timeout of `handles`, chunked to the 10-entry API cap.
/// Best-effort: a failure is logged and the message may be redelivered. Entry
/// failures inside a successful response are read, not ignored: one warning per
/// tick names how many failed and the first codes, and
/// `faucet_source_lease_renewal_failures_total{connector="sqs"}` counts them.
pub(crate) async fn extend_visibility(
    client: Client,
    calls: CallContext,
    queue_url: String,
    handles: Vec<String>,
    secs: i32,
) -> RenewReport {
    let mut report = RenewReport::default();
    for (n, chunk) in handles.chunks(MAX_RECEIVE_BATCH as usize).enumerate() {
        let entries: Result<Vec<_>, _> = chunk
            .iter()
            .enumerate()
            .map(|(i, rh)| {
                ChangeMessageVisibilityBatchRequestEntry::builder()
                    .id(i.to_string())
                    .receipt_handle(rh)
                    .visibility_timeout(secs)
                    .build()
            })
            .collect();
        let Ok(entries) = entries else { continue };
        let sent = calls
            .call("visibility", || async {
                Ok(client
                    .change_message_visibility_batch()
                    .queue_url(&queue_url)
                    .set_entries(Some(entries.clone()))
                    .send()
                    .await)
            })
            .await;
        let error = match sent {
            Ok(Ok(out)) => {
                let base = n * MAX_RECEIVE_BATCH as usize;
                report.renewed += out.successful().len();
                for f in out.failed() {
                    let Ok(position) = f.id().parse::<usize>() else {
                        continue;
                    };
                    report.failed.push(RenewFailure {
                        handle_index: base + position,
                        code: f.code().to_string(),
                        sender_fault: f.sender_fault(),
                    });
                }
                continue;
            }
            Ok(Err(e)) => e.into_service_error().to_string(),
            Err(e) => e.to_string(),
        };
        tracing::warn!(
            queue = %queue_url,
            error = %error,
            "sqs: visibility renewal failed; held messages may be redelivered"
        );
    }
    if !report.failed.is_empty() {
        let codes: Vec<&str> = report
            .failed
            .iter()
            .take(3)
            .map(|f| f.code.as_str())
            .collect();
        let expired = report.failed.iter().any(|f| f.sender_fault);
        metrics::counter!(
            "faucet_source_lease_renewal_failures_total",
            "connector" => "sqs"
        )
        .increment(report.failed.len() as u64);
        tracing::warn!(
            queue = %queue_url,
            failed = report.failed.len(),
            codes = ?codes,
            sender_fault = expired,
            "sqs: visibility renewal was refused for some messages (an invalid or expired \
             receipt handle means the message became visible again); they may be redelivered \
             and processed twice"
        );
    }
    report
}

/// The long-poll wait for the next `ReceiveMessage`: the configured wait, but
/// never longer than what is left of the idle window (at least one second), so
/// idle termination overshoots by at most a second instead of a whole poll
/// (#1168 R217). A `0` wait (short polling) stays `0`. Pure.
pub(crate) fn receive_wait(
    configured: i32,
    idle: Option<Duration>,
    since_activity: Duration,
) -> i32 {
    let Some(idle) = idle else {
        return configured;
    };
    if configured <= 0 {
        return configured;
    }
    let remaining = idle.saturating_sub(since_activity).as_secs();
    configured.min(i32::try_from(remaining.max(1)).unwrap_or(i32::MAX))
}

/// Receipt handles a buffered read keeps un-deleted until the whole read has
/// succeeded (#1168 R216).
type Deferred = std::sync::Arc<std::sync::Mutex<Vec<String>>>;

impl SqsSource {
    /// Create a new SQS source. Validates the config and builds the AWS client;
    /// no queue I/O happens until the first `ReceiveMessage` at stream time
    /// (construction is offline).
    pub async fn new(config: SqsSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let client = faucet_common_sqs::build_client(
            config.region.as_deref(),
            config.endpoint_url.as_deref(),
            &config.credentials,
        )
        .await?;
        Ok(Self {
            config,
            client,
            calls: CallSlot::new(CallContext::new()),
        })
    }

    /// Delete a page's receipt handles, chunked to the 10-entry API cap, up to
    /// [`DELETE_CONCURRENCY`] requests at a time. A whole-request failure
    /// propagates as a typed error; per-entry failures are logged and left for
    /// SQS to redeliver (at-least-once).
    async fn delete_handles(&self, handles: &[String]) -> Result<(), FaucetError> {
        faucet_core::batching::map_concurrent(
            handles
                .chunks(MAX_RECEIVE_BATCH as usize)
                .map(<[String]>::to_vec),
            DELETE_CONCURRENCY,
            |chunk| async move { self.delete_chunk(&chunk).await },
        )
        .await
        .map(|_| ())
    }

    /// [`delete_handles`](Self::delete_handles) for the final settlement of a
    /// buffered read: every chunk is attempted and the outcome says how many
    /// handles were deleted, so the caller can still return the records of the
    /// messages that are gone from the queue.
    async fn settle_handles(&self, handles: &[String]) -> Settlement {
        let results = faucet_core::batching::map_concurrent(
            handles
                .chunks(MAX_RECEIVE_BATCH as usize)
                .map(<[String]>::to_vec),
            DELETE_CONCURRENCY,
            |chunk| async move {
                let n = chunk.len();
                Ok::<_, FaucetError>((n, self.delete_chunk(&chunk).await))
            },
        )
        .await
        .unwrap_or_default();
        let mut out = Settlement {
            settled: 0,
            unsettled: 0,
            first: None,
        };
        for (n, r) in results {
            match r {
                Ok(()) => out.settled += n,
                Err(e) => {
                    out.unsettled += n;
                    out.first.get_or_insert(e);
                }
            }
        }
        out
    }

    async fn delete_chunk(&self, chunk: &[String]) -> Result<(), FaucetError> {
        let entries: Vec<DeleteMessageBatchRequestEntry> = chunk
            .iter()
            .enumerate()
            .map(|(i, rh)| {
                DeleteMessageBatchRequestEntry::builder()
                    .id(i.to_string())
                    .receipt_handle(rh)
                    .build()
                    .map_err(|e| {
                        FaucetError::Source(format!("sqs: delete entry build failed: {e}"))
                    })
            })
            .collect::<Result<_, _>>()?;
        let out = self
            .calls
            .call("delete", || async {
                Ok(self
                    .client
                    .delete_message_batch()
                    .queue_url(&self.config.queue_url)
                    .set_entries(Some(entries.clone()))
                    .send()
                    .await)
            })
            .await?
            .map_err(|e| {
                FaucetError::Source(format!(
                    "sqs: DeleteMessageBatch on '{}' failed: {}",
                    self.config.queue_url,
                    e.into_service_error()
                ))
            })?;
        for f in out.failed() {
            tracing::warn!(
                queue = %self.config.queue_url,
                id = f.id(),
                code = f.code(),
                "sqs: message delete failed; message will be redelivered"
            );
        }
        Ok(())
    }
}

impl SqsSource {
    /// The drain loop behind both the streaming and the buffered read.
    /// `defer = None` deletes each page after it is written (the streaming
    /// contract); `defer = Some(..)` keeps every page's handles and hands them
    /// over when the stream ends cleanly.
    fn pages<'a>(
        &'a self,
        defer: Option<Deferred>,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        let batch_size = self.config.batch_size;
        let chunk = if batch_size == 0 {
            usize::MAX
        } else {
            batch_size
        };

        let fifo = faucet_common_sqs::is_fifo(&self.config.queue_url);

        Box::pin(async_stream::try_stream! {
            let idle = self.config.idle_timeout_secs.map(Duration::from_secs);
            let max = self.config.max_messages;
            // `buffer` and `handles` stay index-aligned: one handle slot per
            // buffered record (None if a message somehow lacked a receipt
            // handle — such a record is emitted but not deleted, so SQS
            // redelivers it, preserving at-least-once).
            let mut buffer: Vec<Value> = Vec::new();
            let mut handles: Vec<Option<String>> = Vec::new();
            // Receipt handles of pages already yielded but not yet deleted. Drained
            // at the top of the next iteration — by then the consumer has resumed
            // us, so the page is durable downstream (see the module docs).
            let mut pending: Vec<String> = Vec::new();
            // A buffered read keeps its collected pages' handles here, un-deleted.
            let mut kept: Vec<String> = Vec::new();
            // A buffered read holds every message until the read ends; a lease
            // that lapses (no renewal, or a failed one) makes SQS hand a message
            // out again with a new receipt handle. Keyed by MessageId: the
            // record is kept once and its handle replaced by the newest one,
            // which is the only one SQS honours for the final delete.
            let mut seen: std::collections::HashMap<String, String> =
                std::collections::HashMap::new();
            let mut redelivered = 0usize;
            let mut total = 0usize;
            let mut last_activity = Instant::now();
            let renew_secs = self.config.visibility_extension_secs;
            let lease = (renew_secs > 0).then(|| {
                let client = self.client.clone();
                let calls = self.calls.get();
                let queue = self.config.queue_url.clone();
                LeaseExtender::spawn(
                    Duration::from_secs(u64::from(renew_secs / 3).max(1)),
                    move |handles: Vec<String>| {
                        let (client, calls, queue) =
                            (client.clone(), calls.clone(), queue.clone());
                        async move {
                            let _ =
                                extend_visibility(client, calls, queue, handles, renew_secs as i32)
                                    .await;
                        }
                    },
                )
            });

            loop {
                if !pending.is_empty() {
                    let deleted = std::mem::take(&mut pending);
                    self.delete_handles(&deleted).await?;
                    if let Some(l) = &lease {
                        l.update(|v| release_handles(v, &deleted));
                    }
                }

                // Reached the message cap → stop.
                let remaining = match max {
                    Some(m) if total >= m => break,
                    Some(m) => Some(m - total),
                    None => None,
                };
                let want = remaining
                    .map_or(MAX_RECEIVE_BATCH, |r| r.min(MAX_RECEIVE_BATCH as usize) as i32);

                let resp = self
                    .calls
                    .call("receive", || async {
                        let mut receive = self
                            .client
                            .receive_message()
                            .queue_url(&self.config.queue_url)
                            .max_number_of_messages(want)
                            .wait_time_seconds(receive_wait(
                                self.config.wait_time_seconds,
                                idle,
                                last_activity.elapsed(),
                            ));
                        // Start each lease at the renewed window, so a queue whose own
                        // timeout is shorter than the renewal interval cannot redeliver.
                        if renew_secs > 0 {
                            receive = receive.visibility_timeout(renew_secs as i32);
                        }
                        if self.config.include_metadata {
                            receive = receive.message_attribute_names("All");
                        }
                        Ok(receive.send().await)
                    })
                    .await?
                    .map_err(|e| {
                        FaucetError::Source(format!(
                            "sqs: ReceiveMessage on '{}' failed: {}",
                            self.config.queue_url,
                            e.into_service_error()
                        ))
                    })?;

                let messages = resp.messages();
                if messages.is_empty() {
                    if let Some(window) = idle
                        && last_activity.elapsed() >= window
                    {
                        tracing::info!(
                            queue = %self.config.queue_url,
                            idle_secs = window.as_secs(),
                            "sqs: idle termination reached"
                        );
                        break;
                    }
                    // A short poll returns at once when the queue is empty;
                    // back off instead of spinning (#789 MSG-93).
                    if self.config.wait_time_seconds == 0 {
                        self.calls.wait(EMPTY_RECEIVE_BACKOFF).await?;
                    }
                    continue;
                }
                last_activity = Instant::now();

                // Handles of this receive, added to the lease set once.
                let mut fresh: Vec<String> = Vec::new();
                for msg in messages {
                    if defer.is_some()
                        && let (Some(id), Some(handle)) = (msg.message_id(), msg.receipt_handle())
                        && let Some(old) = seen.insert(id.to_string(), handle.to_string())
                    {
                        replace_handle(&mut handles, &mut kept, &old, handle);
                        swap_held_handle(&mut fresh, &old, handle);
                        if let Some(l) = &lease {
                            l.update(|v| swap_held_handle(v, &old, handle));
                        }
                        if redelivered == 0 {
                            tracing::warn!(
                                queue = %self.config.queue_url,
                                "sqs: a message was received again during a buffered read (its \
                                 visibility lease lapsed); it is returned once and deleted with \
                                 its newest receipt handle. Set visibility_extension_secs, or \
                                 use stream_pages, for reads longer than the queue's visibility \
                                 timeout"
                            );
                        }
                        redelivered += 1;
                        continue;
                    }
                    let body = decode_body(msg.body().unwrap_or(""));
                    buffer.push(if self.config.include_metadata {
                        with_metadata(body, msg.message_id(), msg.message_attributes())
                    } else {
                        body
                    });
                    handles.push(msg.receipt_handle().map(str::to_string));
                    fresh.extend(msg.receipt_handle().map(str::to_string));
                    total += 1;
                }
                if let Some(l) = &lease {
                    l.extend(fresh);
                }

                // Emit every full page. Its handles are parked, not deleted: the
                // page is not durable until the consumer resumes us. The page
                // carries a bookmark so the pipeline flushes the sink before it
                // resumes us — otherwise a buffering sink could still hold the
                // records when they are deleted.
                // A FIFO queue hands out nothing more from a message group while
                // earlier messages of it are in flight, so a page waiting to
                // fill would stall a single-group queue: emit (and so delete)
                // after every receive instead (#789 MSG-48).
                let page_size = if fifo { buffer.len().max(1) } else { chunk };
                while buffer.len() >= page_size && !buffer.is_empty() {
                    let take = page_size.min(buffer.len());
                    let page: Vec<Value> = buffer.drain(..take).collect();
                    let to_delete: Vec<String> =
                        handles.drain(..take).flatten().collect();
                    if defer.is_some() {
                        kept.extend(to_delete);
                    } else {
                        pending.extend(to_delete);
                    }
                    yield StreamPage {
                        records: page,
                        bookmark: Some(page_bookmark(&self.config.queue_url, total)),
                    };
                    // The idle window restarts when the pipeline resumes us, not
                    // when the last message arrived (#1168 R217).
                    last_activity = Instant::now();
                }

                if let Some(m) = max
                    && total >= m
                {
                    tracing::info!(
                        queue = %self.config.queue_url,
                        max = m,
                        "sqs: max_messages reached"
                    );
                    break;
                }
            }

            // Flush whatever is left as a final (short) page, then delete the
            // last two pages' handles: `pending` (yielded in the loop above) and
            // this page's, which is durable once the consumer resumes us. If the
            // consumer stops polling instead, nothing is deleted and SQS
            // redelivers — the safe direction.
            if !buffer.is_empty() {
                let to_delete: Vec<String> = handles.into_iter().flatten().collect();
                if defer.is_some() {
                    kept.extend(to_delete);
                } else {
                    pending.extend(to_delete);
                }
                yield StreamPage {
                    records: buffer,
                    bookmark: Some(page_bookmark(&self.config.queue_url, total)),
                };
            }
            if let Some(deferred) = &defer {
                deferred.lock().unwrap_or_else(|p| p.into_inner()).append(&mut kept);
            }
            if !pending.is_empty() {
                self.delete_handles(&pending).await?;
            }
            drop(lease);
            tracing::info!(
                queue = %self.config.queue_url,
                records = total,
                "sqs source stream complete"
            );
        })
    }
}

/// Replace a buffered message's stale receipt handle `old` with `new`,
/// wherever it is held: not yet paged (`handles`) or paged and kept for the
/// final settlement (`kept`). Returns whether it was found.
fn replace_handle(
    handles: &mut [Option<String>],
    kept: &mut [String],
    old: &str,
    new: &str,
) -> bool {
    if let Some(slot) = handles.iter_mut().find(|h| h.as_deref() == Some(old)) {
        *slot = Some(new.to_string());
        return true;
    }
    if let Some(slot) = kept.iter_mut().find(|h| h.as_str() == old) {
        *slot = new.to_string();
        return true;
    }
    false
}

/// How far the final settlement of a buffered read got.
pub(crate) struct Settlement {
    /// Receipt handles deleted.
    pub(crate) settled: usize,
    /// Receipt handles not deleted (SQS redelivers them).
    pub(crate) unsettled: usize,
    /// The first failure.
    pub(crate) first: Option<FaucetError>,
}

/// What a settlement that failed part-way means for the caller. Nothing deleted:
/// the error is returned, every message is redelivered and no record is lost.
/// Some deleted: those messages are gone from the queue, so their records must
/// reach the caller; the rest are redelivered (a duplicate, never a loss), and
/// the failure is warned and counted.
pub(crate) fn finish_settlement(s: Settlement) -> Result<(), FaucetError> {
    let Some(first) = s.first else {
        return Ok(());
    };
    if s.settled == 0 {
        return Err(first);
    }
    metrics::counter!("faucet_source_unsettled_total", "connector" => "sqs")
        .increment(s.unsettled as u64);
    tracing::warn!(
        settled = s.settled,
        unsettled = s.unsettled,
        error = %first,
        "sqs source: settling the buffered read stopped part-way; the undeleted messages will be redelivered"
    );
    Ok(())
}

#[faucet_core::async_trait]
impl faucet_core::Source for SqsSource {
    /// Drain the queue to termination (`idle_timeout_secs` / `max_messages` —
    /// at least one is enforced at construction) and return every message.
    ///
    /// A buffered read defers settlement: nothing is deleted until every page
    /// was collected, so a later error returns the error with no message
    /// deleted (SQS redelivers them). A FIFO queue is refused: it withholds a
    /// message group until earlier messages are settled, so a buffered read
    /// would either stall or settle per page and lose messages on a later error
    /// (#1168 R216).
    async fn fetch_with_context(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        use futures::StreamExt;
        let _ = context;
        if faucet_common_sqs::is_fifo(&self.config.queue_url) {
            return Err(FaucetError::Config(
                "sqs: a buffered read of a FIFO queue is not supported: the broker withholds a \
                 message group until earlier messages are settled, and settling per page would \
                 lose messages on a later error; use stream_pages (the pipeline path)"
                    .into(),
            ));
        }
        let deferred = Deferred::default();
        let mut pages = self.pages(Some(deferred.clone()));
        let mut all = Vec::new();
        while let Some(page) = pages.next().await {
            all.extend(page?.records);
        }
        drop(pages);
        let handles = std::mem::take(&mut *deferred.lock().unwrap_or_else(|p| p.into_inner()));
        if !handles.is_empty() {
            finish_settlement(self.settle_handles(&handles).await)?;
        }
        Ok(all)
    }

    fn stream_pages<'a>(
        &'a self,
        _context: &'a std::collections::HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        self.pages(None)
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(SqsSourceConfig))
            .expect("schema serialization")
    }

    fn consumes_destructively(&self) -> bool {
        true
    }

    fn connector_name(&self) -> &'static str {
        "sqs"
    }

    fn set_call_context(&self, ctx: CallContext) {
        self.calls.install(ctx);
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.calls.install_recorder(recorder);
    }

    fn dataset_uri(&self) -> String {
        let name = self
            .config
            .queue_url
            .rsplit('/')
            .find(|s| !s.is_empty())
            .unwrap_or(self.config.queue_url.as_str());
        format!(
            "sqs://{}/{}",
            self.config.region.as_deref().unwrap_or("default"),
            name
        )
    }

    /// Side-effect-free probe: `GetQueueAttributes` (no messages consumed). The
    /// default first-page probe could block for the full long-poll window on a
    /// quiet queue.
    async fn check(
        &self,
        ctx: &faucet_core::CheckContext,
    ) -> Result<faucet_core::CheckReport, FaucetError> {
        use faucet_core::{CheckReport, Probe};
        let start = std::time::Instant::now();
        let sent = self
            .calls
            .get()
            .with_timeout(ctx.timeout)
            .call("attributes", || async {
                Ok(self
                    .client
                    .get_queue_attributes()
                    .queue_url(&self.config.queue_url)
                    .send()
                    .await)
            })
            .await;
        let probe = match sent {
            Err(FaucetError::Timeout { .. }) => {
                Probe::fail("get_queue_attributes", start.elapsed(), "timed out")
            }
            Err(e) => Probe::fail("get_queue_attributes", start.elapsed(), e.to_string()),
            Ok(Ok(_)) => Probe::pass("get_queue_attributes", start.elapsed()),
            Ok(Err(e)) => Probe::fail(
                "get_queue_attributes",
                start.elapsed(),
                e.into_service_error().to_string(),
            ),
        };
        Ok(CheckReport::single(probe))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    /// The value-fidelity corpus (#885): every record, serialized the way a
    /// producer sends it, decodes back unchanged.
    #[test]
    fn the_fidelity_corpus_decodes_unchanged() {
        use faucet_conformance::fidelity;
        let sent = fidelity::corpus();
        let mut landed = Vec::new();
        for record in &sent {
            let bytes = serde_json::to_vec(record).unwrap();
            landed.push(decode_body(std::str::from_utf8(&bytes).unwrap()));
        }
        fidelity::assert_round_trip(&sent, &landed, fidelity::Tolerance::exact());
    }

    #[test]
    fn metadata_wraps_the_body_with_id_and_attributes() {
        use aws_sdk_sqs::primitives::Blob;
        use aws_sdk_sqs::types::MessageAttributeValue;
        let mut attrs = std::collections::HashMap::new();
        attrs.insert(
            "tenant".to_string(),
            MessageAttributeValue::builder()
                .data_type("String")
                .string_value("t1")
                .build()
                .unwrap(),
        );
        attrs.insert(
            "raw".to_string(),
            MessageAttributeValue::builder()
                .data_type("Binary")
                .binary_value(Blob::new(vec![0xff]))
                .build()
                .unwrap(),
        );
        attrs.insert(
            "none".to_string(),
            MessageAttributeValue::builder()
                .data_type("String")
                .build()
                .unwrap(),
        );
        assert_eq!(
            with_metadata(serde_json::json!({"a": 1}), Some("m-1"), Some(&attrs)),
            serde_json::json!({
                "message_id": "m-1",
                "attributes": {"tenant": "t1", "raw": "/w==", "none": null},
                "payload": {"a": 1}
            })
        );
        assert_eq!(
            with_metadata(serde_json::json!(1), None, None)["attributes"],
            serde_json::json!({})
        );
    }
    use faucet_core::Source as _;

    fn decode(s: &str) -> Value {
        decode_body(s)
    }

    #[test]
    fn decode_body_parses_json_else_string() {
        assert_eq!(decode(r#"{"a":1}"#), serde_json::json!({"a": 1}));
        assert_eq!(decode("[1,2,3]"), serde_json::json!([1, 2, 3]));
        assert_eq!(decode("not json"), Value::String("not json".into()));
        assert_eq!(decode(""), Value::String(String::new()));
    }

    async fn offline_source(mut config: SqsSourceConfig) -> SqsSource {
        config.endpoint_url = Some("http://127.0.0.1:1".into()); // unroutable
        config.region = Some("us-east-1".into());
        config.credentials = faucet_common_sqs::SqsCredentials::AccessKey {
            access_key_id: "test".into(),
            secret_access_key: "test".into(),
            session_token: None,
        };
        SqsSource::new(config).await.expect("source builds")
    }

    #[tokio::test]
    async fn new_validates_config() {
        let err = match SqsSource::new(SqsSourceConfig::new("https://q")).await {
            Err(e) => e,
            Ok(_) => panic!("config without a termination knob must be rejected"),
        };
        assert!(err.to_string().contains("idle_timeout_secs"), "{err}");
    }

    #[tokio::test]
    async fn identity_overrides() {
        let mut cfg = SqsSourceConfig::new("https://sqs.us-east-1.amazonaws.com/1/events");
        cfg.max_messages = Some(10);
        let source = offline_source(cfg).await;
        assert_eq!(source.connector_name(), "sqs");
        assert_eq!(source.dataset_uri(), "sqs://us-east-1/events");
        assert_eq!(source.state_key(), None);
        assert!(!source.supports_exactly_once());
        let schema = source.config_schema();
        assert!(
            schema["properties"]["queue_url"].is_object(),
            "schema exposes config fields"
        );
    }

    #[tokio::test]
    async fn stream_pages_surfaces_receive_errors() {
        use futures::StreamExt;
        let mut cfg = SqsSourceConfig::new("https://q");
        cfg.max_messages = Some(10);
        cfg.wait_time_seconds = 0;
        let source = offline_source(cfg).await;
        let ctx = std::collections::HashMap::new();
        let mut pages = source.stream_pages(&ctx, 10);
        let first = pages.next().await.expect("one item");
        let err = first.unwrap_err();
        assert!(err.to_string().contains("ReceiveMessage"), "{err}");
    }

    #[tokio::test]
    async fn check_probe_fails_cleanly_offline() {
        let mut cfg = SqsSourceConfig::new("https://q");
        cfg.max_messages = Some(10);
        let source = offline_source(cfg).await;
        let report = source
            .check(&faucet_core::CheckContext {
                timeout: Duration::from_millis(500),
            })
            .await
            .unwrap();
        assert_eq!(
            report.failed_count(),
            1,
            "unreachable endpoint → fail probe"
        );
    }

    #[test]
    fn every_page_carries_an_informational_bookmark() {
        assert_eq!(
            page_bookmark("https://q", 4),
            serde_json::json!({"queue": "https://q", "consumed": 4})
        );
    }

    #[test]
    fn lease_set_changes_in_place() {
        let mut held = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        release_handles(&mut held, &["a".to_string(), "c".to_string()]);
        assert_eq!(held, vec!["b"]);
        swap_held_handle(&mut held, "b", "b2");
        assert_eq!(held, vec!["b2"]);
        swap_held_handle(&mut held, "zz", "y");
        assert_eq!(held, vec!["b2"]);
    }

    #[test]
    fn receive_wait_is_capped_to_the_idle_window() {
        let idle = Some(Duration::from_secs(10));
        // No idle timeout: the configured wait is used whole.
        assert_eq!(receive_wait(20, None, Duration::from_secs(99)), 20);
        // Plenty of idle left.
        assert_eq!(receive_wait(10, idle, Duration::from_secs(0)), 10);
        // 3 s left: never a longer poll than that.
        assert_eq!(receive_wait(10, idle, Duration::from_secs(7)), 3);
        // Exhausted or past: at least one second, so the poll still happens.
        assert_eq!(receive_wait(10, idle, Duration::from_secs(10)), 1);
        assert_eq!(receive_wait(10, idle, Duration::from_secs(60)), 1);
        // Short polling stays short.
        assert_eq!(receive_wait(0, idle, Duration::from_secs(1)), 0);
    }

    /// A page that waits for the consumer must not use up the idle window: the
    /// clock restarts after the pipeline resumes the generator.
    #[test]
    fn idle_clock_restarts_after_resume() {
        let idle = Some(Duration::from_secs(1));
        // A consumer that took 2 s on a page: with the stale clock the wait
        // collapses to its 1 s floor; with the restarted clock a full window
        // remains.
        assert_eq!(receive_wait(10, idle, Duration::from_secs(2)), 1);
        assert_eq!(receive_wait(10, idle, Duration::ZERO), 1);
        assert_eq!(
            receive_wait(10, Some(Duration::from_secs(5)), Duration::ZERO),
            5
        );
    }

    /// #1168 R215: a 200 response whose entries failed is reported, not read as
    /// a success.
    #[tokio::test]
    async fn a_per_entry_visibility_failure_is_reported() {
        use wiremock::matchers::{header, method};
        use wiremock::{Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(header("x-amz-target", "AmazonSQS.ChangeMessageVisibilityBatch"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "application/x-amz-json-1.0")
                    .set_body_json(serde_json::json!({
                        "Successful": [{"Id": "0"}],
                        "Failed": [
                            {"Id": "1", "SenderFault": true, "Code": "ReceiptHandleIsInvalid", "Message": "gone"},
                            {"Id": "2", "SenderFault": false, "Code": "InternalError", "Message": "later"}
                        ]
                    })),
            )
            .mount(&server)
            .await;
        let mut cfg = SqsSourceConfig::new(format!("{}/000000000000/q", server.uri()));
        cfg.max_messages = Some(10);
        cfg.endpoint_url = Some(server.uri());
        cfg.region = Some("us-east-1".into());
        cfg.credentials = faucet_common_sqs::SqsCredentials::AccessKey {
            access_key_id: "test".into(),
            secret_access_key: "test".into(),
            session_token: None,
        };
        let source = SqsSource::new(cfg.clone()).await.unwrap();
        let report = extend_visibility(
            source.client.clone(),
            source.calls.get(),
            cfg.queue_url.clone(),
            vec!["h0".into(), "h1".into(), "h2".into()],
            60,
        )
        .await;
        assert_eq!(report.renewed, 1);
        assert_eq!(
            report.failed,
            vec![
                RenewFailure {
                    handle_index: 1,
                    code: "ReceiptHandleIsInvalid".into(),
                    sender_fault: true
                },
                RenewFailure {
                    handle_index: 2,
                    code: "InternalError".into(),
                    sender_fault: false
                },
            ]
        );
    }

    #[test]
    fn a_partly_deleted_read_keeps_its_records_and_an_undeleted_one_errors() {
        let boom = || Some(FaucetError::Source("throttled".into()));
        finish_settlement(Settlement {
            settled: 10,
            unsettled: 0,
            first: None,
        })
        .unwrap();
        finish_settlement(Settlement {
            settled: 10,
            unsettled: 10,
            first: boom(),
        })
        .expect("records of deleted messages must reach the caller");
        let err = finish_settlement(Settlement {
            settled: 0,
            unsettled: 20,
            first: boom(),
        })
        .unwrap_err();
        assert!(err.to_string().contains("throttled"), "{err}");
    }

    #[test]
    fn replace_handle_swaps_a_handle_not_yet_paged() {
        let mut handles = vec![Some("rh-a".to_string()), None, Some("rh-b".to_string())];
        let mut kept = vec!["rh-c".to_string()];
        assert!(super::replace_handle(
            &mut handles,
            &mut kept,
            "rh-b",
            "rh-b2"
        ));
        assert_eq!(
            handles,
            vec![Some("rh-a".into()), None, Some("rh-b2".into())]
        );
        assert_eq!(kept, vec!["rh-c".to_string()]);
    }

    #[test]
    fn replace_handle_swaps_a_kept_handle() {
        let mut handles = vec![Some("rh-a".to_string())];
        let mut kept = vec!["rh-c".to_string(), "rh-d".to_string()];
        assert!(super::replace_handle(
            &mut handles,
            &mut kept,
            "rh-d",
            "rh-d2"
        ));
        assert_eq!(kept, vec!["rh-c".to_string(), "rh-d2".to_string()]);
        assert_eq!(handles, vec![Some("rh-a".to_string())]);
    }

    #[test]
    fn replace_handle_reports_an_unknown_handle() {
        let mut handles = vec![Some("rh-a".to_string())];
        let mut kept = vec!["rh-c".to_string()];
        assert!(!super::replace_handle(
            &mut handles,
            &mut kept,
            "rh-x",
            "rh-y"
        ));
        assert_eq!(handles, vec![Some("rh-a".to_string())]);
        assert_eq!(kept, vec!["rh-c".to_string()]);
    }
}
