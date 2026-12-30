//! The SQS `Sink` implementation: encode → size-aware chunking →
//! bounded-concurrency `SendMessageBatch` → per-entry partial-failure retry.
//!
//! Built on the messaging family driver (RFC 0014): `SqsDriver` encodes one
//! record and publishes a page's messages; `MessageSinkDriver` reports each
//! row and serves the plain, reported and per-row write paths.

use crate::classify::{PutClass, classify_put_error, failure_kind};
use crate::config::SqsSinkConfig;
use aws_sdk_sqs::Client;
use aws_sdk_sqs::types::SendMessageBatchRequestEntry;
use faucet_core::driver::{
    DriverSink, MessageDriver, MessageSinkDriver, OutboundMessage, RowOutcomes,
};
use faucet_core::io::{CallContext, CallSlot};
use faucet_core::{FaucetError, RowOutcome};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

/// One record encoded and ready to ship, tagged with its input position so
/// outcomes can be reported in input order.
#[derive(Debug, Clone)]
pub(crate) struct Encoded {
    pub index: usize,
    pub body: String,
    pub group_id: Option<String>,
    pub dedup_id: Option<String>,
}

impl Encoded {
    /// Bytes this entry contributes to a request (the message body — the
    /// quantity SQS counts against its per-request payload ceiling).
    pub fn request_bytes(&self) -> usize {
        self.body.len()
    }
}

/// Exponential backoff between the configured bounds — `initial * 2^attempt`
/// capped at `max_ms` — jittered through core's shared decorrelated helper.
///
/// The jitter is load-bearing, not cosmetic: a partially-failed
/// `SendMessageBatch` leaves every failed entry of the batch to retry, and
/// without decorrelation they (and every concurrent request) re-fire in the
/// same instant, re-creating the throttle that caused the failure. Delegating
/// to [`faucet_core::retry::apply_jitter`] also means the two jitter bugs fixed
/// there (a divisor that capped the factor at 0.733, and same-nanosecond
/// alignment across tasks) apply here rather than having to be rediscovered
/// (#654 M13).
pub(crate) fn backoff_delay(initial_ms: u64, max_ms: u64, attempt: usize) -> Duration {
    let exp = initial_ms.saturating_mul(1u64 << attempt.min(20));
    faucet_core::retry::apply_jitter(Duration::from_millis(exp.min(max_ms)))
}

/// The request-size limit SQS enforced before raising it to 1 MiB, still in
/// force on some SQS-compatible services.
const LEGACY_BATCH_BYTES: usize = 262_144;

/// Stringify a top-level record field for use as a `MessageDeduplicationId`.
/// Missing / null / non-scalar fields are per-record errors.
pub(crate) fn dedup_id_for(record: &Value, field: &str) -> Result<String, FaucetError> {
    match record.get(field) {
        Some(Value::String(s)) => Ok(s.clone()),
        Some(Value::Number(n)) => Ok(n.to_string()),
        Some(Value::Bool(b)) => Ok(b.to_string()),
        Some(Value::Null) | None => Err(FaucetError::Sink(format!(
            "sqs: record is missing dedup field '{field}'"
        ))),
        Some(other) => Err(FaucetError::Sink(format!(
            "sqs: dedup field '{field}' is not a scalar (got {other})"
        ))),
    }
}

/// Chunk encoded entries into `SendMessageBatch` requests honouring both the
/// entry-count and request-byte ceilings. Pure. Entries above the byte ceiling
/// are assumed to have been filtered out already.
pub(crate) fn chunk_requests(
    entries: Vec<Encoded>,
    max_entries: usize,
    max_request_bytes: usize,
) -> Vec<Vec<Encoded>> {
    let mut out = Vec::new();
    let mut current: Vec<Encoded> = Vec::new();
    let mut current_bytes = 0usize;
    for e in entries {
        let bytes = e.request_bytes();
        if !current.is_empty()
            && (current.len() >= max_entries || current_bytes + bytes > max_request_bytes)
        {
            out.push(std::mem::take(&mut current));
            current_bytes = 0;
        }
        current_bytes += bytes;
        current.push(e);
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

fn clone_outcome(o: &Result<(), FaucetError>) -> Result<(), FaucetError> {
    match o {
        Ok(()) => Ok(()),
        Err(e) => Err(FaucetError::Sink(e.to_string())),
    }
}

/// AWS SQS sink. See the crate README for semantics.
///
/// Built on the messaging family driver (RFC 0014).
pub struct SqsSink {
    inner: DriverSink<MessageSinkDriver<SqsDriver>>,
}

/// The SQS I/O primitives the messaging driver runs on.
pub(crate) struct SqsDriver {
    config: SqsSinkConfig,
    client: Client,
    /// FIFO message groups that failed definitively earlier in this sink's
    /// life, with why. Survives across `publish` calls so a later page cannot
    /// overtake a message a dead-letter queue will replay (#1168 R128).
    held: std::sync::Mutex<HashMap<Option<String>, &'static str>>,
}

/// The header that carries a message's `MessageDeduplicationId` from
/// [`SqsDriver::encode`] to [`SqsDriver::publish`].
const DEDUP_HEADER: &str = "MessageDeduplicationId";

impl SqsSink {
    /// Create a new SQS sink. Validates the config and builds the AWS client
    /// (no network I/O).
    pub async fn new(config: SqsSinkConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let client = faucet_common_sqs::build_client_for_sink(
            config.region.as_deref(),
            config.endpoint_url.as_deref(),
            &config.credentials,
        )
        .await?;
        if faucet_common_sqs::is_fifo(&config.queue_url)
            && !config.fifo_batch
            && config.batch_size != 1
        {
            tracing::info!(
                queue = %config.queue_url,
                batch_size = config.batch_size,
                "sqs: a FIFO queue sends one message per request, so batch_size is ignored; \
                 set fifo_batch: true to send several messages of the group per request"
            );
        }
        Ok(Self {
            inner: DriverSink::new(MessageSinkDriver::new(SqsDriver {
                config,
                client,
                held: std::sync::Mutex::new(HashMap::new()),
            })),
        })
    }

    /// Encode every record; per-record failures (serialization, oversized body,
    /// unresolvable dedup id) land in the error map keyed by input index.
    #[cfg(test)]
    pub(crate) fn encode_records(
        &self,
        records: &[Value],
    ) -> (Vec<Encoded>, BTreeMap<usize, FaucetError>) {
        let driver = self.inner.driver().driver();
        let mut encoded = Vec::with_capacity(records.len());
        let mut failures = BTreeMap::new();
        for (index, record) in records.iter().enumerate() {
            match driver.encode(record) {
                Ok(m) => encoded.push(Encoded::from_message(index, m)),
                Err(e) => {
                    failures.insert(index, e);
                }
            }
        }
        (encoded, failures)
    }
}

#[faucet_core::async_trait]
impl faucet_core::Sink for SqsSink {
    faucet_core::forward_sink!(inner);
}

impl Encoded {
    /// The entry for message `m` at position `index` of its page.
    fn from_message(index: usize, m: OutboundMessage) -> Self {
        let dedup_id = m
            .headers
            .iter()
            .find(|(name, _)| name == DEDUP_HEADER)
            .map(|(_, v)| v.clone());
        Self {
            index,
            body: String::from_utf8(m.payload).unwrap_or_default(),
            group_id: m.key.map(|k| String::from_utf8_lossy(&k).into_owned()),
            dedup_id,
        }
    }
}

/// Erase a future's concrete coroutine type so rustc does not expand the
/// whole `publish -> ship -> put_chunk_sized -> put_chunk -> send_attempts`
/// chain past its default recursion limit against newer `aws-sdk-sqs` builds
/// (#1133).
fn box_fut<'a, T>(
    fut: impl std::future::Future<Output = T> + Send + 'a,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>> {
    Box::pin(fut)
}

/// Why a message group is held: the failure that held it, for the
/// `faucet_sink_held_total` reason label.
const REASON_REFUSED: &str = "refused";
const REASON_SENDER_FAULT: &str = "sender_fault";

/// One chunk's outcomes: per entry, and why a failed entry's group is held.
struct ChunkOutcome {
    rows: BTreeMap<usize, Result<(), FaucetError>>,
    holds: BTreeMap<usize, &'static str>,
}

/// How the attempts of a chunk ended when they failed as a whole.
struct SendEnd {
    error: FaucetError,
    /// The request may have been applied (a timeout, a reset, any 5xx).
    unknown: bool,
    /// The message failed definitively: the service refused it or the retries
    /// ran out without it being written. Only these hold a FIFO group.
    definitive: bool,
}

impl SendEnd {
    fn definitive(error: FaucetError) -> Self {
        Self {
            error,
            unknown: false,
            definitive: true,
        }
    }
}

/// A send call that ended by timeout or cancel while its request may have been
/// in flight: whether SQS applied it is unknown.
fn call_cut_is_unknown(error: &FaucetError) -> bool {
    matches!(
        error,
        FaucetError::Timeout { .. } | FaucetError::Cancelled { .. }
    )
}

impl SqsDriver {
    fn is_fifo(&self) -> bool {
        faucet_common_sqs::is_fifo(&self.config.queue_url)
    }

    /// Send one chunk, resending only what provably did not take effect.
    ///
    /// Returns per-entry outcomes keyed by input index. A request that fails as
    /// a whole is the outer `Err` while no entry is decided yet; after a
    /// partial success it fails only the entries still undecided, and the ones
    /// SQS already answered keep their outcome. On a FIFO queue a request whose
    /// outcome is unknown fails the whole page with
    /// [`FaucetError::OutcomeUnknown`] instead (#1168 N2): nothing is
    /// dead-lettered, the bookmark does not advance, and the next run resends
    /// the page, where FIFO de-duplication collapses a copy that landed.
    async fn put_chunk(
        &self,
        calls: &CallSlot,
        mut pending: Vec<Encoded>,
    ) -> Result<ChunkOutcome, FaucetError> {
        let mut outcomes = RowOutcomes::new();
        let mut holds: BTreeMap<usize, &'static str> = BTreeMap::new();
        let attempt =
            box_fut(self.send_attempts(calls, &mut pending, &mut outcomes, &mut holds)).await;
        match attempt {
            Ok(()) => Ok(ChunkOutcome {
                rows: outcomes.into_map(),
                holds,
            }),
            Err(end) if end.unknown && self.is_fifo() => Err(FaucetError::OutcomeUnknown {
                operation: "sqs send".into(),
                message: end.error.to_string(),
            }),
            Err(end) if !outcomes.has_decisions() => Err(end.error),
            Err(end) => {
                for p in pending.iter() {
                    if !outcomes.is_decided(p.index) {
                        outcomes.fail(p.index, request_failure(&end.error));
                        if end.definitive {
                            holds.insert(p.index, REASON_REFUSED);
                        }
                    }
                }
                Ok(ChunkOutcome {
                    rows: outcomes.into_map(),
                    holds,
                })
            }
        }
    }

    /// The attempts of one chunk. `pending` is left holding the entries still
    /// to send when an attempt fails as a whole.
    async fn send_attempts(
        &self,
        calls: &CallSlot,
        pending: &mut Vec<Encoded>,
        outcomes: &mut RowOutcomes,
        holds: &mut BTreeMap<usize, &'static str>,
    ) -> Result<(), SendEnd> {
        let retry_cfg = self.config.retry_spec();
        let mut attempt = 0usize;
        // The highest input index confirmed so far per message group, to notice
        // a failed message that lands after a later one of its group.
        let mut confirmed_max: HashMap<Option<String>, usize> = HashMap::new();
        loop {
            let entries: Vec<SendMessageBatchRequestEntry> = pending
                .iter()
                .map(|e| {
                    let mut b = SendMessageBatchRequestEntry::builder()
                        .id(e.index.to_string())
                        .message_body(&e.body);
                    if let Some(g) = &e.group_id {
                        b = b.message_group_id(g);
                    }
                    if let Some(d) = &e.dedup_id {
                        b = b.message_deduplication_id(d);
                    }
                    b.build().map_err(|err| {
                        SendEnd::definitive(FaucetError::Sink(format!(
                            "sqs: entry build failed: {err}"
                        )))
                    })
                })
                .collect::<Result<_, _>>()?;

            let response = calls
                .call("put", || async {
                    Ok(self
                        .client
                        .send_message_batch()
                        .queue_url(&self.config.queue_url)
                        .set_entries(Some(entries.clone()))
                        .send()
                        .await)
                })
                .await
                .map_err(|error| {
                    // A request dropped at the call timeout, or cut by a cancel
                    // or the deadline while in flight, may have landed.
                    let unknown = call_cut_is_unknown(&error);
                    if unknown {
                        metrics::counter!(
                            "faucet_sink_unknown_outcome_rows_total",
                            "connector" => "sqs"
                        )
                        .increment(pending.len() as u64);
                    }
                    SendEnd {
                        unknown,
                        definitive: false,
                        error,
                    }
                })?;

            match response {
                Ok(out) => {
                    for s in out.successful() {
                        if let Ok(idx) = s.id().parse::<usize>() {
                            outcomes.confirm(idx);
                            if let Some(e) = pending.iter().find(|e| e.index == idx) {
                                self.note_confirmed(&mut confirmed_max, e, attempt);
                            }
                        }
                    }
                    // Per-entry failures in a 200 are messages SQS did not
                    // write: only those are sent again. The ones it accepted
                    // are final (never reopened or resent).
                    let mut retry_indices: HashSet<usize> = HashSet::new();
                    for f in out.failed() {
                        let Ok(idx) = f.id().parse::<usize>() else {
                            continue;
                        };
                        // sender_fault ⇒ a client-side problem that will not
                        // succeed on retry; treat as permanent.
                        if f.sender_fault() || attempt + 1 >= retry_cfg.max_attempts {
                            outcomes.fail(
                                idx,
                                FaucetError::Sink(format!(
                                    "sqs: message rejected after {} attempt(s): {}: {}",
                                    attempt + 1,
                                    f.code(),
                                    f.message().unwrap_or("(no message)")
                                )),
                            );
                            holds.insert(
                                idx,
                                if f.sender_fault() {
                                    REASON_SENDER_FAULT
                                } else {
                                    REASON_REFUSED
                                },
                            );
                        } else {
                            retry_indices.insert(idx);
                        }
                    }
                    for e in pending.iter() {
                        if !outcomes.is_decided(e.index) && !retry_indices.contains(&e.index) {
                            outcomes.fail(
                                e.index,
                                FaucetError::Sink(
                                    "sqs: SendMessageBatch response neither confirmed nor \
                                     rejected this message; treating it as not delivered"
                                        .to_string(),
                                ),
                            );
                        }
                    }
                    if retry_indices.is_empty() {
                        return Ok(());
                    }
                    pending.retain(|e| retry_indices.contains(&e.index));
                    attempt += 1;
                    let delay = backoff_delay(
                        retry_cfg.initial_backoff_ms,
                        retry_cfg.max_backoff_ms,
                        attempt,
                    );
                    tracing::debug!(
                        queue = %self.config.queue_url,
                        retrying = pending.len(),
                        attempt,
                        delay_ms = delay.as_millis() as u64,
                        "sqs: retrying partially-failed SendMessageBatch entries"
                    );
                    calls.wait(delay).await.map_err(|error| SendEnd {
                        error,
                        unknown: false,
                        definitive: false,
                    })?;
                }
                Err(err) => {
                    use aws_sdk_sqs::error::ProvideErrorMetadata as _;
                    attempt += 1;
                    let kind = failure_kind(&err);
                    let status = err.raw_response().map(|r| r.status().as_u16());
                    let class = classify_put_error(status, err.code(), kind);
                    let code = err.code().map(str::to_owned);
                    let service = err.into_service_error();
                    let detail = match &code {
                        Some(c) => format!("{c}: {service}"),
                        None => service.to_string(),
                    };
                    match class {
                        PutClass::Refused => {
                            return Err(SendEnd::definitive(FaucetError::Sink(format!(
                                "sqs: SendMessageBatch to '{}' refused: {detail}",
                                self.config.queue_url
                            ))));
                        }
                        PutClass::Unknown => {
                            metrics::counter!(
                                "faucet_sink_unknown_outcome_rows_total",
                                "connector" => "sqs"
                            )
                            .increment(pending.len() as u64);
                            return Err(SendEnd {
                                error: FaucetError::Sink(format!(
                                    "sqs: SendMessageBatch to '{}' outcome unknown after \
                                     {attempt} attempt(s): {detail}; the messages may have been \
                                     sent and are not re-sent",
                                    self.config.queue_url
                                )),
                                unknown: true,
                                definitive: false,
                            });
                        }
                        PutClass::NotApplied => {
                            if attempt >= retry_cfg.max_attempts {
                                return Err(SendEnd::definitive(FaucetError::Sink(format!(
                                    "sqs: SendMessageBatch to '{}' failed after {attempt} \
                                     attempt(s): {detail}",
                                    self.config.queue_url
                                ))));
                            }
                            let delay = backoff_delay(
                                retry_cfg.initial_backoff_ms,
                                retry_cfg.max_backoff_ms,
                                attempt,
                            );
                            tracing::warn!(
                                queue = %self.config.queue_url,
                                error = %detail,
                                attempt,
                                delay_ms = delay.as_millis() as u64,
                                "sqs: SendMessageBatch was not applied; retrying"
                            );
                            calls.wait(delay).await.map_err(|error| SendEnd {
                                error,
                                unknown: false,
                                definitive: false,
                            })?;
                        }
                    }
                }
            }
        }
    }

    /// Note a confirmed message, and count an order inversion when it was
    /// resent after a later message of its group had already been accepted.
    fn note_confirmed(
        &self,
        confirmed_max: &mut HashMap<Option<String>, usize>,
        entry: &Encoded,
        attempt: usize,
    ) {
        if attempt > 0
            && confirmed_max
                .get(&entry.group_id)
                .is_some_and(|&max| max > entry.index)
        {
            tracing::warn!(
                queue = %self.config.queue_url,
                group = ?entry.group_id,
                "sqs: a message that failed was accepted after a later message of the same \
                 group; the group's order is inverted"
            );
            metrics::counter!("faucet_sink_order_inversions_total", "connector" => "sqs")
                .increment(1);
        }
        let max = confirmed_max
            .entry(entry.group_id.clone())
            .or_insert(entry.index);
        *max = (*max).max(entry.index);
    }

    /// [`put_chunk`](Self::put_chunk), falling back to 256 KiB requests when
    /// the queue (or an SQS-compatible service) still enforces the older
    /// request limit and refuses the batch as too long.
    async fn put_chunk_sized(
        &self,
        calls: &CallSlot,
        chunk: Vec<Encoded>,
        held: &mut HashMap<Option<String>, &'static str>,
    ) -> Result<ChunkOutcome, FaucetError> {
        let total: usize = chunk.iter().map(Encoded::request_bytes).sum();
        let backup = (chunk.len() > 1 && total > LEGACY_BATCH_BYTES).then(|| chunk.clone());
        match self.put_chunk(calls, chunk).await {
            Err(e) if backup.is_some() && e.to_string().contains("BatchRequestTooLong") => {
                // Each part keeps its own outcome: a part that fails as a
                // whole fails only its entries, never those of parts SQS
                // already accepted, and a part is never sent twice. On a FIFO
                // queue a group with a failed message sends nothing more, as
                // `ship` does across chunks.
                let fifo = self.is_fifo();
                let mut merged = ChunkOutcome {
                    rows: BTreeMap::new(),
                    holds: BTreeMap::new(),
                };
                for part in chunk_requests(
                    backup.unwrap_or_default(),
                    self.config.effective_batch_size(),
                    LEGACY_BATCH_BYTES,
                ) {
                    let (send, skipped): (Vec<Encoded>, Vec<Encoded>) = part
                        .into_iter()
                        .partition(|e| !(fifo && held.contains_key(&e.group_id)));
                    for e in skipped {
                        merged.rows.insert(e.index, Err(held_error()));
                    }
                    if send.is_empty() {
                        continue;
                    }
                    let indices: Vec<usize> = send.iter().map(|e| e.index).collect();
                    let groups: Vec<Option<String>> =
                        send.iter().map(|e| e.group_id.clone()).collect();
                    match self.put_chunk(calls, send).await {
                        Err(e @ FaucetError::OutcomeUnknown { .. }) => return Err(e),
                        result => {
                            fold_chunk(&mut merged.rows, held, &indices, &groups, result);
                        }
                    }
                }
                Ok(merged)
            }
            other => other,
        }
    }

    /// Ship all encoded entries with bounded request concurrency, merging
    /// per-entry outcomes.
    async fn ship(
        &self,
        calls: &CallSlot,
        encoded: Vec<Encoded>,
    ) -> Result<BTreeMap<usize, Result<(), FaucetError>>, FaucetError> {
        use futures::StreamExt;
        let chunks = chunk_requests(
            encoded,
            self.config.effective_batch_size(),
            crate::config::MAX_BATCH_BYTES,
        );
        let mut merged: BTreeMap<usize, Result<(), FaucetError>> = BTreeMap::new();
        if self.is_fifo() {
            return self.ship_fifo(calls, chunks).await;
        }
        // A chunk whose whole request failed reports that error on each of its
        // entries, so the other chunks' outcomes are kept (#789 MSG-93). A
        // standard queue has no group order, so nothing is held.
        let mut no_hold: HashMap<Option<String>, &'static str> = HashMap::new();
        let mut stream = futures::stream::iter(chunks.into_iter().map(|chunk| async move {
            let indices: Vec<usize> = chunk.iter().map(|e| e.index).collect();
            let groups: Vec<Option<String>> = chunk.iter().map(|e| e.group_id.clone()).collect();
            let mut scratch = HashMap::new();
            (
                indices,
                groups,
                self.put_chunk_sized(calls, chunk, &mut scratch).await,
            )
        }))
        .buffered(self.config.effective_concurrency());
        while let Some((indices, groups, result)) = stream.next().await {
            fold_chunk(&mut merged, &mut no_hold, &indices, &groups, result);
        }
        Ok(merged)
    }

    /// A FIFO queue: requests go one at a time, and a group whose message
    /// failed definitively sends nothing more, so no later message overtakes it
    /// (#862 M-082). The held set outlives the call when `hold_failed_groups`
    /// is on (#1168 R128). A request with an unknown outcome fails the page
    /// ([`FaucetError::OutcomeUnknown`]) and holds nothing.
    async fn ship_fifo(
        &self,
        calls: &CallSlot,
        chunks: Vec<Vec<Encoded>>,
    ) -> Result<BTreeMap<usize, Result<(), FaucetError>>, FaucetError> {
        let keep = self.config.hold_failed_groups;
        let before: HashMap<Option<String>, &'static str> = if keep {
            self.held.lock().unwrap_or_else(|p| p.into_inner()).clone()
        } else {
            HashMap::new()
        };
        let mut held = before.clone();
        let mut merged: BTreeMap<usize, Result<(), FaucetError>> = BTreeMap::new();
        let mut held_rows = 0usize;
        let mut outcome = Ok(());
        for chunk in chunks {
            let (send, skipped): (Vec<Encoded>, Vec<Encoded>) = chunk
                .into_iter()
                .partition(|e| !held.contains_key(&e.group_id));
            for e in skipped {
                held_rows += 1;
                let reason = held.get(&e.group_id).copied().unwrap_or(REASON_REFUSED);
                metrics::counter!(
                    "faucet_sink_held_total",
                    "connector" => "sqs",
                    "reason" => reason
                )
                .increment(1);
                merged.insert(e.index, Err(held_error()));
            }
            if send.is_empty() {
                continue;
            }
            let indices: Vec<usize> = send.iter().map(|e| e.index).collect();
            let groups: Vec<Option<String>> = send.iter().map(|e| e.group_id.clone()).collect();
            match self.put_chunk_sized(calls, send, &mut held).await {
                Ok(result) => fold_chunk(&mut merged, &mut held, &indices, &groups, Ok(result)),
                Err(e @ FaucetError::OutcomeUnknown { .. }) => {
                    outcome = Err(e);
                    break;
                }
                Err(e) => fold_chunk(&mut merged, &mut held, &indices, &groups, Err(e)),
            }
        }
        if keep {
            let mut shared = self.held.lock().unwrap_or_else(|p| p.into_inner());
            for (group, reason) in &held {
                if !before.contains_key(group) {
                    tracing::warn!(
                        queue = %self.config.queue_url,
                        group = ?group,
                        reason,
                        "sqs: a message failed definitively, so this FIFO message group is held: \
                         no later message of the group is sent for the rest of this run. This \
                         sink has one static message_group_id, so every later message fails \
                         (and is dead-lettered when a dlq is configured); set \
                         hold_failed_groups: false to hold per write call only"
                    );
                }
                shared.entry(group.clone()).or_insert(reason);
            }
        }
        if held_rows > 0 {
            tracing::warn!(
                queue = %self.config.queue_url,
                rows = held_rows,
                "sqs: {held_rows} message(s) of this page were not sent because their FIFO \
                 message group failed earlier"
            );
        }
        outcome?;
        Ok(merged)
    }
}

/// The error of a message held back behind an earlier failed one of its group.
fn held_error() -> FaucetError {
    FaucetError::Sink("sqs: not sent — an earlier message of its FIFO group failed".into())
}

/// Fold one request's outcomes into `merged`, holding the groups that failed
/// definitively.
fn fold_chunk(
    merged: &mut BTreeMap<usize, Result<(), FaucetError>>,
    held: &mut HashMap<Option<String>, &'static str>,
    indices: &[usize],
    groups: &[Option<String>],
    result: Result<ChunkOutcome, FaucetError>,
) {
    match result {
        Ok(chunk) => {
            for (idx, group) in indices.iter().zip(groups) {
                if let Some(o) = chunk.rows.get(idx) {
                    if o.is_err()
                        && let Some(reason) = chunk.holds.get(idx)
                    {
                        held.entry(group.clone()).or_insert(reason);
                    }
                    merged.insert(*idx, clone_outcome(o));
                }
            }
        }
        Err(e) => {
            for (idx, group) in indices.iter().zip(groups) {
                held.entry(group.clone()).or_insert(REASON_REFUSED);
                merged.insert(*idx, Err(request_failure(&e)));
            }
        }
    }
}

/// The error each entry of a request that failed as a whole gets: a timeout
/// or cancel keeps its type, anything else its text.
fn request_failure(e: &FaucetError) -> FaucetError {
    faucet_core::driver::row_failure(e, |other| FaucetError::Sink(other.to_string()))
}

#[faucet_core::async_trait]
impl MessageDriver for SqsDriver {
    fn connector_name(&self) -> &'static str {
        "sqs"
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(SqsSinkConfig)).expect("schema serialization")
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

    fn call_context(&self) -> CallContext {
        CallContext::new().without_retry()
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    /// A record that does not serialize, whose body is above the SQS limit, or
    /// whose dedup id cannot be resolved fails alone.
    fn encode(&self, record: &Value) -> Result<OutboundMessage, FaucetError> {
        let body = serde_json::to_string(record).map_err(json_error)?;
        if body.len() > crate::config::MAX_MESSAGE_BYTES {
            return Err(FaucetError::Sink(format!(
                "sqs: message body is {} bytes, above the SQS {} byte limit — never sent",
                body.len(),
                crate::config::MAX_MESSAGE_BYTES
            )));
        }
        let mut m = OutboundMessage::new(self.config.queue_url.clone(), body);
        if let Some(field) = &self.config.message_deduplication_id_field {
            m = m.with_header(DEDUP_HEADER, dedup_id_for(record, field)?);
        }
        if let Some(group) = &self.config.message_group_id {
            m = m.with_key(group.clone().into_bytes());
        }
        Ok(m)
    }

    /// `publish` chunks, retries and bounds its own `put` calls.
    fn publish_is_one_call(&self) -> bool {
        false
    }

    /// The page's messages in `SendMessageBatch` requests: size-aware chunks,
    /// bounded concurrency (one at a time on a FIFO queue), per-entry retry. A
    /// whole-request failure that outlives every retry is reported on each
    /// entry of its request (#789 MSG-93).
    async fn publish(
        &self,
        calls: &CallSlot,
        group: Vec<OutboundMessage>,
    ) -> Result<Vec<RowOutcome>, FaucetError> {
        let n = group.len();
        let encoded = group
            .into_iter()
            .enumerate()
            .map(|(i, m)| Encoded::from_message(i, m))
            .collect();
        let mut shipped = RowOutcomes::new();
        for (i, o) in box_fut(self.ship(calls, encoded)).await? {
            shipped.decide(i, o);
        }
        let outcomes = shipped.into_rows(n, "sqs");
        let delivered = outcomes.iter().filter(|o| o.is_ok()).count();
        tracing::info!(
            queue = %self.config.queue_url,
            records = delivered,
            "sqs sink write complete"
        );
        Ok(outcomes)
    }

    fn page_error(&self, offered: usize, failed: &[(usize, FaucetError)]) -> Option<FaucetError> {
        let first = failed
            .first()
            .map(|(_, e)| e.to_string())
            .unwrap_or_default();
        Some(FaucetError::Sink(format!(
            "sqs: {} of {offered} record(s) failed (first: {first})",
            failed.len()
        )))
    }

    /// Side-effect-free probe: `GetQueueAttributes` (no messages written).
    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::CheckContext,
    ) -> Result<faucet_core::CheckReport, FaucetError> {
        use faucet_core::{CheckReport, Probe};
        let start = std::time::Instant::now();
        use aws_sdk_sqs::types::QueueAttributeName;
        let sent = calls
            .get()
            .with_timeout(ctx.timeout)
            .call("attributes", || async {
                Ok(self
                    .client
                    .get_queue_attributes()
                    .queue_url(&self.config.queue_url)
                    .attribute_names(QueueAttributeName::FifoQueue)
                    .attribute_names(QueueAttributeName::ContentBasedDeduplication)
                    .send()
                    .await)
            })
            .await;
        let probe = match sent {
            Err(FaucetError::Timeout { .. }) => {
                Probe::fail("get_queue_attributes", start.elapsed(), "timed out")
            }
            Err(e) => Probe::fail("get_queue_attributes", start.elapsed(), e.to_string()),
            Ok(Ok(out)) => {
                let attr = |name: QueueAttributeName| {
                    out.attributes()
                        .and_then(|a| a.get(&name))
                        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
                };
                match fifo_dedup_problem(
                    attr(QueueAttributeName::FifoQueue),
                    attr(QueueAttributeName::ContentBasedDeduplication),
                    self.config.message_deduplication_id_field.is_some(),
                ) {
                    Some(problem) => Probe::fail("get_queue_attributes", start.elapsed(), problem),
                    None => Probe::pass("get_queue_attributes", start.elapsed()),
                }
            }
            Ok(Err(e)) => Probe::fail(
                "get_queue_attributes",
                start.elapsed(),
                e.into_service_error().to_string(),
            ),
        };
        Ok(CheckReport::single(probe))
    }
}

/// The error for a record that does not serialize to JSON.
fn json_error(e: serde_json::Error) -> FaucetError {
    FaucetError::Sink(format!("sqs: record does not serialize to JSON: {e}"))
}

/// Why a FIFO queue would reject every message: it needs a deduplication id
/// per message unless the queue derives one from the body.
fn fifo_dedup_problem(fifo: bool, content_dedup: bool, dedup_field: bool) -> Option<String> {
    (fifo && !content_dedup && !dedup_field).then(|| {
        "the FIFO queue has ContentBasedDeduplication off and no \
         message_deduplication_id_field is set, so every message would be rejected"
            .to_string()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_request_cut_short_fails_its_entries_with_the_cut_type() {
        let mut merged = BTreeMap::new();
        let mut held = HashMap::new();
        let cut = FaucetError::Timeout {
            operation: "put call".into(),
            after: Duration::from_secs(1),
        };
        fold_chunk(&mut merged, &mut held, &[0], &[None], Err(cut));
        fold_chunk(
            &mut merged,
            &mut held,
            &[1],
            &[None],
            Err(FaucetError::Cancelled {
                operation: "put call".into(),
            }),
        );
        fold_chunk(
            &mut merged,
            &mut held,
            &[2],
            &[None],
            Err(FaucetError::Sink("sqs: refused".into())),
        );
        assert!(matches!(merged[&0], Err(FaucetError::Timeout { .. })));
        assert!(matches!(merged[&1], Err(FaucetError::Cancelled { .. })));
        assert!(matches!(&merged[&2], Err(FaucetError::Sink(m)) if m.contains("sqs: refused")));
    }

    #[test]
    fn only_a_definitive_failure_holds_its_group() {
        let mut merged = BTreeMap::new();
        let mut held = HashMap::new();
        let mut rows = BTreeMap::new();
        rows.insert(0, Err(FaucetError::Sink("rejected".into())));
        rows.insert(1, Err(FaucetError::Sink("no reason recorded".into())));
        rows.insert(2, Ok(()));
        let mut holds = BTreeMap::new();
        holds.insert(0, REASON_SENDER_FAULT);
        fold_chunk(
            &mut merged,
            &mut held,
            &[0, 1, 2],
            &[Some("a".into()), Some("b".into()), Some("c".into())],
            Ok(ChunkOutcome { rows, holds }),
        );
        assert_eq!(held.get(&Some("a".to_string())), Some(&REASON_SENDER_FAULT));
        assert!(
            !held.contains_key(&Some("b".to_string())),
            "no recorded reason"
        );
        assert!(
            !held.contains_key(&Some("c".to_string())),
            "a confirmed row"
        );
    }

    #[test]
    fn a_cancel_or_timeout_of_the_send_call_is_an_unknown_outcome() {
        assert!(call_cut_is_unknown(&FaucetError::Cancelled {
            operation: "put call".into()
        }));
        assert!(call_cut_is_unknown(&FaucetError::Timeout {
            operation: "put call".into(),
            after: Duration::from_secs(1),
        }));
        assert!(!call_cut_is_unknown(&FaucetError::Sink("refused".into())));
    }

    #[test]
    fn a_serialization_failure_names_the_record() {
        let e = serde_json::from_str::<Value>("{").unwrap_err();
        assert!(
            json_error(e)
                .to_string()
                .contains("record does not serialize to JSON")
        );
    }

    #[test]
    fn a_fifo_queue_needs_a_deduplication_source() {
        assert!(fifo_dedup_problem(true, false, false).is_some());
        assert!(fifo_dedup_problem(true, true, false).is_none());
        assert!(fifo_dedup_problem(true, false, true).is_none());
        assert!(fifo_dedup_problem(false, false, false).is_none());
    }

    fn enc(index: usize, bytes: usize) -> Encoded {
        Encoded {
            index,
            body: "x".repeat(bytes),
            group_id: None,
            dedup_id: None,
        }
    }

    /// Assert a jittered delay sits in core's documented `[0.5, 1.5)` band
    /// around `expected_ms` and never collapses to zero (a zero sleep would
    /// busy-spin the retry loop).
    fn assert_jittered_around(actual: Duration, expected_ms: u64) {
        let lo = Duration::from_micros(expected_ms * 500);
        let hi = Duration::from_micros(expected_ms * 1500);
        assert!(
            actual >= lo && actual < hi,
            "delay {actual:?} outside jitter band [{lo:?}, {hi:?}) for {expected_ms}ms"
        );
        assert!(!actual.is_zero(), "jittered delay collapsed to zero");
    }

    #[test]
    fn backoff_doubles_and_caps_within_the_jitter_band() {
        assert_jittered_around(backoff_delay(100, 30_000, 0), 100);
        assert_jittered_around(backoff_delay(100, 30_000, 1), 200);
        assert_jittered_around(backoff_delay(100, 30_000, 4), 1_600);
        // Capped at the configured ceiling, not core's own 60s cap.
        assert_jittered_around(backoff_delay(100, 30_000, 20), 30_000);
        assert_jittered_around(backoff_delay(100, 30_000, usize::MAX), 30_000);
        // A tight configured ceiling is still honoured.
        assert_jittered_around(backoff_delay(100, 250, 9), 250);
    }

    #[test]
    fn backoff_is_decorrelated_across_calls() {
        // The whole point of #654 M13: every failed entry of a batch must not
        // retry in lockstep. Identical inputs must not yield an identical delay.
        let delays: Vec<Duration> = (0..32).map(|_| backoff_delay(100, 30_000, 3)).collect();
        assert!(
            delays.iter().any(|d| *d != delays[0]),
            "every delay identical — jitter is not being applied: {delays:?}"
        );
    }

    #[test]
    fn chunker_honours_count_and_byte_limits() {
        // Count limit.
        let entries: Vec<Encoded> = (0..7).map(|i| enc(i, 10)).collect();
        let chunks = chunk_requests(entries, 3, 1_000_000);
        assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), [3, 3, 1]);

        // Byte limit: each entry is 10 bytes.
        let entries: Vec<Encoded> = (0..6).map(|i| enc(i, 10)).collect();
        let chunks = chunk_requests(entries, 10, 20);
        assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), [2, 2, 2]);

        assert!(chunk_requests(Vec::new(), 10, 100).is_empty());
    }

    #[test]
    fn dedup_id_extraction() {
        assert_eq!(
            dedup_id_for(&json!({"id": "abc"}), "id").unwrap(),
            "abc".to_string()
        );
        assert_eq!(dedup_id_for(&json!({"id": 42}), "id").unwrap(), "42");
        assert_eq!(dedup_id_for(&json!({"id": true}), "id").unwrap(), "true");
        assert!(dedup_id_for(&json!({"other": 1}), "id").is_err());
        assert!(dedup_id_for(&json!({"id": null}), "id").is_err());
        assert!(dedup_id_for(&json!({"id": {"nested": 1}}), "id").is_err());
    }

    async fn offline_sink(mut config: SqsSinkConfig) -> SqsSink {
        config.endpoint_url = Some("http://127.0.0.1:1".into());
        config.region = Some("us-east-1".into());
        config.credentials = faucet_common_sqs::SqsCredentials::AccessKey {
            access_key_id: "test".into(),
            secret_access_key: "test".into(),
            session_token: None,
        };
        SqsSink::new(config).await.expect("sink builds")
    }

    /// The value-fidelity corpus (#885): every message body this sink encodes
    /// reads back unchanged.
    #[tokio::test]
    async fn the_fidelity_corpus_encodes_unchanged() {
        use faucet_conformance::fidelity;
        let sink = offline_sink(SqsSinkConfig::new("https://q")).await;
        let sent = fidelity::corpus();
        let (encoded, failures) = sink.encode_records(&sent);
        assert!(failures.is_empty());
        let landed: Vec<Value> = encoded
            .iter()
            .map(|e| faucet_core::fidelity::from_str(&e.body).unwrap())
            .collect();
        fidelity::assert_round_trip(&sent, &landed, fidelity::Tolerance::exact());
    }

    #[tokio::test]
    async fn encode_records_partitions_failures_by_index() {
        let mut cfg = SqsSinkConfig::new("https://q");
        cfg.message_deduplication_id_field = Some("id".into());
        let sink = offline_sink(cfg).await;

        let records = vec![
            json!({"id": "a", "v": 1}), // ok
            json!({"v": 2}),            // missing dedup field
            json!({"id": "c", "v": 3}), // ok
        ];
        let (encoded, failures) = sink.encode_records(&records);
        assert_eq!(encoded.len(), 2);
        assert_eq!(encoded[0].index, 0);
        assert_eq!(encoded[1].index, 2);
        assert_eq!(encoded[0].dedup_id.as_deref(), Some("a"));
        assert_eq!(failures.len(), 1);
        assert!(failures[&1].to_string().contains("dedup field"));
    }

    #[tokio::test]
    async fn oversized_body_is_a_per_record_failure() {
        let sink = offline_sink(SqsSinkConfig::new("https://q")).await;
        let big = json!({ "blob": "x".repeat(crate::config::MAX_MESSAGE_BYTES) });
        let (encoded, failures) = sink.encode_records(&[big]);
        assert!(encoded.is_empty());
        assert!(failures[&0].to_string().contains("byte limit"));
    }

    #[tokio::test]
    async fn identity_overrides_and_empty_write() {
        use faucet_core::Sink as _;
        let sink = offline_sink(SqsSinkConfig::new(
            "https://sqs.us-east-1.amazonaws.com/1/events",
        ))
        .await;
        assert_eq!(sink.connector_name(), "sqs");
        assert_eq!(sink.dataset_uri(), "sqs://us-east-1/events");
        assert!(!sink.supports_idempotent_writes());
        assert!(!sink.dedups_by_key());
        assert_eq!(
            sink.supported_write_modes(),
            &[faucet_core::WriteMode::Append]
        );
        assert_eq!(sink.write_batch(&[]).await.unwrap(), 0, "empty is a no-op");
        let schema = sink.config_schema();
        assert!(schema["properties"]["queue_url"].is_object());
    }

    // A whole-request failure used to be the outer `Err` of
    // `write_batch_partial`, discarding the outcomes of chunks that had
    // already landed; it is now reported on each entry of its chunk
    // (#789 MSG-93). `write_batch` still fails.
    #[tokio::test]
    async fn whole_request_failure_is_reported_per_entry() {
        use faucet_core::Sink as _;
        let mut cfg = SqsSinkConfig::new("https://q");
        cfg.retry_max_attempts = 1; // fail fast against the unroutable endpoint
        cfg.retry_initial_backoff_ms = 1;
        let sink = offline_sink(cfg).await;
        let err = sink.write_batch(&[json!({"a": 1})]).await.unwrap_err();
        assert!(err.to_string().contains("SendMessageBatch"), "{err}");
        let outcomes = sink.write_batch_partial(&[json!({"a": 1})]).await.unwrap();
        let err = outcomes[0].as_ref().unwrap_err();
        assert!(err.to_string().contains("SendMessageBatch"), "{err}");
    }

    #[tokio::test]
    async fn encode_only_failures_need_no_request() {
        use faucet_core::Sink as _;
        // Every record fails encoding (missing dedup field), so no network
        // request is attempted → per-record errors, outer Ok.
        let mut cfg = SqsSinkConfig::new("https://q");
        cfg.message_deduplication_id_field = Some("id".into());
        let sink = offline_sink(cfg).await;
        let outcomes = sink
            .write_batch_partial(&[json!({"no": "id"}), json!({"also": "none"})])
            .await
            .expect("no request attempted");
        assert_eq!(outcomes.len(), 2);
        assert!(outcomes.iter().all(Result::is_err));
    }

    #[tokio::test]
    async fn check_probe_fails_cleanly_offline() {
        use faucet_core::Sink as _;
        let sink = offline_sink(SqsSinkConfig::new("https://q")).await;
        let report = sink
            .check(&faucet_core::CheckContext {
                timeout: Duration::from_millis(500),
            })
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 1);
    }
}
