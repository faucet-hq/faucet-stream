//! The Kinesis `Sink` implementation: encode → size-aware chunking →
//! bounded-concurrency `PutRecords` → per-entry partial-failure retry.
//!
//! Built on the messaging family driver (RFC 0014): `KinesisDriver` encodes
//! one record and publishes a page's records; `MessageSinkDriver` reports each
//! row and serves the plain, reported and per-row write paths.

use crate::classify::{PutClass, classify_put_error, failure_kind};
use crate::config::KinesisSinkConfig;
use crate::partition::{derive_explicit_hash_key, derive_partition_key, encode_payload};
use aws_sdk_kinesis::Client;
use aws_sdk_kinesis::primitives::Blob;
use aws_sdk_kinesis::types::PutRecordsRequestEntry;
use faucet_core::driver::{
    DriverSink, MessageDriver, MessageSinkDriver, OutboundMessage, RowOutcomes, row_failure,
};
use faucet_core::io::{CallContext, CallSlot};
use faucet_core::{FaucetError, RowOutcome};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

impl Encoded {
    /// What Kinesis orders by: the explicit hash key when set (it picks the
    /// shard), else the partition key.
    pub(crate) fn order_key(&self) -> &str {
        self.hash_key.as_deref().unwrap_or(&self.partition_key)
    }
}

/// Split entries into `lanes` request streams so every entry with one order
/// key lands in the same lane, in input order. Lanes run concurrently; one
/// lane's requests run one after another, so a key's records are never in two
/// requests at once (#789 MSG-37). Pure.
pub(crate) fn lanes(entries: Vec<Encoded>, lanes: usize) -> Vec<Vec<Encoded>> {
    use std::hash::{Hash, Hasher};
    let n = lanes.max(1);
    let mut out: Vec<Vec<Encoded>> = (0..n).map(|_| Vec::new()).collect();
    for e in entries {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        e.order_key().hash(&mut h);
        out[(h.finish() % n as u64) as usize].push(e);
    }
    out.retain(|l| !l.is_empty());
    out
}

/// One record encoded and ready to ship, tagged with its input position so
/// outcomes can be reported in input order.
#[derive(Debug, Clone)]
pub(crate) struct Encoded {
    pub index: usize,
    pub partition_key: String,
    pub hash_key: Option<String>,
    pub data: Vec<u8>,
}

impl Encoded {
    /// Bytes this entry contributes to a request (data + partition key —
    /// the quantities Kinesis counts against its limits).
    pub fn request_bytes(&self) -> usize {
        self.data.len() + self.partition_key.len()
    }
}

/// Exponential backoff between the configured bounds — `initial * 2^attempt`
/// capped at `max_ms` — jittered through core's shared decorrelated helper.
///
/// The jitter is load-bearing, not cosmetic: a partially-failed `PutRecords`
/// can leave up to 500 entries to retry, and without decorrelation every one of
/// them (and every concurrent request) re-fires in the same instant, re-creating
/// the throttle that caused the failure. Delegating to
/// [`faucet_core::retry::apply_jitter`] also means the two jitter bugs fixed
/// there (a divisor that capped the factor at 0.733, and same-nanosecond
/// alignment across tasks) apply here rather than having to be rediscovered
/// (#654 M13).
pub(crate) fn backoff_delay(initial_ms: u64, max_ms: u64, attempt: usize) -> Duration {
    let exp = initial_ms.saturating_mul(1u64 << attempt.min(20));
    faucet_core::retry::apply_jitter(Duration::from_millis(exp.min(max_ms)))
}

/// Chunk encoded entries into `PutRecords` requests honouring both the entry
/// count and request byte ceilings. Pure. Entries above the byte ceiling are
/// assumed to have been filtered out already.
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

/// AWS Kinesis Data Streams sink. See the crate README for semantics.
///
/// Built on the messaging family driver (RFC 0014).
pub struct KinesisSink {
    inner: DriverSink<MessageSinkDriver<KinesisDriver>>,
}

/// The Kinesis I/O primitives the messaging driver runs on.
pub(crate) struct KinesisDriver {
    config: KinesisSinkConfig,
    client: Client,
}

/// The header that carries a record's explicit hash key from
/// [`KinesisDriver::encode`] to [`KinesisDriver::publish`].
const HASH_KEY_HEADER: &str = "ExplicitHashKey";

/// The `PutRecords` entries for `pending`, in order.
fn build_entries(pending: &[Encoded]) -> Result<Vec<PutRecordsRequestEntry>, FaucetError> {
    pending
        .iter()
        .map(|e| {
            let mut b = PutRecordsRequestEntry::builder()
                .partition_key(&e.partition_key)
                .data(Blob::new(e.data.clone()));
            if let Some(h) = &e.hash_key {
                b = b.explicit_hash_key(h);
            }
            b.build()
                .map_err(|err| FaucetError::Sink(format!("kinesis: entry build failed: {err}")))
        })
        .collect()
}

impl KinesisSink {
    /// Create a new Kinesis sink. Validates the config and builds the AWS
    /// client (no network I/O).
    pub async fn new(config: KinesisSinkConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let client = faucet_common_kinesis::build_client_for_sink(
            config.region.as_deref(),
            config.endpoint_url.as_deref(),
            &config.credentials,
        )
        .await?;
        Ok(Self {
            inner: DriverSink::new(MessageSinkDriver::new(KinesisDriver { config, client })),
        })
    }

    /// Encode every record; per-record failures (bad payload for the format,
    /// unresolvable partition key, oversized) land in the error map.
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
impl faucet_core::Sink for KinesisSink {
    faucet_core::forward_sink!(inner);
}

impl Encoded {
    /// The entry for message `m` at position `index` of its page.
    fn from_message(index: usize, m: OutboundMessage) -> Self {
        let hash_key = m
            .headers
            .into_iter()
            .find(|(name, _)| name == HASH_KEY_HEADER)
            .map(|(_, v)| v);
        Self {
            index,
            partition_key: m
                .key
                .map(|k| String::from_utf8_lossy(&k).into_owned())
                .unwrap_or_default(),
            hash_key,
            data: m.payload,
        }
    }
}

impl KinesisDriver {
    /// Send one chunk, resending only what provably did not take effect.
    ///
    /// Returns the per-entry outcomes keyed by input index. A request that
    /// fails as a whole is the outer `Err` only while no entry is decided yet;
    /// after a partial success it fails just the entries still open and keeps
    /// the ones Kinesis already answered, so a confirmed record never reaches
    /// the DLQ (#1168 R78).
    async fn put_chunk(
        &self,
        calls: &CallSlot,
        mut pending: Vec<Encoded>,
    ) -> Result<BTreeMap<usize, Result<(), FaucetError>>, FaucetError> {
        let mut outcomes = RowOutcomes::new();
        let attempt = self.put_attempts(calls, &mut pending, &mut outcomes).await;
        match attempt {
            Ok(()) => Ok(outcomes.into_map()),
            Err(e) if !outcomes.has_decisions() => Err(e),
            Err(e) => {
                tracing::warn!(
                    stream = %self.config.stream_name,
                    open = pending.len(),
                    error = %e,
                    "kinesis: a PutRecords request failed after some entries were confirmed; \
                     the confirmed entries are kept"
                );
                fail_open(&mut outcomes, &pending, &e);
                Ok(outcomes.into_map())
            }
        }
    }

    /// The attempts of one chunk. `pending` is left holding the entries still
    /// to send when an attempt fails as a whole.
    async fn put_attempts(
        &self,
        calls: &CallSlot,
        pending: &mut Vec<Encoded>,
        outcomes: &mut RowOutcomes,
    ) -> Result<(), FaucetError> {
        let retry_cfg = self.config.retry_spec();
        let mut attempt = 0usize;
        // The highest input index confirmed so far per order key, to notice a
        // failed entry that lands after a later entry of its key.
        let mut confirmed_max: HashMap<String, usize> = HashMap::new();
        loop {
            // Built once per attempt and handed to the call by value; only a
            // context that runs the closure again (a retry policy on the slot)
            // rebuilds it from `pending`.
            let entries = std::sync::Mutex::new(Some(build_entries(pending)?));
            let response = calls
                .call("put", || async {
                    let records = match entries.lock().map_or(None, |mut g| g.take()) {
                        Some(records) => records,
                        None => build_entries(pending)?,
                    };
                    Ok(self
                        .client
                        .put_records()
                        .stream_name(&self.config.stream_name)
                        .set_records(Some(records))
                        .send()
                        .await)
                })
                .await?;

            match response {
                Ok(out) => {
                    let results = out.records();
                    let rejected = results.iter().filter(|r| r.error_code().is_some()).count();
                    let counted = out
                        .failed_record_count()
                        .and_then(|n| usize::try_from(n).ok());
                    if results.len() != pending.len() || counted.is_some_and(|n| n != rejected) {
                        let detail = format!(
                            "kinesis: PutRecords answered {} result(s) ({} failed, FailedRecordCount {}) \
                             for {} entries; the outcome of each record is unknown and the records \
                             are not re-sent",
                            results.len(),
                            rejected,
                            counted.map_or_else(|| "absent".to_string(), |n| n.to_string()),
                            pending.len()
                        );
                        metrics::counter!(
                            "faucet_sink_unknown_outcome_rows_total",
                            "connector" => "kinesis"
                        )
                        .increment(pending.len() as u64);
                        for entry in pending.iter() {
                            outcomes.fail(entry.index, FaucetError::Sink(detail.clone()));
                        }
                        return Ok(());
                    }
                    // Entries Kinesis accepted are final: they are never
                    // reopened or sent again. Only the entries it reported
                    // failed (it did not write them) are sent once more.
                    let mut retry: Vec<Encoded> = Vec::new();
                    for (entry, result) in pending.iter().zip(results) {
                        match result.error_code() {
                            None => {
                                if attempt > 0
                                    && confirmed_max
                                        .get(entry.order_key())
                                        .is_some_and(|&max| max > entry.index)
                                {
                                    note_order_inversion(&self.config.stream_name, entry);
                                }
                                let max = confirmed_max
                                    .entry(entry.order_key().to_string())
                                    .or_insert(entry.index);
                                *max = (*max).max(entry.index);
                                outcomes.confirm(entry.index);
                            }
                            Some(code) if attempt + 1 < retry_cfg.max_attempts => {
                                tracing::debug!(
                                    stream = %self.config.stream_name,
                                    code,
                                    "kinesis: an entry was not written; it will be sent again"
                                );
                                retry.push(entry.clone());
                            }
                            Some(code) => {
                                outcomes.fail(
                                    entry.index,
                                    FaucetError::Sink(format!(
                                        "kinesis: record rejected after {} attempt(s): {code}: {}",
                                        attempt + 1,
                                        result.error_message().unwrap_or("(no message)")
                                    )),
                                );
                            }
                        }
                    }
                    if retry.is_empty() {
                        return Ok(());
                    }
                    *pending = retry;
                    attempt += 1;
                    let delay = backoff_delay(
                        retry_cfg.initial_backoff_ms,
                        retry_cfg.max_backoff_ms,
                        attempt,
                    );
                    tracing::debug!(
                        stream = %self.config.stream_name,
                        retrying = pending.len(),
                        attempt,
                        delay_ms = delay.as_millis() as u64,
                        "kinesis: retrying partially-failed PutRecords entries"
                    );
                    calls.wait(delay).await?;
                }
                Err(err) => {
                    use aws_sdk_kinesis::error::ProvideErrorMetadata as _;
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
                            return Err(FaucetError::Sink(format!(
                                "kinesis: PutRecords to '{}' refused: {detail}",
                                self.config.stream_name
                            )));
                        }
                        PutClass::Unknown => {
                            metrics::counter!(
                                "faucet_sink_unknown_outcome_rows_total",
                                "connector" => "kinesis"
                            )
                            .increment(pending.len() as u64);
                            return Err(FaucetError::Sink(format!(
                                "kinesis: PutRecords to '{}' outcome unknown after {attempt} attempt(s): \
                                 {detail}; the records may have been written and are not re-sent",
                                self.config.stream_name
                            )));
                        }
                        PutClass::NotApplied => {
                            if attempt >= retry_cfg.max_attempts {
                                return Err(FaucetError::Sink(format!(
                                    "kinesis: PutRecords to '{}' failed after {attempt} attempts: {detail}",
                                    self.config.stream_name
                                )));
                            }
                            let delay = backoff_delay(
                                retry_cfg.initial_backoff_ms,
                                retry_cfg.max_backoff_ms,
                                attempt,
                            );
                            tracing::warn!(
                                stream = %self.config.stream_name,
                                error = %detail,
                                attempt,
                                delay_ms = delay.as_millis() as u64,
                                "kinesis: PutRecords was not applied; retrying"
                            );
                            calls.wait(delay).await?;
                        }
                    }
                }
            }
        }
    }

    /// Ship all encoded entries with bounded request concurrency, merging
    /// per-entry outcomes.
    ///
    /// A lane never fails the page: a chunk that fails as a whole fails only
    /// its own entries and the later entries of their keys, and the outcomes
    /// of every other lane stay. The outer `Err` is returned only when no
    /// entry anywhere was confirmed (#1168 R78).
    async fn ship(
        &self,
        calls: &CallSlot,
        encoded: Vec<Encoded>,
    ) -> Result<BTreeMap<usize, Result<(), FaucetError>>, FaucetError> {
        use futures::StreamExt;
        let mut merged: BTreeMap<usize, Result<(), FaucetError>> = BTreeMap::new();
        let mut first_error: Option<FaucetError> = None;
        let mut stream =
            futures::stream::iter(lanes(encoded, self.config.concurrency).into_iter().map(
                |lane| async move {
                    // One lane's requests in order; a key whose record failed for
                    // good fails its later records too, so no later record of the
                    // key is sent after an earlier one definitively failed.
                    let mut out: BTreeMap<usize, Result<(), FaucetError>> = BTreeMap::new();
                    let mut dead: HashSet<String> = HashSet::new();
                    let mut lane_error: Option<FaucetError> = None;
                    for chunk in
                        chunk_requests(lane, self.config.batch_size, self.config.max_request_bytes)
                    {
                        let (send, skip): (Vec<Encoded>, Vec<Encoded>) = chunk
                            .into_iter()
                            .partition(|e| !dead.contains(e.order_key()));
                        for e in skip {
                            out.insert(
                                e.index,
                                Err(FaucetError::Sink(format!(
                                    "kinesis: not sent — an earlier record with key '{}' failed",
                                    e.order_key()
                                ))),
                            );
                        }
                        if send.is_empty() {
                            continue;
                        }
                        let keys: Vec<(usize, String)> = send
                            .iter()
                            .map(|e| (e.index, e.order_key().to_string()))
                            .collect();
                        match self.put_chunk(calls, send).await {
                            Ok(result) => {
                                for (idx, key) in keys {
                                    if result.get(&idx).is_some_and(Result::is_err) {
                                        dead.insert(key);
                                    }
                                }
                                out.extend(result);
                            }
                            Err(e) => {
                                for (idx, key) in keys {
                                    out.insert(
                                        idx,
                                        Err(row_failure(&e, |o| FaucetError::Sink(o.to_string()))),
                                    );
                                    dead.insert(key);
                                }
                                lane_error.get_or_insert(e);
                            }
                        }
                    }
                    (out, lane_error)
                },
            ))
            .buffer_unordered(self.config.concurrency);
        while let Some((out, lane_error)) = stream.next().await {
            merged.extend(out);
            if first_error.is_none() {
                first_error = lane_error;
            }
        }
        match first_error {
            Some(e) if !merged.values().any(Result::is_ok) => Err(e),
            _ => Ok(merged),
        }
    }
}

/// Fail every entry of `pending` that has no outcome yet, with the labelled
/// text of the request failure (its type kept for a timeout or cancel).
fn fail_open(outcomes: &mut RowOutcomes, pending: &[Encoded], cause: &FaucetError) {
    for entry in pending {
        if !outcomes.is_decided(entry.index) {
            outcomes.fail(
                entry.index,
                row_failure(cause, |o| FaucetError::Sink(o.to_string())),
            );
        }
    }
}

/// A failed entry was accepted after a later entry of its key: Kinesis does
/// not order the entries of one request, so the key's order is inverted.
fn note_order_inversion(stream: &str, entry: &Encoded) {
    tracing::warn!(
        stream,
        key = %entry.order_key(),
        "kinesis: an entry that failed was accepted after a later entry of the same key; \
         the key's order is inverted"
    );
    metrics::counter!("faucet_sink_order_inversions_total", "connector" => "kinesis").increment(1);
}

#[faucet_core::async_trait]
impl MessageDriver for KinesisDriver {
    fn connector_name(&self) -> &'static str {
        "kinesis"
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(KinesisSinkConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        format!(
            "kinesis://{}/{}",
            self.config.region.as_deref().unwrap_or("default"),
            self.config.stream_name
        )
    }

    fn call_context(&self) -> CallContext {
        CallContext::new().without_retry()
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    /// A record with a bad payload for the format, an unresolvable partition
    /// or hash key, or above `max_record_size_bytes` fails alone.
    fn encode(&self, record: &Value) -> Result<OutboundMessage, FaucetError> {
        let partition_key = derive_partition_key(record, &self.config.partition_key)?;
        let hash_key = derive_explicit_hash_key(record, &self.config.explicit_hash_key)?;
        let data = encode_payload(record, self.config.value_format)?;
        let bytes = data.len() + partition_key.len();
        if bytes > self.config.max_record_size_bytes {
            return Err(FaucetError::Sink(format!(
                "kinesis: record is {bytes} bytes (data + partition key), above \
                 max_record_size_bytes {} — never sent",
                self.config.max_record_size_bytes
            )));
        }
        let mut m = OutboundMessage::new(self.config.stream_name.clone(), data)
            .with_key(partition_key.into_bytes());
        if let Some(h) = hash_key {
            m = m.with_header(HASH_KEY_HEADER, h);
        }
        Ok(m)
    }

    /// `publish` chunks, retries and bounds its own `put` calls.
    fn publish_is_one_call(&self) -> bool {
        false
    }

    /// The page's records in `PutRecords` requests: per-key lanes run
    /// concurrently, size-aware chunks, per-entry retry. A whole-request
    /// failure that outlives every retry fails the page.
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
        let mut shipped = self.ship(calls, encoded).await?;
        let outcomes: Vec<RowOutcome> = (0..n)
            .map(|i| {
                shipped.remove(&i).unwrap_or_else(|| {
                    Err(FaucetError::Sink(format!(
                        "kinesis: no delivery outcome was recorded for record {i}"
                    )))
                })
            })
            .collect();
        let delivered = outcomes.iter().filter(|o| o.is_ok()).count();
        tracing::info!(
            stream = %self.config.stream_name,
            records = delivered,
            "kinesis sink write complete"
        );
        Ok(outcomes)
    }

    fn page_error(&self, offered: usize, failed: &[(usize, FaucetError)]) -> Option<FaucetError> {
        let first = failed
            .first()
            .map(|(_, e)| e.to_string())
            .unwrap_or_default();
        Some(FaucetError::Sink(format!(
            "kinesis: {} of {offered} record(s) failed (first: {first})",
            failed.len()
        )))
    }

    /// Side-effect-free probe: `DescribeStreamSummary` (no records written).
    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::CheckContext,
    ) -> Result<faucet_core::CheckReport, FaucetError> {
        use faucet_core::{CheckReport, Probe};
        let start = std::time::Instant::now();
        let sent = calls
            .get()
            .with_timeout(ctx.timeout)
            .call("describe", || async {
                Ok(self
                    .client
                    .describe_stream_summary()
                    .stream_name(&self.config.stream_name)
                    .send()
                    .await)
            })
            .await;
        let probe = match sent {
            Err(FaucetError::Timeout { .. }) => {
                Probe::fail("describe_stream", start.elapsed(), "timed out")
            }
            Err(e) => Probe::fail("describe_stream", start.elapsed(), e.to_string()),
            Ok(Ok(_)) => Probe::pass("describe_stream", start.elapsed()),
            Ok(Err(e)) => Probe::fail(
                "describe_stream",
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

    fn keyed(index: usize, key: &str) -> Encoded {
        Encoded {
            index,
            partition_key: key.into(),
            hash_key: None,
            data: Vec::new(),
        }
    }

    #[test]
    fn entries_keep_order_keys_and_data() {
        let mut first = keyed(0, "a");
        first.data = b"one".to_vec();
        first.hash_key = Some("42".into());
        let built = build_entries(&[first, keyed(1, "b")]).unwrap();
        assert_eq!(built.len(), 2);
        assert_eq!(built[0].partition_key(), Some("a"));
        assert_eq!(built[0].data().as_ref(), b"one");
        assert_eq!(built[0].explicit_hash_key(), Some("42"));
        assert_eq!(built[1].partition_key(), Some("b"));
        assert_eq!(built[1].explicit_hash_key(), None);
    }

    #[test]
    fn a_key_stays_in_one_lane_in_order() {
        let entries: Vec<Encoded> = (0..40).map(|i| keyed(i, &format!("k{}", i % 5))).collect();
        let lanes = lanes(entries, 3);
        assert!(lanes.len() <= 3);
        for k in 0..5 {
            let key = format!("k{k}");
            let holding: Vec<&Vec<Encoded>> = lanes
                .iter()
                .filter(|l| l.iter().any(|e| e.partition_key == key))
                .collect();
            assert_eq!(holding.len(), 1, "key {key} is in exactly one lane");
            let idx: Vec<usize> = holding[0]
                .iter()
                .filter(|e| e.partition_key == key)
                .map(|e| e.index)
                .collect();
            assert!(idx.windows(2).all(|w| w[0] < w[1]));
        }
        let mut with_hash = keyed(0, "p");
        with_hash.hash_key = Some("42".into());
        assert_eq!(with_hash.order_key(), "42");
    }

    #[test]
    fn only_failed_entries_are_resent() {
        // After a partial failure the entries Kinesis accepted are final: the
        // resend carries only the failed ones, whatever their key (#1168 R78).
        // (This replaces `a_failure_resends_the_later_records_of_its_key`, which
        // asserted that accepted later records of a key were resent: the defect.)
        let mut outcomes = RowOutcomes::new();
        let pending = vec![keyed(0, "a"), keyed(1, "a"), keyed(2, "b"), keyed(3, "a")];
        outcomes.confirm(0);
        outcomes.confirm(2);
        outcomes.confirm(3);
        fail_open(&mut outcomes, &pending, &FaucetError::Sink("boom".into()));
        // 1 was open: it fails, the confirmed ones keep their outcome.
        let rows = outcomes.into_rows(4, "kinesis");
        assert!(rows[0].is_ok() && rows[2].is_ok() && rows[3].is_ok());
        assert!(rows[1].is_err());
    }

    #[test]
    fn fail_open_keeps_the_type_of_a_timeout() {
        let mut outcomes = RowOutcomes::new();
        let pending = vec![keyed(0, "a")];
        fail_open(
            &mut outcomes,
            &pending,
            &FaucetError::Timeout {
                operation: "put call".into(),
                after: Duration::from_secs(1),
            },
        );
        assert!(matches!(
            outcomes.into_rows(1, "kinesis").remove(0),
            Err(FaucetError::Timeout { .. })
        ));
    }

    use crate::config::{PartitionKey, ValueFormat};
    use serde_json::json;

    fn enc(index: usize, key: &str, bytes: usize) -> Encoded {
        Encoded {
            index,
            partition_key: key.to_string(),
            hash_key: None,
            data: vec![0u8; bytes],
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
        // A tight configured ceiling is still honoured (no unjittered floor
        // sneaking past the cap).
        assert_jittered_around(backoff_delay(100, 250, 9), 250);
    }

    #[test]
    fn backoff_is_decorrelated_across_calls() {
        // The whole point of #654 M13: up to 500 failed PutRecords entries must
        // not retry in lockstep. Identical inputs must not yield an identical
        // delay every time.
        let delays: Vec<Duration> = (0..32).map(|_| backoff_delay(100, 30_000, 3)).collect();
        assert!(
            delays.iter().any(|d| *d != delays[0]),
            "every delay identical — jitter is not being applied: {delays:?}"
        );
    }

    #[test]
    fn chunker_honours_count_and_byte_limits() {
        // Count limit.
        let entries: Vec<Encoded> = (0..7).map(|i| enc(i, "k", 10)).collect();
        let chunks = chunk_requests(entries, 3, 1_000_000);
        assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), [3, 3, 1]);

        // Byte limit: each entry is 11 bytes (10 data + 1 key).
        let entries: Vec<Encoded> = (0..6).map(|i| enc(i, "k", 10)).collect();
        let chunks = chunk_requests(entries, 500, 23);
        assert_eq!(chunks.iter().map(Vec::len).collect::<Vec<_>>(), [2, 2, 2]);

        // A single entry larger than the byte ceiling still ships alone
        // (the per-record ceiling is enforced upstream).
        let entries = vec![enc(0, "k", 100), enc(1, "k", 5)];
        let chunks = chunk_requests(entries, 500, 50);
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].len(), 1);

        assert!(chunk_requests(Vec::new(), 500, 100).is_empty());
    }

    async fn offline_sink(mut config: KinesisSinkConfig) -> KinesisSink {
        config.endpoint_url = Some("http://127.0.0.1:1".into());
        config.region = Some("us-east-1".into());
        config.credentials = faucet_common_kinesis::KinesisCredentials::AccessKey {
            access_key_id: "test".into(),
            secret_access_key: "test".into(),
            session_token: None,
        };
        KinesisSink::new(config).await.expect("sink builds")
    }

    #[tokio::test]
    async fn encode_records_partitions_failures_by_index() {
        let mut cfg = KinesisSinkConfig::new("events");
        cfg.partition_key = PartitionKey::Field {
            name: "user_id".into(),
        };
        cfg.max_record_size_bytes = 64;
        let sink = offline_sink(cfg).await;

        let records = vec![
            json!({"user_id": "u1", "v": 1}),                 // ok
            json!({"v": 2}),                                  // no key field
            json!({"user_id": "u3", "big": "x".repeat(100)}), // oversized
            json!({"user_id": "u4", "v": 4}),                 // ok
        ];
        let (encoded, failures) = sink.encode_records(&records);
        assert_eq!(encoded.len(), 2);
        assert_eq!(encoded[0].index, 0);
        assert_eq!(encoded[1].index, 3);
        assert_eq!(failures.len(), 2);
        assert!(
            failures[&1].to_string().contains("user_id"),
            "{}",
            failures[&1]
        );
        assert!(failures[&2].to_string().contains("max_record_size_bytes"));
    }

    #[tokio::test]
    async fn identity_overrides_and_empty_write() {
        use faucet_core::Sink as _;
        let sink = offline_sink(KinesisSinkConfig::new("events")).await;
        assert_eq!(sink.connector_name(), "kinesis");
        assert_eq!(sink.dataset_uri(), "kinesis://us-east-1/events");
        assert!(!sink.supports_idempotent_writes());
        assert_eq!(
            sink.supported_write_modes(),
            &[faucet_core::WriteMode::Append]
        );
        assert_eq!(sink.write_batch(&[]).await.unwrap(), 0, "empty is a no-op");
        let schema = sink.config_schema();
        assert!(schema["properties"]["stream_name"].is_object());
    }

    #[tokio::test]
    async fn value_format_string_encode_failure_is_per_record() {
        use faucet_core::Sink as _;
        let mut cfg = KinesisSinkConfig::new("events");
        cfg.value_format = ValueFormat::String;
        cfg.retry_max_attempts = 1;
        let sink = offline_sink(cfg).await;
        // Every record fails ENCODING (an object under 'string' format), so no
        // network request is ever attempted → per-record errors, outer Ok.
        let outcomes = sink
            .write_batch_partial(&[json!({"not": "a string"}), json!({"also": 1})])
            .await
            .expect("no request attempted");
        assert_eq!(outcomes.len(), 2);
        assert!(outcomes.iter().all(Result::is_err));
    }

    #[tokio::test]
    async fn whole_request_failure_propagates_as_outer_err() {
        use faucet_core::Sink as _;
        let mut cfg = KinesisSinkConfig::new("events");
        cfg.retry_max_attempts = 1; // fail fast against the unroutable endpoint
        cfg.retry_initial_backoff_ms = 1;
        let sink = offline_sink(cfg).await;
        let err = sink.write_batch(&[json!({"a": 1})]).await.unwrap_err();
        assert!(err.to_string().contains("PutRecords"), "{err}");
        let err = sink
            .write_batch_partial(&[json!({"a": 1})])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("PutRecords"), "{err}");
    }

    #[tokio::test]
    async fn check_probe_fails_cleanly_offline() {
        use faucet_core::Sink as _;
        let sink = offline_sink(KinesisSinkConfig::new("events")).await;
        let report = sink
            .check(&faucet_core::CheckContext {
                timeout: Duration::from_millis(500),
            })
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 1);
    }
}
