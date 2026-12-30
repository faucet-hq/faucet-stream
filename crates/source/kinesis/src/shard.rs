//! Per-shard consumer: iterator lifecycle, the `GetRecords` loop,
//! throttle-aware backoff, and payload decoding. The pure pieces (backoff
//! schedule, iterator-type mapping, record assembly) are separated from the
//! I/O loop so they unit-test offline.

use crate::config::{KinesisSourceConfig, OnDecodeError, StartPosition, ValueFormat};
use aws_sdk_kinesis::Client;
use aws_sdk_kinesis::types::ShardIteratorType;
use faucet_core::FaucetError;
use faucet_core::io::CallContext;
use serde_json::{Value, json};
use std::time::Duration;

/// Retry budget for non-throughput `GetRecords`/`GetShardIterator` errors.
/// Throughput throttling (`ProvisionedThroughputExceededException`) backs off
/// without consuming this budget — it is expected steady-state behavior at
/// the 2 MB/s/shard read cap, never an error.
pub(crate) const ERROR_RETRY_BUDGET: u32 = 8;

/// Hard cap on one retry sleep (before jitter). Bounds the exponential so a
/// long throttle can't stall a shard for minutes while its siblings drain.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Exponential backoff for `attempt` consecutive failures — `base * 2^attempt`
/// capped at [`MAX_BACKOFF`] — jittered through core's shared decorrelated
/// helper.
///
/// The previous per-shard jitter was a *fixed* 0–25% fraction hashed from the
/// shard id, which does not break a herd: after one shared throttle event every
/// shard's retry still landed inside the same narrow window, in the same
/// relative order, on every attempt. [`faucet_core::retry::apply_jitter`] draws
/// a fresh `[0.5, 1.5)` factor per call, decorrelated even between two shards
/// retrying in the same nanosecond (#654 M13).
pub(crate) fn backoff_delay(base: Duration, attempt: u32) -> Duration {
    let exp = base
        .saturating_mul(2u32.saturating_pow(attempt))
        .min(MAX_BACKOFF);
    faucet_core::retry::apply_jitter(exp)
}

/// Where a shard's iterator starts: the persisted bookmark wins, else the
/// configured start position. Pure.
pub(crate) fn iterator_request(
    start: &StartPosition,
    bookmarked_sequence: Option<&str>,
) -> (ShardIteratorType, Option<String>, Option<i64>) {
    if let Some(seq) = bookmarked_sequence {
        return (
            ShardIteratorType::AfterSequenceNumber,
            Some(seq.to_string()),
            None,
        );
    }
    match start {
        StartPosition::TrimHorizon => (ShardIteratorType::TrimHorizon, None, None),
        StartPosition::Latest => (ShardIteratorType::Latest, None, None),
        StartPosition::AtTimestamp { timestamp_secs } => {
            (ShardIteratorType::AtTimestamp, None, Some(*timestamp_secs))
        }
        StartPosition::AtSequenceNumber { sequence } => (
            ShardIteratorType::AtSequenceNumber,
            Some(sequence.clone()),
            None,
        ),
        StartPosition::AfterSequenceNumber { sequence } => (
            ShardIteratorType::AfterSequenceNumber,
            Some(sequence.clone()),
            None,
        ),
    }
}

/// Decode one Kinesis record payload per the configured format. Pure.
pub(crate) fn decode_payload(
    data: &[u8],
    format: ValueFormat,
    shard_id: &str,
    sequence: &str,
) -> Result<Value, FaucetError> {
    match format {
        ValueFormat::Json => faucet_core::fidelity::from_slice(data).map_err(|e| {
            FaucetError::Source(format!(
                "kinesis: record {sequence} in {shard_id} is not valid JSON: {e}"
            ))
        }),
        ValueFormat::String => match std::str::from_utf8(data) {
            Ok(s) => Ok(Value::String(s.to_string())),
            Err(e) => Err(FaucetError::Source(format!(
                "kinesis: record {sequence} in {shard_id} is not valid UTF-8: {e}"
            ))),
        },
        ValueFormat::Bytes => {
            use base64::Engine as _;
            Ok(Value::String(
                base64::engine::general_purpose::STANDARD.encode(data),
            ))
        }
    }
}

/// Attempts at a shard's first `GetShardIterator` before the run fails.
const INITIAL_ITERATOR_ATTEMPTS: u32 = 4;

/// [`decode_payload`] under `on_decode_error` (#789 MSG-53): `Ok(None)` is a
/// skipped record, `raw` emits `{ raw_base64, error }`. Pure.
pub(crate) fn decode_with_policy(
    data: &[u8],
    format: ValueFormat,
    policy: OnDecodeError,
    shard_id: &str,
    sequence: &str,
) -> Result<Option<Value>, FaucetError> {
    match decode_payload(data, format, shard_id, sequence) {
        Ok(v) => Ok(Some(v)),
        Err(e) => match policy {
            OnDecodeError::Fail => Err(e),
            OnDecodeError::Skip => {
                tracing::warn!(shard = %shard_id, sequence, error = %e,
                    "kinesis: skipping a record that does not decode");
                Ok(None)
            }
            OnDecodeError::Raw => {
                use base64::Engine as _;
                Ok(Some(serde_json::json!({
                    "raw_base64": base64::engine::general_purpose::STANDARD.encode(data),
                    "error": e.to_string(),
                })))
            }
        },
    }
}

/// Assemble the emitted record: decoded payload + Kinesis metadata. Pure.
pub(crate) fn assemble_record(
    payload: Value,
    partition_key: Option<&str>,
    sequence: &str,
    shard_id: &str,
    arrival_ms: Option<i64>,
) -> Value {
    json!({
        "data": payload,
        "partition_key": partition_key,
        "sequence_number": sequence,
        "shard_id": shard_id,
        "approximate_arrival_timestamp_ms": arrival_ms,
    })
}

/// A chunk of decoded records from one shard, or the worker's terminal state.
#[derive(Debug)]
pub(crate) enum ShardEvent {
    /// Decoded records paired with their per-record sequence numbers, in shard
    /// order. The consumer advances the shard bookmark **per record** as it
    /// buffers, so any emitted page's bookmark equals the sequence of its last
    /// included record — never a batch-final sequence that runs ahead of records
    /// still buffered but not yet emitted (audit #321 C2).
    /// `None` is a record `on_decode_error: skip` dropped: the bookmark
    /// still moves past it.
    Records {
        shard_id: String,
        records: Vec<(String, Option<Value>)>,
    },
    /// A shard that has delivered no record was read up to its tip: nothing
    /// arrived on it before `unix_secs`.
    CaughtUp { shard_id: String, unix_secs: i64 },
    /// The shard is fully consumed (closed shard reached its end).
    Done { shard_id: String },
    /// Unrecoverable failure after the retry budget.
    Failed {
        shard_id: String,
        error: FaucetError,
    },
}

/// Run one shard's consume loop, pushing [`ShardEvent`]s into `tx`. Exits when
/// the shard closes, the channel drops (main loop finished), or retries are
/// exhausted. Each `GetRecords` call holds one `permits` permit, so a stream
/// with more shards than permits still reads every shard in turn. Returns
/// `true` when the shard was fully drained.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_shard(
    client: Client,
    calls: CallContext,
    config: KinesisSourceConfig,
    shard_id: String,
    bookmarked_sequence: Option<String>,
    tx: tokio::sync::mpsc::Sender<ShardEvent>,
    behind: BehindLatest,
    permits: std::sync::Arc<tokio::sync::Semaphore>,
) -> bool {
    let poll_interval = config.poll_interval();
    let mut last_sequence = bookmarked_sequence.clone();
    let mut attempts = Attempts::default();
    // Where this worker started: a `latest` iterator that has to be taken
    // again before any record was read must not reopen at a newer tip, or the
    // records written since the first iterator would be skipped (R37).
    let anchor = resume_time(std::time::SystemTime::now());

    // The first iterator is retried like a later one (#789 MSG-95): a
    // throttled GetShardIterator at start used to fail the run.
    let mut iterator = {
        let mut attempt = 0u32;
        loop {
            let start = if attempt == 0 {
                config.start_position.clone()
            } else {
                reacquire_start(&config.start_position, last_sequence.as_deref(), anchor)
            };
            match acquire_iterator(
                &client,
                &calls,
                &config,
                &start,
                &shard_id,
                last_sequence.as_deref(),
            )
            .await
            {
                Ok(it) => break it,
                Err(error) if attempt + 1 < INITIAL_ITERATOR_ATTEMPTS && !spent(&error) => {
                    attempt += 1;
                    tracing::debug!(shard = %shard_id, error = %error, attempt,
                        "kinesis: GetShardIterator failed; retrying");
                    if let Err(error) = calls.wait(backoff_delay(poll_interval, attempt)).await {
                        let _ = tx.send(ShardEvent::Failed { shard_id, error }).await;
                        return false;
                    }
                }
                Err(error) => {
                    let _ = tx.send(ShardEvent::Failed { shard_id, error }).await;
                    return false;
                }
            }
        }
    };

    loop {
        if tx.is_closed() {
            return false; // the stream was dropped or finished
        }
        let Some(current) = iterator.clone() else {
            // NextShardIterator == None → the shard is closed and drained.
            let _ = tx.send(ShardEvent::Done { shard_id }).await;
            return true;
        };

        let permit = permits
            .acquire()
            .await
            .expect("the shard permit semaphore is never closed");
        let requested_at = resume_time(std::time::SystemTime::now());
        let response = calls
            .call("get_records", || async {
                Ok(client
                    .get_records()
                    .shard_iterator(&current)
                    .limit(config.records_per_request as i32)
                    .send()
                    .await)
            })
            .await;
        drop(permit);
        let response = match response {
            Ok(r) => r,
            Err(error) => {
                let _ = tx.send(ShardEvent::Failed { shard_id, error }).await;
                return false;
            }
        };
        match response {
            Ok(out) => {
                attempts = Attempts::default();
                let records = out.records();
                if !records.is_empty() {
                    let mut decoded = Vec::with_capacity(records.len());
                    for r in records {
                        let sequence = r.sequence_number();
                        let partition_key = r.partition_key();
                        let arrival_ms = r
                            .approximate_arrival_timestamp()
                            .map(|t| t.to_millis().unwrap_or_default());
                        let payload = match decode_with_policy(
                            r.data().as_ref(),
                            config.value_format,
                            config.on_decode_error,
                            &shard_id,
                            sequence,
                        ) {
                            Ok(p) => p,
                            Err(error) => {
                                let _ = tx.send(ShardEvent::Failed { shard_id, error }).await;
                                return false;
                            }
                        };
                        last_sequence = Some(sequence.to_string());
                        decoded.push((
                            sequence.to_string(),
                            payload.map(|payload| {
                                assemble_record(
                                    payload,
                                    partition_key,
                                    sequence,
                                    &shard_id,
                                    arrival_ms,
                                )
                            }),
                        ));
                    }
                    if tx
                        .send(ShardEvent::Records {
                            shard_id: shard_id.clone(),
                            records: decoded,
                        })
                        .await
                        .is_err()
                    {
                        return false; // main loop finished (max_messages / cancel)
                    }
                }
                iterator = out.next_shard_iterator().map(str::to_string);
                // Behind records arrive back-to-back; caught-up shards wait
                // the poll interval (the 5 reads/sec/shard API budget).
                let behind_ms = out.millis_behind_latest().unwrap_or(0);
                if records.is_empty()
                    && behind_ms == 0
                    && last_sequence.is_none()
                    && tx
                        .send(ShardEvent::CaughtUp {
                            shard_id: shard_id.clone(),
                            unix_secs: requested_at,
                        })
                        .await
                        .is_err()
                {
                    return false;
                }
                if let Ok(mut m) = behind.lock() {
                    m.insert(shard_id.clone(), behind_ms);
                }
                if tx.is_closed() {
                    return false;
                }
                if (records.is_empty() || behind_ms == 0)
                    && let Err(error) = calls.wait(poll_interval).await
                {
                    let _ = tx.send(ShardEvent::Failed { shard_id, error }).await;
                    return false;
                }
            }
            Err(err) => {
                let service = err.into_service_error();
                if service.is_provisioned_throughput_exceeded_exception() {
                    // Expected at the 2 MB/s/shard cap — back off (growing
                    // with each consecutive throttle, #789 MSG-95), don't fail.
                    let delay = backoff_delay(poll_interval, attempts.throttled().min(4));
                    tracing::debug!(shard = %shard_id, delay_ms = delay.as_millis() as u64,
                        "kinesis: throughput exceeded; backing off");
                    if tx.is_closed() {
                        return false;
                    }
                    if let Err(error) = calls.wait(delay).await {
                        let _ = tx.send(ShardEvent::Failed { shard_id, error }).await;
                        return false;
                    }
                    continue;
                }
                if service.is_expired_iterator_exception() {
                    tracing::debug!(shard = %shard_id, "kinesis: iterator expired; re-acquiring");
                    match acquire_iterator(
                        &client,
                        &calls,
                        &config,
                        &reacquire_start(&config.start_position, last_sequence.as_deref(), anchor),
                        &shard_id,
                        last_sequence.as_deref(),
                    )
                    .await
                    {
                        Ok(it) => {
                            iterator = it;
                            continue;
                        }
                        Err(error) => {
                            let _ = tx.send(ShardEvent::Failed { shard_id, error }).await;
                            return false;
                        }
                    }
                }
                let error_attempts = attempts.failed();
                if error_attempts >= ERROR_RETRY_BUDGET {
                    let _ = tx
                        .send(ShardEvent::Failed {
                            shard_id: shard_id.clone(),
                            error: FaucetError::Source(format!(
                                "kinesis: GetRecords on {shard_id} failed after \
                                 {ERROR_RETRY_BUDGET} attempts: {service}"
                            )),
                        })
                        .await;
                    return false;
                }
                let delay = backoff_delay(poll_interval, error_attempts);
                tracing::warn!(shard = %shard_id, error = %service,
                    attempt = error_attempts, delay_ms = delay.as_millis() as u64,
                    "kinesis: GetRecords failed; retrying");
                if let Err(error) = calls.wait(delay).await {
                    let _ = tx.send(ShardEvent::Failed { shard_id, error }).await;
                    return false;
                }
            }
        }
    }
}

/// Margin taken off a caught-up time before it is persisted: the time is the
/// reader's clock, Kinesis compares it with its own arrival timestamps.
/// Resuming a little early is free — the shard delivered nothing this run, so
/// nothing in the margin is read twice.
pub(crate) const RESUME_CLOCK_MARGIN_SECS: i64 = 5;

/// The start position a re-acquired iterator uses: a `latest` start that read
/// nothing yet becomes `AT_TIMESTAMP` at the worker's start `anchor`, so the
/// new iterator covers what arrived since instead of opening at a newer tip.
/// The anchor sits [`RESUME_CLOCK_MARGIN_SECS`] early, so this can repeat a
/// record, never skip one. Every other start re-acquires deterministically.
pub(crate) fn reacquire_start(
    start: &StartPosition,
    last_sequence: Option<&str>,
    anchor: i64,
) -> StartPosition {
    match (start, last_sequence) {
        (StartPosition::Latest, None) => StartPosition::AtTimestamp {
            timestamp_secs: anchor,
        },
        _ => start.clone(),
    }
}

/// The `AT_TIMESTAMP` (Unix seconds, rounded down) a read made at `now` lets a
/// sequence-less shard resume from. Pure.
pub(crate) fn resume_time(now: std::time::SystemTime) -> i64 {
    let secs = now
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    (secs - RESUME_CLOCK_MARGIN_SECS).max(0)
}

/// Whether `error` is the call context running out (cancel / deadline), which
/// no retry can recover from.
fn spent(error: &FaucetError) -> bool {
    matches!(
        error,
        FaucetError::Cancelled { .. } | FaucetError::Timeout { .. }
    )
}

/// Consecutive `GetRecords` setbacks since the last success. Throttles only
/// lengthen the backoff; they never spend the error budget, so a few throttles
/// followed by one transient error do not fail the shard.
#[derive(Debug, Default)]
struct Attempts {
    errors: u32,
    throttles: u32,
}

impl Attempts {
    fn throttled(&mut self) -> u32 {
        self.throttles = self.throttles.saturating_add(1);
        self.throttles
    }

    fn failed(&mut self) -> u32 {
        self.errors = self.errors.saturating_add(1);
        self.errors
    }
}

/// Each shard's latest `MillisBehindLatest` from `GetRecords` (#733).
pub(crate) type BehindLatest =
    std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, i64>>>;

/// `MillisBehindLatest` for one shard read from `bookmarked_sequence` (or the
/// configured start position): one `GetRecords` of at most one record. A
/// closed, drained shard reports none.
pub(crate) async fn probe_behind(
    client: &Client,
    calls: &CallContext,
    config: &KinesisSourceConfig,
    shard_id: &str,
    bookmarked_sequence: Option<&str>,
) -> Result<Option<i64>, FaucetError> {
    let Some(iterator) = acquire_iterator(
        client,
        calls,
        config,
        &config.start_position,
        shard_id,
        bookmarked_sequence,
    )
    .await?
    else {
        return Ok(None);
    };
    let out = calls
        .call("get_records", || async {
            Ok(client
                .get_records()
                .shard_iterator(&iterator)
                .limit(1)
                .send()
                .await)
        })
        .await?
        .map_err(|e| {
            FaucetError::Source(format!(
                "kinesis: GetRecords on {shard_id} failed: {}",
                e.into_service_error()
            ))
        })?;
    Ok(out.millis_behind_latest())
}

/// Acquire a shard iterator at the bookmark (if any) or start position.
async fn acquire_iterator(
    client: &Client,
    calls: &CallContext,
    config: &KinesisSourceConfig,
    start: &StartPosition,
    shard_id: &str,
    bookmarked_sequence: Option<&str>,
) -> Result<Option<String>, FaucetError> {
    let (iterator_type, sequence, timestamp_secs) = iterator_request(start, bookmarked_sequence);
    let out = calls
        .call("get_shard_iterator", || async {
            let mut req = client
                .get_shard_iterator()
                .stream_name(&config.stream_name)
                .shard_id(shard_id)
                .shard_iterator_type(iterator_type.clone());
            if let Some(seq) = &sequence {
                req = req.starting_sequence_number(seq);
            }
            if let Some(secs) = timestamp_secs {
                req = req.timestamp(aws_sdk_kinesis::primitives::DateTime::from_secs(secs));
            }
            Ok(req.send().await)
        })
        .await?
        .map_err(|e| {
            FaucetError::Source(format!(
                "kinesis: GetShardIterator for {shard_id} failed: {}",
                e.into_service_error()
            ))
        })?;
    Ok(out.shard_iterator().map(str::to_string))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_latest_start_that_read_nothing_reacquires_at_the_workers_start() {
        let at = StartPosition::AtTimestamp { timestamp_secs: 77 };
        assert_eq!(reacquire_start(&StartPosition::Latest, None, 77), at);
        // Once a sequence was read, the iterator resumes after it instead.
        assert_eq!(
            reacquire_start(&StartPosition::Latest, Some("9"), 77),
            StartPosition::Latest
        );
        assert_eq!(
            reacquire_start(&StartPosition::TrimHorizon, None, 77),
            StartPosition::TrimHorizon
        );
        assert_eq!(
            reacquire_start(&at, None, 80),
            StartPosition::AtTimestamp { timestamp_secs: 77 }
        );
    }

    #[test]
    fn a_caught_up_read_resumes_a_little_earlier_in_whole_seconds() {
        let at = std::time::UNIX_EPOCH + Duration::from_millis(1_700_000_000_900);
        assert_eq!(resume_time(at), 1_700_000_000 - RESUME_CLOCK_MARGIN_SECS);
        assert_eq!(resume_time(std::time::UNIX_EPOCH), 0);
    }
    /// The value-fidelity corpus (#885): every record, serialized the way a
    /// producer sends it, decodes back unchanged.
    #[test]
    fn the_fidelity_corpus_decodes_unchanged() {
        use faucet_conformance::fidelity;
        let sent = fidelity::corpus();
        let mut landed = Vec::new();
        for record in &sent {
            let bytes = serde_json::to_vec(record).unwrap();
            landed.push(decode_payload(&bytes, ValueFormat::Json, "shard", "1").unwrap());
        }
        fidelity::assert_round_trip(&sent, &landed, fidelity::Tolerance::exact());
    }

    #[test]
    fn throttles_do_not_spend_the_error_budget() {
        let mut a = Attempts::default();
        for n in 1..=10 {
            assert_eq!(a.throttled(), n);
        }
        assert_eq!(a.failed(), 1);
        assert!(a.failed() < ERROR_RETRY_BUDGET);
    }

    #[test]
    fn undecodable_records_follow_on_decode_error() {
        let bad = b"not json";
        assert!(decode_with_policy(bad, ValueFormat::Json, OnDecodeError::Fail, "s", "1").is_err());
        assert_eq!(
            decode_with_policy(bad, ValueFormat::Json, OnDecodeError::Skip, "s", "1").unwrap(),
            None
        );
        let raw = decode_with_policy(bad, ValueFormat::Json, OnDecodeError::Raw, "s", "1")
            .unwrap()
            .unwrap();
        assert_eq!(raw["raw_base64"], "bm90IGpzb24=");
        assert!(raw["error"].as_str().unwrap().contains("not valid JSON"));
        assert_eq!(
            decode_with_policy(b"{}", ValueFormat::Json, OnDecodeError::Skip, "s", "1").unwrap(),
            Some(serde_json::json!({}))
        );
    }

    /// Assert a jittered delay sits in core's documented `[0.5, 1.5)` band
    /// around `expected` and never collapses to zero (a zero sleep would turn
    /// the throttle backoff into a busy-spin against the 5 reads/sec/shard
    /// budget).
    fn assert_jittered_around(actual: Duration, expected: Duration) {
        let lo = expected.mul_f64(0.5);
        let hi = expected.mul_f64(1.5);
        assert!(
            actual >= lo && actual < hi,
            "delay {actual:?} outside jitter band [{lo:?}, {hi:?}) for {expected:?}"
        );
        assert!(!actual.is_zero(), "jittered delay collapsed to zero");
    }

    #[test]
    fn backoff_doubles_and_caps_within_the_jitter_band() {
        let base = Duration::from_millis(1000);
        assert_jittered_around(backoff_delay(base, 0), Duration::from_secs(1));
        assert_jittered_around(backoff_delay(base, 1), Duration::from_secs(2));
        assert_jittered_around(backoff_delay(base, 3), Duration::from_secs(8));
        // Capped at MAX_BACKOFF, including when `2^attempt` saturates.
        assert_jittered_around(backoff_delay(base, 10), MAX_BACKOFF);
        assert_jittered_around(backoff_delay(base, u32::MAX), MAX_BACKOFF);
    }

    #[test]
    fn backoff_is_decorrelated_across_calls() {
        // Shards recovering from one shared throttle event must not re-fire in
        // lockstep — the fixed per-shard fraction this replaced always did
        // (#654 M13). Identical inputs must not yield an identical delay.
        let base = Duration::from_millis(1000);
        let delays: Vec<Duration> = (0..32).map(|_| backoff_delay(base, 2)).collect();
        assert!(
            delays.iter().any(|d| *d != delays[0]),
            "every delay identical — jitter is not being applied: {delays:?}"
        );
    }

    #[test]
    fn iterator_request_maps_positions_and_prefers_bookmark() {
        // Bookmark always wins.
        let (t, seq, ts) = iterator_request(&StartPosition::TrimHorizon, Some("42"));
        assert_eq!(t, ShardIteratorType::AfterSequenceNumber);
        assert_eq!(seq.as_deref(), Some("42"));
        assert!(ts.is_none());

        let (t, seq, ts) = iterator_request(&StartPosition::TrimHorizon, None);
        assert_eq!(t, ShardIteratorType::TrimHorizon);
        assert!(seq.is_none() && ts.is_none());

        let (t, ..) = iterator_request(&StartPosition::Latest, None);
        assert_eq!(t, ShardIteratorType::Latest);

        let (t, seq, ts) = iterator_request(
            &StartPosition::AtTimestamp {
                timestamp_secs: 1_716_700_000,
            },
            None,
        );
        assert_eq!(t, ShardIteratorType::AtTimestamp);
        assert!(seq.is_none());
        assert_eq!(ts, Some(1_716_700_000));

        let (t, seq, _) = iterator_request(
            &StartPosition::AtSequenceNumber {
                sequence: "9".into(),
            },
            None,
        );
        assert_eq!(t, ShardIteratorType::AtSequenceNumber);
        assert_eq!(seq.as_deref(), Some("9"));

        let (t, seq, _) = iterator_request(
            &StartPosition::AfterSequenceNumber {
                sequence: "9".into(),
            },
            None,
        );
        assert_eq!(t, ShardIteratorType::AfterSequenceNumber);
        assert_eq!(seq.as_deref(), Some("9"));
    }

    #[test]
    fn payload_decodes_per_format() {
        let json_ok = decode_payload(br#"{"a":1}"#, ValueFormat::Json, "s", "1").unwrap();
        assert_eq!(json_ok["a"], 1);
        let json_err = decode_payload(b"not json", ValueFormat::Json, "shardId-x", "42");
        let msg = json_err.unwrap_err().to_string();
        assert!(msg.contains("shardId-x") && msg.contains("42"), "{msg}");

        let s = decode_payload("héllo".as_bytes(), ValueFormat::String, "s", "1").unwrap();
        assert_eq!(s, Value::String("héllo".into()));
        assert!(decode_payload(&[0xff, 0xfe], ValueFormat::String, "s", "1").is_err());

        let b = decode_payload(&[1, 2, 3], ValueFormat::Bytes, "s", "1").unwrap();
        assert_eq!(b, Value::String("AQID".into()));
    }

    #[test]
    fn record_assembly_shape() {
        let r = assemble_record(
            serde_json::json!({"x": 1}),
            Some("user-7"),
            "495",
            "shardId-000000000002",
            Some(1_716_700_000_123),
        );
        assert_eq!(r["data"]["x"], 1);
        assert_eq!(r["partition_key"], "user-7");
        assert_eq!(r["sequence_number"], "495");
        assert_eq!(r["shard_id"], "shardId-000000000002");
        assert_eq!(r["approximate_arrival_timestamp_ms"], 1_716_700_000_123i64);
    }

    #[test]
    fn record_without_a_partition_key_carries_null() {
        let r = assemble_record(serde_json::json!({"x": 1}), None, "495", "s", None);
        assert!(r["partition_key"].is_null());
        assert_eq!(r["sequence_number"], "495");
    }
}
