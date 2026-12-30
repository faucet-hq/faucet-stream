//! `NatsSink` — the NATS producer implementation (the one module that does I/O).
//!
//! Append-only: each record is serialized to JSON and published to a subject
//! (fixed, or per-record from `subject_field`). Core NATS flushes the client
//! after every `batch_size` records; JetStream mode awaits each publish's
//! acknowledgement and reports a per-row outcome. Every batch is bounded by
//! `publish_timeout_secs`, which the driver enforces itself so that rows whose
//! acknowledgement already arrived keep their outcome when it elapses.

use crate::config::NatsSinkConfig;
use async_trait::async_trait;
use bytes::Bytes;
use faucet_core::driver::{
    DriverSink, MessageDriver, MessageSinkDriver, OutboundMessage, RowOutcomes,
};
use faucet_core::{CallSlot, FaucetError, Sink};
use serde_json::Value;
use std::time::Duration;
use tokio::sync::OnceCell;

/// A sink that publishes each record as a JSON NATS message.
///
/// The client is built lazily on the first write (see [`NatsSink::new`]), so an
/// unreachable server fails on the first `write_batch` rather than at
/// construction time. The client is reused across batches.
///
/// Built on the messaging family driver (RFC 0014): `NatsDriver` encodes and
/// publishes; [`MessageSinkDriver`] drives the `batch_size` groups, the
/// `publish_timeout_secs` bound and the per-row outcomes.
pub struct NatsSink {
    inner: DriverSink<MessageSinkDriver<NatsDriver>>,
}

/// The NATS I/O primitives the messaging driver runs on.
pub(crate) struct NatsDriver {
    config: NatsSinkConfig,
    client: OnceCell<async_nats::Client>,
    /// Whether the core-NATS "publish is not acknowledged" warning was logged.
    warned_unacknowledged: std::sync::atomic::AtomicBool,
}

impl NatsSink {
    /// Create a new NATS sink. Validates the config but does **not** connect —
    /// the client is built lazily on the first write.
    pub async fn new(config: NatsSinkConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        Ok(Self {
            inner: DriverSink::new(MessageSinkDriver::new(NatsDriver {
                config,
                client: OnceCell::new(),
                warned_unacknowledged: std::sync::atomic::AtomicBool::new(false),
            })),
        })
    }

    #[cfg(test)]
    fn resolve_subject(&self, record: &Value) -> Result<String, FaucetError> {
        self.inner.driver().driver().resolve_subject(record)
    }
}

#[async_trait]
impl Sink for NatsSink {
    faucet_core::forward_sink!(inner);
}

impl NatsDriver {
    /// The shared NATS client, built once.
    async fn client(&self, calls: &CallSlot) -> Result<async_nats::Client, FaucetError> {
        self.client
            .get_or_try_init(|| {
                calls.call_once(
                    "connect",
                    faucet_common_nats::connect(&self.config.connection),
                )
            })
            .await
            .cloned()
    }

    /// Resolve the destination subject for a record: the per-record
    /// `subject_field` value when configured, else the fixed `subject`.
    fn resolve_subject(&self, record: &Value) -> Result<String, FaucetError> {
        match &self.config.subject_field {
            None => Ok(self.config.subject.clone()),
            Some(field) => match record.get(field) {
                Some(Value::String(s)) if !s.is_empty() => {
                    crate::subject::check_record_subject(s, field, &self.config.allowed_subjects)?;
                    Ok(s.clone())
                }
                Some(Value::String(_)) => Err(FaucetError::Sink(format!(
                    "nats sink: subject_field '{field}' resolved to an empty string"
                ))),
                Some(other) => Err(FaucetError::Sink(format!(
                    "nats sink: subject_field '{field}' must be a string, got {other}"
                ))),
                None => Err(FaucetError::Sink(format!(
                    "nats sink: subject_field '{field}' is absent from record"
                ))),
            },
        }
    }
}

#[async_trait]
impl MessageDriver for NatsDriver {
    fn connector_name(&self) -> &'static str {
        "nats"
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(NatsSinkConfig)).unwrap_or(Value::Null)
    }

    fn dataset_uri(&self) -> String {
        let subject = match &self.config.subject_field {
            Some(f) => format!("(from_field:{f})"),
            None => self.config.subject.clone(),
        };
        faucet_common_nats::dataset_uri(&self.config.connection.servers, &subject)
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    /// A record whose subject cannot be resolved fails alone.
    fn encode(&self, record: &Value) -> Result<OutboundMessage, FaucetError> {
        let subject = self.resolve_subject(record)?;
        Ok(OutboundMessage::new(subject, message_payload(record)?))
    }

    fn group_size(&self) -> usize {
        self.config.batch_size
    }

    /// The driver bounds each group by `publish_timeout_secs` itself
    /// ([`NatsDriver::publish_timeout`]), so the adapter's bound, which would
    /// drop the publish future and every acknowledgement already observed in
    /// it, is not used (#1168 R132).
    fn group_timeout(&self) -> Option<Duration> {
        None
    }

    /// `publish` runs its own `publish` call and timeout.
    fn publish_is_one_call(&self) -> bool {
        false
    }

    async fn connect(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.client(calls).await.map(|_| ())
    }

    /// Core NATS: the group's publishes then a flush. JetStream: the group's
    /// publishes, then each acknowledgement as it arrives (#789 MSG-31).
    ///
    /// The per-row outcomes live outside the timed future, so when
    /// `publish_timeout_secs` elapses (or the run's deadline or a cancel ends
    /// the call) the rows already acknowledged keep their `Ok` and only the rest
    /// fail, with a typed [`FaucetError::Timeout`] (the stream may still hold
    /// them: an unknown outcome).
    async fn publish(
        &self,
        calls: &CallSlot,
        group: Vec<OutboundMessage>,
    ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
        let n = group.len();
        let client = self.client(calls).await?;
        let limit = self.publish_timeout();
        let mut outcomes = RowOutcomes::new();
        let ended = if self.config.jetstream {
            let js = async_nats::jetstream::new(client);
            calls
                .call_once("publish", async {
                    Ok(tokio::time::timeout(limit, js_group(&js, group, &mut outcomes)).await)
                })
                .await
        } else {
            if !self
                .warned_unacknowledged
                .swap(true, std::sync::atomic::Ordering::Relaxed)
            {
                tracing::warn!(
                    "core NATS publish is not acknowledged by the server; a disconnect before \
                     the server processes the buffer can lose rows reported written. Use \
                     jetstream: true for confirmed delivery"
                );
            }
            calls
                .call_once("publish", async {
                    Ok(
                        tokio::time::timeout(limit, core_group(&client, group, &mut outcomes))
                            .await,
                    )
                })
                .await
        };
        match ended {
            Ok(Ok(Ok(()))) => {}
            // The flush failed as a whole.
            Ok(Ok(Err(e))) => return Err(e),
            Ok(Err(_elapsed)) => outcomes.fail_undecided(
                0..n,
                &FaucetError::Timeout {
                    operation: "nats publish".into(),
                    after: limit,
                },
                "nats",
            ),
            Err(cause) => outcomes.fail_undecided(0..n, &cause, "nats"),
        }
        Ok(outcomes.into_rows(n, "nats"))
    }

    async fn flush(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        let client = self.client(calls).await?;
        let limit = self.publish_timeout();
        calls
            .call_once("flush", async {
                tokio::time::timeout(limit, client.flush())
                    .await
                    .map_err(|_| FaucetError::Timeout {
                        operation: "nats flush".into(),
                        after: limit,
                    })?
                    .map_err(|e| FaucetError::Sink(format!("nats flush: {e}")))
            })
            .await
    }
}

impl NatsDriver {
    /// The bound on one group: `publish_timeout_secs`.
    pub(crate) fn publish_timeout(&self) -> Duration {
        Duration::from_secs(self.config.publish_timeout_secs)
    }
}

/// Publish a group to JetStream and decide each row as its acknowledgement
/// arrives. A publish that fails is its row's failure; acknowledgements that
/// are already ready when a later publish stalls are not lost.
async fn js_group(
    js: &async_nats::jetstream::Context,
    group: Vec<OutboundMessage>,
    outcomes: &mut RowOutcomes,
) -> Result<(), FaucetError> {
    use futures::stream::FuturesUnordered;
    let mut acks = FuturesUnordered::new();
    for (i, m) in group.into_iter().enumerate() {
        match js.publish(m.destination, Bytes::from(m.payload)).await {
            Ok(ack) => acks.push(async move {
                (
                    i,
                    ack.await.map(|_| ()).map_err(|e| {
                        FaucetError::Sink(format!("nats jetstream publish not acknowledged: {e}"))
                    }),
                )
            }),
            Err(e) => outcomes.fail(i, FaucetError::Sink(format!("nats jetstream publish: {e}"))),
        }
        decide_ready_acks(&mut acks, outcomes);
    }
    drain_acks(&mut acks, outcomes).await;
    Ok(())
}

/// Decide every acknowledgement that is already available, without waiting.
fn decide_ready_acks<F>(acks: &mut futures::stream::FuturesUnordered<F>, outcomes: &mut RowOutcomes)
where
    F: std::future::Future<Output = (usize, Result<(), FaucetError>)>,
{
    use futures::{FutureExt, StreamExt};
    while let Some(Some((row, result))) = acks.next().now_or_never() {
        match result {
            Ok(()) => outcomes.confirm(row),
            Err(e) => outcomes.fail(row, e),
        }
    }
}

/// Wait for the remaining acknowledgements, deciding each row as its own
/// arrives. Dropped part-way (a timeout), the rows already decided stay decided.
async fn drain_acks<F>(acks: &mut futures::stream::FuturesUnordered<F>, outcomes: &mut RowOutcomes)
where
    F: std::future::Future<Output = (usize, Result<(), FaucetError>)>,
{
    use futures::StreamExt;
    while let Some((row, result)) = acks.next().await {
        match result {
            Ok(()) => outcomes.confirm(row),
            Err(e) => outcomes.fail(row, e),
        }
    }
}

/// Publish a group to core NATS, then flush. A message the server would refuse
/// fails alone; the rest go out. Rows are confirmed once the flush succeeded.
async fn core_group(
    client: &async_nats::Client,
    group: Vec<OutboundMessage>,
    outcomes: &mut RowOutcomes,
) -> Result<(), FaucetError> {
    let n = group.len();
    let max_payload = client.server_info().max_payload;
    for (i, m) in group.into_iter().enumerate() {
        if m.payload.len() > max_payload {
            outcomes.fail(
                i,
                FaucetError::Sink(format!(
                    "nats publish: message of {} bytes exceeds the server's max_payload of \
                     {max_payload} bytes",
                    m.payload.len()
                )),
            );
            continue;
        }
        if let Err(e) = client.publish(m.destination, Bytes::from(m.payload)).await {
            outcomes.fail(i, FaucetError::Sink(format!("nats publish: {e}")));
        }
    }
    client
        .flush()
        .await
        .map_err(|e| FaucetError::Sink(format!("nats flush: {e}")))?;
    for i in 0..n {
        if !outcomes.is_decided(i) {
            outcomes.confirm(i);
        }
    }
    Ok(())
}

/// The message body for `record`: its JSON text.
fn message_payload(record: &Value) -> Result<Bytes, serde_json::Error> {
    serde_json::to_vec(record).map(Bytes::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    /// The value-fidelity corpus (#885): every record this sink encodes reads
    /// back unchanged.
    #[test]
    fn the_fidelity_corpus_encodes_unchanged() {
        use faucet_conformance::fidelity;
        let sent = fidelity::corpus();
        let mut landed = Vec::new();
        for record in &sent {
            let bytes: Vec<u8> = message_payload(record).unwrap().to_vec();
            landed.push(faucet_core::fidelity::from_slice(&bytes).unwrap());
        }
        fidelity::assert_round_trip(&sent, &landed, fidelity::Tolerance::exact());
    }

    use serde_json::json;

    /// Grouping reaches the messaging driver; the publish bound now lives in the
    /// driver (`publish_timeout`), not in the adapter's `group_timeout`, so an
    /// acknowledgement already observed survives the bound (#1168 R132). The
    /// old `group_timeout() == Some(3s)` assertion pinned the adapter seam being
    /// moved, not a defect.
    #[tokio::test]
    async fn the_driver_publishes_in_batch_size_groups_bounded_by_the_timeout() {
        let mut cfg = NatsSinkConfig::new("events.out");
        cfg.batch_size = 7;
        cfg.publish_timeout_secs = 3;
        let sink = NatsSink::new(cfg).await.unwrap();
        let driver = sink.inner.driver().driver();
        assert_eq!(driver.group_size(), 7);
        assert_eq!(driver.publish_timeout(), Duration::from_secs(3));
        assert_eq!(driver.group_timeout(), None);
        assert!(!driver.publish_is_one_call());
        let m = driver.encode(&json!({"id": 1})).unwrap();
        assert_eq!(m.destination, "events.out");
        assert_eq!(m.payload, br#"{"id":1}"#.to_vec());
        assert!(!sink.supports_idempotent_writes());
    }

    #[tokio::test]
    async fn schema_and_a_per_record_subject_uri() {
        let mut cfg = NatsSinkConfig::new("events.out");
        cfg.subject_field = Some("topic".into());
        let sink = NatsSink::new(cfg).await.unwrap();
        assert!(sink.config_schema().is_object());
        assert!(sink.dataset_uri().contains("from_field:topic"));
    }

    #[tokio::test]
    async fn new_validates_config() {
        let mut cfg = NatsSinkConfig::new("x");
        cfg.subject = " ".into();
        assert!(NatsSink::new(cfg).await.is_err());
    }

    #[tokio::test]
    async fn resolve_subject_fixed() {
        let sink = NatsSink::new(NatsSinkConfig::new("events.out"))
            .await
            .unwrap();
        let s = sink.resolve_subject(&json!({"id": 1})).unwrap();
        assert_eq!(s, "events.out");
    }

    #[tokio::test]
    async fn resolve_subject_from_field() {
        let mut cfg = NatsSinkConfig::new("events.out");
        cfg.subject_field = Some("topic".into());
        let sink = NatsSink::new(cfg).await.unwrap();
        let s = sink
            .resolve_subject(&json!({"topic": "orders.new", "id": 1}))
            .unwrap();
        assert_eq!(s, "orders.new");
    }

    #[tokio::test]
    async fn resolve_subject_missing_field_errors() {
        let mut cfg = NatsSinkConfig::new("events.out");
        cfg.subject_field = Some("topic".into());
        let sink = NatsSink::new(cfg).await.unwrap();
        let err = sink.resolve_subject(&json!({"id": 1})).unwrap_err();
        assert!(matches!(err, FaucetError::Sink(_)));
    }

    #[tokio::test]
    async fn resolve_subject_non_string_field_errors() {
        let mut cfg = NatsSinkConfig::new("events.out");
        cfg.subject_field = Some("topic".into());
        let sink = NatsSink::new(cfg).await.unwrap();
        let err = sink.resolve_subject(&json!({"topic": 42})).unwrap_err();
        assert!(matches!(err, FaucetError::Sink(_)));
    }

    #[tokio::test]
    async fn connector_name_and_uri() {
        let sink = NatsSink::new(NatsSinkConfig::new("events.out"))
            .await
            .unwrap();
        assert_eq!(sink.connector_name(), "nats");
        assert!(sink.dataset_uri().contains("subject=events.out"));
    }

    #[tokio::test]
    async fn write_batch_empty_is_noop_no_connect() {
        // No connect happens on an empty batch, so an unreachable server is fine.
        let mut cfg = NatsSinkConfig::new("events.out");
        cfg.connection.servers = vec!["nats://127.0.0.1:1".into()];
        let sink = NatsSink::new(cfg).await.unwrap();
        assert_eq!(sink.write_batch(&[]).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn write_batch_unreachable_errors_not_panics() {
        let mut cfg = NatsSinkConfig::new("events.out");
        cfg.connection.servers = vec!["nats://127.0.0.1:1".into()];
        let sink = NatsSink::new(cfg).await.unwrap();
        let err = sink.write_batch(&[json!({"id": 1})]).await.unwrap_err();
        assert!(matches!(err, FaucetError::Custom(_)));
    }

    type Ack = std::pin::Pin<
        Box<dyn std::future::Future<Output = (usize, Result<(), FaucetError>)> + Send>,
    >;

    fn ready(row: usize, ok: bool) -> Ack {
        Box::pin(async move {
            (
                row,
                if ok {
                    Ok(())
                } else {
                    Err(FaucetError::Sink("nack".into()))
                },
            )
        })
    }

    fn stalled(row: usize) -> Ack {
        Box::pin(async move {
            std::future::pending::<()>().await;
            (row, Ok(()))
        })
    }

    #[tokio::test]
    async fn an_observed_ack_survives_a_stalled_neighbour() {
        let mut acks = futures::stream::FuturesUnordered::new();
        acks.push(stalled(0));
        acks.push(ready(1, true));
        acks.push(ready(2, false));
        let mut outcomes = RowOutcomes::new();
        let timed_out = tokio::time::timeout(
            Duration::from_millis(100),
            drain_acks(&mut acks, &mut outcomes),
        )
        .await;
        assert!(timed_out.is_err(), "the stalled ack keeps the drain open");
        // The ready acks were decided as they arrived, in spite of the stall.
        assert!(matches!(outcomes.get(1), Some(Ok(()))));
        assert!(matches!(outcomes.get(2), Some(Err(_))));
        assert!(!outcomes.is_decided(0));
    }

    #[tokio::test]
    async fn all_stalled_rows_get_a_typed_timeout() {
        let mut acks = futures::stream::FuturesUnordered::new();
        for row in 0..3 {
            acks.push(stalled(row));
        }
        let mut outcomes = RowOutcomes::new();
        let _ = tokio::time::timeout(
            Duration::from_millis(50),
            drain_acks(&mut acks, &mut outcomes),
        )
        .await;
        outcomes.fail_undecided(
            0..3,
            &FaucetError::Timeout {
                operation: "nats publish".into(),
                after: Duration::from_secs(1),
            },
            "nats",
        );
        for row in outcomes.into_rows(3, "nats") {
            assert!(matches!(row, Err(FaucetError::Timeout { .. })), "{row:?}");
        }
    }

    #[tokio::test]
    async fn ready_acks_are_decided_without_waiting() {
        let mut acks = futures::stream::FuturesUnordered::new();
        acks.push(ready(0, true));
        acks.push(stalled(1));
        let mut outcomes = RowOutcomes::new();
        decide_ready_acks(&mut acks, &mut outcomes);
        assert!(matches!(outcomes.get(0), Some(Ok(()))));
        assert!(!outcomes.is_decided(1));
    }
}
