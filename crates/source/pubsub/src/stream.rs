//! The Pub/Sub `Source` implementation: streaming pull, per-message record
//! assembly, cumulative informational bookmark, ack **at durable page
//! boundaries**, and idle / max-messages termination.
//!
//! **SDK-touching module.** All `gcloud-pubsub` calls live here (client
//! construction is in `faucet-common-pubsub`), so a real-compile fixup for a
//! differing SDK version is localised to `pull_messages`, `ack_messages`,
//! `renew_deadlines`,
//! `subscribe`, and `check`.

use crate::config::PubsubSourceConfig;
use crate::convert::{MessageParts, record_with_policy, timestamp_millis};
use crate::state::{PubsubBookmark, state_key};
use faucet_core::CallExt as _;
use faucet_core::io::CallContext;
use faucet_core::lease::LeaseExtender;
use faucet_core::{FaucetError, Stream, StreamPage};
use gcloud_pubsub::client::Client;
use gcloud_pubsub::subscriber::ReceivedMessage;
use gcloud_pubsub::subscription::Subscription;
use serde_json::Value;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Google Cloud Pub/Sub source. See the crate README for semantics.
pub struct PubsubSource {
    config: PubsubSourceConfig,
    client: Client,
    /// Bookmark applied by the pipeline before streaming — informational only
    /// (Pub/Sub redelivers unacked messages; there is no client-side seek).
    start_bookmark: Mutex<Option<PubsubBookmark>>,
    /// Backend-call context (#880): pulls and the idle pause run through it.
    calls: faucet_core::CallSlot,
}

impl PubsubSource {
    /// Create a new Pub/Sub source. Validates the config and builds the client.
    pub async fn new(config: PubsubSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let client = faucet_common_pubsub::build_client(&config.connection).await?;
        Ok(Self {
            config,
            client,
            start_bookmark: Mutex::new(None),
            calls: faucet_core::CallSlot::new(CallContext::new().without_timeout()),
        })
    }

    fn subscription(&self) -> Subscription {
        self.client.subscription(&self.config.subscription)
    }
}

/// Pull up to `max` messages. Thin SDK shim.
async fn pull_messages(
    subscription: &Subscription,
    max: usize,
) -> Result<Vec<ReceivedMessage>, FaucetError> {
    match subscription.pull(max as i32, None).await {
        Ok(messages) => Ok(messages),
        // A long-poll parked on a quiet subscription past the client's RPC
        // deadline is an empty pull, not a failure.
        Err(e) if pull_timed_out(e.code() as i32) => Ok(Vec::new()),
        Err(e) => Err(FaucetError::Source(format!("pubsub: pull failed: {e}"))),
    }
}

/// gRPC `DEADLINE_EXCEEDED`.
fn pull_timed_out(code: i32) -> bool {
    code == 4
}

/// Return messages to the subscription for immediate redelivery (a pull
/// response the run will not process). Best-effort. Thin SDK shim.
async fn nack_messages(
    acks: &CallContext,
    subscription: &Subscription,
    messages: Vec<ReceivedMessage>,
) {
    let ids = messages.iter().map(|m| m.ack_id().to_string()).collect();
    modify_deadlines(acks, subscription, ids, 0, NACK_BATCH, "nack").await;
}

/// How many messages one pull asks for: never more than the run still needs,
/// so `max_messages` does not strand a pulled tail that is neither acked nor
/// nacked (#789 MSG-46). Pure.
pub(crate) fn pull_size(per_pull: usize, max_messages: Option<usize>, total: usize) -> usize {
    match max_messages {
        Some(max) => per_pull.min(max.saturating_sub(total)).max(1),
        None => per_pull,
    }
}

/// How long an idle-terminated run waits for a pull response already in
/// flight before cancelling it.
const LATE_PULL_GRACE: Duration = Duration::from_secs(2);

/// Ack ids per `Acknowledge` RPC — well under the request-size limit.
const ACK_BATCH: usize = 500;
/// Concurrent `ModifyAckDeadline` calls while renewing held messages.
const RENEW_CONCURRENCY: usize = 16;

/// Ack a batch of messages with one `Acknowledge` RPC per [`ACK_BATCH`] ids
/// (best-effort — a failed ack means redelivery, i.e. at-least-once, never data
/// loss). Thin SDK shim.
async fn ack_messages(
    acks: &CallContext,
    subscription: &Subscription,
    messages: &[ReceivedMessage],
) {
    for chunk in messages.chunks(ACK_BATCH) {
        let ids = chunk.iter().map(|m| m.ack_id().to_string()).collect();
        let acked = match subscription.ack(ids).within_ctx(acks, "ack").await {
            Ok(r) => r.map_err(|e| e.to_string()),
            Err(e) => Err(e.to_string()),
        };
        if let Err(e) = acked {
            tracing::warn!(error = %e, "pubsub: ack failed; messages will be redelivered");
        }
    }
}

/// When a pulled message is settled (R36).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Settle {
    /// With the page its record joins: acked once that page is durable.
    WithPage,
    /// With the pull that received it: it carries no record (an undecodable
    /// message under `on_decode_error: skip`), so nothing has to become
    /// durable first and a redelivery would only be skipped again.
    Now,
}

pub(crate) fn settle_class(record: &Option<Value>) -> Settle {
    if record.is_some() {
        Settle::WithPage
    } else {
        Settle::Now
    }
}

/// File one decoded message: a record's message waits with its page, a
/// skipped one is collected to be acked at the end of its pull. Without this
/// a stream of skipped messages holds (and keeps leasing) every one of them
/// until a later page or the end of the run.
fn route_message<T>(
    record: Option<Value>,
    message: T,
    buffer: &mut Vec<Value>,
    page_msgs: &mut Vec<T>,
    skipped: &mut Vec<T>,
) {
    match settle_class(&record) {
        Settle::WithPage => {
            buffer.extend(record);
            page_msgs.push(message);
        }
        Settle::Now => skipped.push(message),
    }
}

/// A held message's payload: all a lease, an ack and a renewal never read.
trait HeldPayload: Clone {
    fn payload(&mut self) -> (&mut Vec<u8>, &mut std::collections::HashMap<String, String>);
}

impl HeldPayload for ReceivedMessage {
    fn payload(&mut self) -> (&mut Vec<u8>, &mut std::collections::HashMap<String, String>) {
        (&mut self.message.data, &mut self.message.attributes)
    }
}

/// Drop a decoded message's data and attributes; it is kept only to be acked
/// and to have its lease renewed.
fn strip_payload<T: HeldPayload>(m: &mut T) {
    let (data, attributes) = m.payload();
    *data = Vec::new();
    *attributes = std::collections::HashMap::new();
}

/// A copy of `m` without its data and attributes, for the lease extender.
fn lease_handle<T: HeldPayload>(m: &mut T) -> T {
    let (data, attributes) = m.payload();
    let data = std::mem::take(data);
    let attributes = std::mem::take(attributes);
    let handle = m.clone();
    let (d, a) = m.payload();
    *d = data;
    *a = attributes;
    handle
}

/// Ack ids per `ModifyAckDeadline` request when nacking (the SDK's own chunk).
const NACK_BATCH: usize = 100;

/// Split `ack_ids` into requests of at most `size` ids. Pure.
pub(crate) fn id_chunks(ack_ids: &[String], size: usize) -> Vec<Vec<String>> {
    ack_ids
        .chunks(size.max(1))
        .map(<[String]>::to_vec)
        .collect()
}

/// Change the ack deadline of `ack_ids` with one `ModifyAckDeadline` request
/// per chunk (renewal: [`ACK_BATCH`] ids, nack: [`NACK_BATCH`], deadline 0),
/// chunks bounded by [`RENEW_CONCURRENCY`]. A chunk the service rejects as a
/// whole (one expired id poisons the request) falls back to one request per id
/// so a dead id never stops the others being renewed. Best-effort.
async fn modify_deadlines(
    acks: &CallContext,
    subscription: &Subscription,
    ack_ids: Vec<String>,
    secs: i32,
    chunk: usize,
    op: &'static str,
) {
    use futures::StreamExt;
    use gcloud_googleapis::pubsub::v1::ModifyAckDeadlineRequest;
    let client = subscription.get_client();
    let name = subscription.fully_qualified_name().to_string();
    let send = |ids: Vec<String>| {
        let client = client.clone();
        let req = ModifyAckDeadlineRequest {
            subscription: name.clone(),
            ack_deadline_seconds: secs,
            ack_ids: ids,
        };
        async move {
            match (async { client.modify_ack_deadline(req, None).await })
                .within_ctx(acks, op)
                .await
            {
                Ok(r) => r.map(|_| ()).map_err(|e| (e.code() as i32, e.to_string())),
                Err(e) => Err((0, e.to_string())),
            }
        }
    };
    futures::stream::iter(id_chunks(&ack_ids, chunk))
        .map(|ids| {
            let send = &send;
            async move {
                let Err((code, text)) = send(ids.clone()).await else {
                    return;
                };
                // gRPC INVALID_ARGUMENT: retry each id alone.
                if code == 3 && ids.len() > 1 {
                    for id in ids {
                        if let Err((_, e)) = send(vec![id]).await {
                            tracing::warn!(error = %e, op, "pubsub: ack deadline change failed");
                        }
                    }
                } else {
                    tracing::warn!(error = %text, op, "pubsub: ack deadline change failed");
                }
            }
        })
        .buffer_unordered(RENEW_CONCURRENCY)
        .collect::<Vec<()>>()
        .await;
}

/// Renew the ack deadline of every held message. Best-effort.
async fn renew_deadlines(
    acks: CallContext,
    subscription: Subscription,
    ack_ids: Vec<String>,
    secs: i32,
) {
    modify_deadlines(&acks, &subscription, ack_ids, secs, ACK_BATCH, "renew").await;
}

/// The context acks, nacks and lease renewals run in: the run's recorder and
/// a bounded attempt, but never its cancel token — an ack is how a page the
/// pipeline already made durable leaves the subscription.
fn ack_context(calls: &CallContext) -> CallContext {
    let ctx = CallContext::new().without_retry();
    match calls.recorder() {
        Some(r) => ctx.with_recorder(r.clone()),
        None => ctx,
    }
}

/// How often held messages are renewed: every 5 s, or every third of the
/// window when that is shorter. Pure.
pub(crate) fn renew_every(extension_secs: u32) -> Duration {
    Duration::from_secs(u64::from((extension_secs / 3).clamp(1, 5)))
}

impl PubsubSource {
    /// Epoch-millis publish time of a received message, if the server set it.
    fn publish_millis(m: &ReceivedMessage) -> Option<i64> {
        m.message
            .publish_time
            .as_ref()
            .map(|t| timestamp_millis(t.seconds, t.nanos))
    }
}

#[faucet_core::async_trait]
impl faucet_core::Source for PubsubSource {
    async fn fetch_with_context(
        &self,
        context: &std::collections::HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        use futures::StreamExt;
        let mut pages = self.stream_pages(context, self.config.batch_size);
        let mut all = Vec::new();
        while let Some(page) = pages.next().await {
            all.extend(page?.records);
        }
        Ok(all)
    }

    fn stream_pages<'a>(
        &'a self,
        _context: &'a std::collections::HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        let chunk = if self.config.batch_size == 0 {
            usize::MAX
        } else {
            self.config.batch_size
        };
        let idle = self.config.idle_termination_secs.map(Duration::from_secs);
        let max_messages = self.config.max_messages;
        let per_pull = self.config.max_messages_per_pull;
        let format = self.config.value_format;
        let attributes_key = self.config.attributes_key.clone();
        let on_decode_error = self.config.on_decode_error;
        let extension = self.config.ack_deadline_extension_secs;

        Box::pin(async_stream::try_stream! {
            let subscription = self.subscription();
            let calls = self.calls.get();
            let acks = ack_context(&calls);
            let lease = (extension > 0).then(|| {
                let acks = acks.clone();
                let renew_sub = subscription.clone();
                LeaseExtender::spawn(renew_every(extension), move |held: Vec<String>| {
                    renew_deadlines(acks.clone(), renew_sub.clone(), held, extension as i32)
                })
            });
            let hold = |page: &[ReceivedMessage], yielded: &[ReceivedMessage]| {
                if let Some(l) = &lease {
                    l.hold(
                        page.iter()
                            .chain(yielded)
                            .map(|m| m.ack_id().to_string())
                            .collect(),
                    );
                }
            };

            let mut cumulative = self
                .start_bookmark
                .lock()
                .expect("bookmark mutex poisoned")
                .clone()
                .unwrap_or_default();

            // Messages of pages yielded since the last ack. Acked at the top of
            // the next iteration — by then the pipeline has written each page to
            // the sink and persisted its bookmark, so acking is safe (a crash
            // before the ack redelivers, i.e. at-least-once).
            let mut pending: Vec<ReceivedMessage> = Vec::new();
            let mut buffer: Vec<Value> = Vec::new();
            let mut page_msgs: Vec<ReceivedMessage> = Vec::new();
            let mut total = 0usize;
            let mut last_activity = Instant::now();

            'consume: loop {
                if !pending.is_empty() {
                    ack_messages(&acks, &subscription, &pending).await;
                    pending.clear();
                    hold(&page_msgs, &pending);
                }

                let want = pull_size(per_pull, max_messages, total);
                // The pull runs as its own task so an idle timeout does not
                // drop a response the server already leased: the late
                // messages are nacked for prompt redelivery instead of
                // waiting out their ack deadline (#789 MSG-82). Every RPC is
                // bounded by the client's deadline (#789 MSG-60).
                let pull_sub = self.subscription();
                let mut pull = tokio::spawn(async move { pull_messages(&pull_sub, want).await });
                let waited = match idle {
                    Some(window) => match tokio::time::timeout(
                        window,
                        (&mut pull).within_ctx(&calls, "pull"),
                    )
                    .await
                    {
                        Ok(waited) => waited,
                        Err(_) => {
                            tracing::info!(
                                subscription = %self.config.subscription,
                                idle_secs = window.as_secs(),
                                "pubsub: idle termination reached"
                            );
                            // A response already on its way is nacked; a pull
                            // still parked server-side is cancelled, which
                            // leases nothing.
                            match tokio::time::timeout(LATE_PULL_GRACE, &mut pull).await {
                                Ok(Ok(Ok(late))) if !late.is_empty() => {
                                    nack_messages(&acks, &subscription, late).await
                                }
                                Ok(_) => {}
                                Err(_) => pull.abort(),
                            }
                            break 'consume;
                        }
                    },
                    None => (&mut pull).within_ctx(&calls, "pull").await,
                };
                let joined = waited.inspect_err(|_| pull.abort())?;
                let messages = joined
                    .map_err(|e| FaucetError::Source(format!("pubsub: pull task failed: {e}")))??;

                if messages.is_empty() {
                    if let Some(window) = idle
                        && last_activity.elapsed() >= window
                    {
                        tracing::info!(
                            subscription = %self.config.subscription,
                            idle_secs = window.as_secs(),
                            "pubsub: idle termination reached"
                        );
                        break 'consume;
                    }
                    // No idle window (max-messages only) and no messages: yield
                    // to the scheduler briefly to avoid a hot spin.
                    calls.wait(Duration::from_millis(200)).await?;
                    continue;
                }
                last_activity = Instant::now();
                let mut messages = messages;
                if lease.is_some() {
                    let mut pulled: Vec<ReceivedMessage> =
                        messages.iter_mut().map(lease_handle).collect();
                    pulled.extend(page_msgs.iter().cloned());
                    hold(&pulled, &pending);
                }

                let mut skipped: Vec<ReceivedMessage> = Vec::new();
                let mut messages = messages.into_iter();
                while let Some(mut m) = messages.next() {
                    let record = record_with_policy(
                        &MessageParts {
                            data: &m.message.data,
                            attributes: &m.message.attributes,
                            message_id: &m.message.message_id,
                            ordering_key: &m.message.ordering_key,
                            publish_time_millis: Self::publish_millis(&m),
                        },
                        format,
                        &attributes_key,
                        on_decode_error,
                    )?;
                    cumulative.advance(&m.message.message_id);
                    strip_payload(&mut m);
                    route_message(record, m, &mut buffer, &mut page_msgs, &mut skipped);
                    total += 1;

                    if buffer.len() >= chunk {
                        let records = std::mem::take(&mut buffer);
                        pending.append(&mut page_msgs);
                        yield StreamPage {
                            records,
                            bookmark: Some(cumulative.to_value()),
                        };
                    }

                    if let Some(max) = max_messages
                        && total >= max
                    {
                        tracing::info!(
                            subscription = %self.config.subscription,
                            max,
                            "pubsub: max_messages reached"
                        );
                        // Defensive: a server returning more than requested.
                        let rest: Vec<ReceivedMessage> = messages.collect();
                        if !rest.is_empty() {
                            nack_messages(&acks, &subscription, rest).await;
                        }
                        if !skipped.is_empty() {
                            ack_messages(&acks, &subscription, &skipped).await;
                            skipped.clear();
                        }
                        break 'consume;
                    }
                }
                // Skipped messages carry no record: ack them with the pull
                // that received them and stop holding their leases.
                if !skipped.is_empty() {
                    ack_messages(&acks, &subscription, &skipped).await;
                    skipped.clear();
                    hold(&page_msgs, &pending);
                }
            }

            // Flush any buffered-but-un-yielded records as a final page.
            if !buffer.is_empty() {
                let records = std::mem::take(&mut buffer);
                pending.append(&mut page_msgs);
                yield StreamPage {
                    records,
                    bookmark: Some(cumulative.to_value()),
                };
            }
            pending.append(&mut page_msgs);

            // Every remaining page has now resumed past its `yield`, so it is
            // durable — ack it before returning.
            if !pending.is_empty() {
                ack_messages(&acks, &subscription, &pending).await;
            }
            drop(lease);

            tracing::info!(
                subscription = %self.config.subscription,
                records = total,
                "pubsub source stream complete"
            );
        })
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(PubsubSourceConfig))
            .expect("schema serialization")
    }

    fn state_key(&self) -> Option<String> {
        Some(state_key(&self.config.subscription))
    }

    async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
        *self.start_bookmark.lock().expect("bookmark mutex poisoned") =
            Some(PubsubBookmark::from_value(&bookmark));
        Ok(())
    }

    fn consumes_destructively(&self) -> bool {
        true
    }

    fn connector_name(&self) -> &'static str {
        "pubsub"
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

    fn dataset_uri(&self) -> String {
        format!(
            "pubsub://{}/subscriptions/{}",
            self.config
                .connection
                .project_id
                .as_deref()
                .unwrap_or("default"),
            self.config.subscription
        )
    }

    /// Side-effect-free probe: confirm the subscription exists (no messages
    /// consumed). The default first-page probe could block for the full idle
    /// window on a quiet subscription.
    async fn check(
        &self,
        ctx: &faucet_core::CheckContext,
    ) -> Result<faucet_core::CheckReport, FaucetError> {
        use faucet_core::{CheckReport, Probe};
        let start = std::time::Instant::now();
        let subscription = self.subscription();
        let fut = subscription.exists(None).within(&self.calls, "exists");
        let probe = match tokio::time::timeout(ctx.timeout, fut).await {
            Err(_) => Probe::fail("subscription_exists", start.elapsed(), "timed out"),
            Ok(Err(e)) => Probe::fail("subscription_exists", start.elapsed(), e.to_string()),
            Ok(Ok(r)) => match r {
                Ok(true) => Probe::pass("subscription_exists", start.elapsed()),
                Ok(false) => Probe::fail(
                    "subscription_exists",
                    start.elapsed(),
                    format!("subscription '{}' does not exist", self.config.subscription),
                ),
                Err(e) => Probe::fail("subscription_exists", start.elapsed(), e.to_string()),
            },
        };
        Ok(CheckReport::single(probe))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug, PartialEq)]
    struct Held {
        ack_id: String,
        data: Vec<u8>,
        attributes: std::collections::HashMap<String, String>,
    }

    impl HeldPayload for Held {
        fn payload(&mut self) -> (&mut Vec<u8>, &mut std::collections::HashMap<String, String>) {
            (&mut self.data, &mut self.attributes)
        }
    }

    fn held() -> Held {
        Held {
            ack_id: "a-1".into(),
            data: b"payload".to_vec(),
            attributes: [("k".to_string(), "v".to_string())].into_iter().collect(),
        }
    }

    #[test]
    fn lease_handle_leaves_the_message_whole_and_copies_no_payload() {
        let mut m = held();
        let handle = lease_handle(&mut m);
        assert_eq!(m, held());
        assert_eq!(handle.ack_id, "a-1");
        assert!(handle.data.is_empty());
        assert!(handle.attributes.is_empty());
    }

    #[test]
    fn a_skipped_message_is_acked_with_its_pull_and_a_record_waits_for_its_page() {
        use crate::config::{OnDecodeError, ValueFormat};
        use crate::convert::{MessageParts, record_with_policy};
        let no_attributes = std::collections::HashMap::new();
        let parts = |data: &'static [u8]| MessageParts {
            data,
            attributes: &no_attributes,
            message_id: "id",
            ordering_key: "",
            publish_time_millis: None,
        };
        let mut buffer = Vec::new();
        let mut page_msgs = Vec::new();
        let mut skipped = Vec::new();
        for (i, data) in [&b"{\"a\":1}"[..], b"not json", b"{\"a\":2}", b"also bad"]
            .into_iter()
            .enumerate()
        {
            let record = record_with_policy(
                &parts(data),
                ValueFormat::Json,
                "__attributes",
                OnDecodeError::Skip,
            )
            .unwrap();
            route_message(record, i, &mut buffer, &mut page_msgs, &mut skipped);
        }
        assert_eq!(buffer.len(), 2);
        assert_eq!(
            page_msgs,
            vec![0, 2],
            "valid records are held for their page"
        );
        assert_eq!(skipped, vec![1, 3], "skipped messages are acked now");
        assert_eq!(settle_class(&None), Settle::Now);
        assert_eq!(settle_class(&Some(Value::Null)), Settle::WithPage);
    }

    #[test]
    fn renewals_and_nacks_are_chunked_not_sent_per_message() {
        let ids: Vec<String> = (0..1200).map(|i| format!("a{i}")).collect();
        let renew = id_chunks(&ids, ACK_BATCH);
        assert_eq!(renew.len(), 3, "1,200 ids renew in 3 requests, not 1,200");
        assert_eq!(
            renew.iter().map(Vec::len).collect::<Vec<_>>(),
            [500, 500, 200]
        );
        assert_eq!(id_chunks(&ids, NACK_BATCH).len(), 12);
        assert!(id_chunks(&[], ACK_BATCH).is_empty());
        assert_eq!(
            id_chunks(&ids[..2], 0).len(),
            2,
            "a zero size is clamped to 1"
        );
    }

    #[test]
    fn strip_payload_keeps_the_ack_id() {
        let mut m = held();
        strip_payload(&mut m);
        assert_eq!(m.ack_id, "a-1");
        assert!(m.data.is_empty() && m.data.capacity() == 0);
        assert!(m.attributes.is_empty());
    }

    #[test]
    fn only_deadline_exceeded_is_an_empty_pull() {
        assert!(pull_timed_out(4));
        assert!(!pull_timed_out(14));
        assert!(!pull_timed_out(0));
    }

    // Constructing a live client needs the emulator or real GCP, so the
    // network-bound trait methods are exercised by `tests/integration.rs`
    // (emulator-gated). Here we cover the offline, pure-ish surface.

    #[test]
    fn pulls_never_exceed_what_the_run_still_needs() {
        assert_eq!(pull_size(1000, None, 50), 1000);
        assert_eq!(pull_size(1000, Some(30), 25), 5);
        assert_eq!(pull_size(10, Some(30), 0), 10);
        assert_eq!(pull_size(10, Some(30), 30), 1);
    }

    #[test]
    fn state_key_and_dataset_uri_helpers() {
        // dataset_uri/state_key are built from config strings only.
        assert_eq!(state_key("orders-sub"), "pubsub:orders-sub");
    }

    #[test]
    fn config_schema_exposes_fields() {
        let schema = serde_json::to_value(faucet_core::schema_for!(PubsubSourceConfig)).unwrap();
        assert!(schema["properties"]["subscription"].is_object());
        assert!(schema["properties"]["value_format"].is_object());
    }

    #[tokio::test]
    async fn new_rejects_config_without_termination() {
        // Validation runs before any client build, so this fails offline with a
        // config error (never a network error).
        // `PubsubSource` holds a non-`Debug` SDK subscription, so `unwrap_err`
        // (which needs the `Ok` type to be `Debug`) is unavailable — match.
        let err = match PubsubSource::new(PubsubSourceConfig::new("orders-sub")).await {
            Ok(_) => panic!("expected a termination-config error"),
            Err(e) => e,
        };
        assert!(err.to_string().contains("idle_termination_secs"), "{err}");
    }

    #[test]
    fn renewal_runs_every_five_seconds_or_a_third_of_a_short_window() {
        assert_eq!(renew_every(60), Duration::from_secs(5));
        assert_eq!(renew_every(12), Duration::from_secs(4));
        assert_eq!(renew_every(10), Duration::from_secs(3));
        assert_eq!(renew_every(600), Duration::from_secs(5));
    }
}
