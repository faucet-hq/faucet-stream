//! `NatsSource` — the NATS consumer implementation (the one module that does I/O).
//!
//! Two modes, selected by config:
//! - **Core NATS** — `client.subscribe(subject)` (optionally a queue group).
//!   Fire-and-forget (at-most-once) delivery: no bookmark, not resumable.
//! - **JetStream** — pull from a durable consumer bound to an existing stream.
//!   Each page's messages are acked *after* the page is yielded (i.e. after the
//!   pipeline has written the previous page to the sink), giving at-least-once
//!   delivery without claiming exactly-once.
//!
//! Both drain until `max_messages` or `idle_timeout_secs` fires, buffering up to
//! `batch_size` records per [`StreamPage`] so memory stays bounded.

use crate::config::{NatsSourceConfig, NatsValueFormat};
use async_trait::async_trait;
use faucet_core::lease::LeaseExtender;
use faucet_core::{FaucetError, Source, Stream, StreamPage};
use futures::StreamExt;
use serde_json::Value;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::OnceCell;

/// JetStream messages a buffered read holds un-acked until the whole read has
/// succeeded (#1168 R216).
type Deferred = Arc<Mutex<Vec<async_nats::jetstream::Message>>>;

/// A source that drains messages from a NATS subject (or a JetStream durable
/// consumer) and emits each payload as a JSON record.
///
/// The client is built lazily on the first fetch/stream (see
/// [`NatsSource::new`]), so an unreachable server fails on the first poll rather
/// than at construction time.
pub struct NatsSource {
    config: NatsSourceConfig,
    client: OnceCell<async_nats::Client>,
    /// Backend-call context (#880): the run's deadline, cancel token and
    /// round-trip recorder.
    calls: faucet_core::CallSlot,
}

impl NatsSource {
    /// Create a new NATS source. Validates the config but does **not** connect —
    /// the client is built lazily on the first fetch/stream.
    pub async fn new(config: NatsSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        Ok(Self {
            config,
            client: OnceCell::new(),
            calls: faucet_core::CallSlot::new(faucet_core::CallContext::new().without_timeout()),
        })
    }

    /// Lazily build (once) and return the shared NATS client.
    async fn client(&self) -> Result<async_nats::Client, FaucetError> {
        self.client
            .get_or_try_init(|| {
                self.calls.call_once(
                    "connect",
                    faucet_common_nats::connect(&self.config.connection),
                )
            })
            .await
            .cloned()
    }
}

/// Decode a raw NATS payload per `format`. Never lossy: a payload the format
/// cannot represent is an error naming the subject (#789 MSG-39).
/// [`payload_to_value`] under the configured decode-error policy: `None`
/// when a payload that cannot be decoded is skipped.
fn decode_payload(
    payload: &[u8],
    format: NatsValueFormat,
    subject: &str,
    on_error: crate::config::NatsOnDecodeError,
) -> Result<Option<Value>, FaucetError> {
    match payload_to_value(payload, format, subject) {
        Ok(v) => Ok(Some(v)),
        Err(e) if on_error == crate::config::NatsOnDecodeError::Skip => {
            tracing::warn!(subject = %subject, error = %e, "nats source: skipping a payload that cannot be decoded");
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

fn payload_to_value(
    payload: &[u8],
    format: NatsValueFormat,
    subject: &str,
) -> Result<Value, FaucetError> {
    let not_utf8 = |e: std::str::Utf8Error| {
        FaucetError::Source(format!(
            "nats: a message on '{subject}' is not valid UTF-8 ({e}); set `value_format: bytes` \
             to receive binary payloads base64-encoded"
        ))
    };
    match format {
        NatsValueFormat::Auto => match faucet_core::fidelity::from_slice(payload) {
            Ok(v) => Ok(v),
            Err(_) => std::str::from_utf8(payload)
                .map(|s| Value::String(s.to_string()))
                .map_err(not_utf8),
        },
        NatsValueFormat::Json => faucet_core::fidelity::from_slice(payload).map_err(|e| {
            FaucetError::Source(format!(
                "nats: a message on '{subject}' is not valid JSON: {e}"
            ))
        }),
        NatsValueFormat::String => std::str::from_utf8(payload)
            .map(|s| Value::String(s.to_string()))
            .map_err(not_utf8),
        NatsValueFormat::Bytes => {
            use base64::Engine as _;
            Ok(Value::String(
                base64::engine::general_purpose::STANDARD.encode(payload),
            ))
        }
    }
}

/// The per-message poll outcome fed to the shared drain loop.
enum Polled {
    /// A decoded record (JetStream carries the message for a deferred ack).
    Record(Value),
    /// The underlying subscription/stream closed.
    Closed,
    /// The poll budget elapsed with no message.
    Idle,
    /// A message was received and dropped under `on_decode_error: skip`.
    Skipped,
}

#[async_trait]
impl Source for NatsSource {
    fn set_call_context(&self, ctx: faucet_core::CallContext) {
        self.calls.install(ctx);
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.calls.install_recorder(recorder);
    }

    /// A buffered read. It reuses the streaming path (one drain
    /// implementation) but defers settlement: a JetStream message is acked only
    /// once every page was collected, so a later page error returns the error
    /// with nothing acked (redelivery), never the earlier pages' loss. When the
    /// consumer's `max_ack_pending` stops delivery before the read is provably
    /// complete the read fails with a typed error instead of ending silently
    /// short (#1168 R216).
    async fn fetch_with_context(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let _ = context;
        let deferred: Option<Deferred> = self.config.is_jetstream().then(Deferred::default);
        let mut pages = self.pages(deferred.clone());
        let mut out = Vec::new();
        while let Some(page) = pages.next().await {
            out.extend(page?.records);
        }
        drop(pages);
        if let Some(deferred) = deferred {
            let messages = std::mem::take(&mut *deferred.lock().unwrap_or_else(|p| p.into_inner()));
            let client = self.client().await?;
            finish_settlement(settle_all(&client, messages).await)?;
        }
        Ok(out)
    }

    /// Probe without consuming: connect (and flush) and, for JetStream, read
    /// the stream and consumer info. Core NATS has no side-effect-free read
    /// probe, so no subscription is ever opened (a queue-group subscription
    /// would steal deliveries; a pull consumes delivery attempts and
    /// `on_decode_error: skip` terminates an undecodable message) (#1168 R213).
    async fn check(
        &self,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};
        let started = Instant::now();
        let connected = tokio::time::timeout(ctx.timeout, async {
            let client = self.client().await?;
            client
                .flush()
                .await
                .map_err(|e| FaucetError::Source(format!("nats flush: {e}")))?;
            Ok::<_, FaucetError>(client)
        })
        .await;
        let client = match connected {
            Ok(Ok(client)) => client,
            Ok(Err(e)) => {
                return Ok(CheckReport::single(Probe::fail(
                    "connect",
                    started.elapsed(),
                    e.to_string(),
                )));
            }
            Err(_) => {
                return Ok(CheckReport::single(Probe::fail(
                    "connect",
                    started.elapsed(),
                    "timed out connecting to the NATS server",
                )));
            }
        };
        let mut report = CheckReport::single(Probe::pass("connect", started.elapsed()));
        if !self.config.is_jetstream() {
            report.probes.push(Probe::skip(
                "subscribe",
                "core NATS has no side-effect-free read probe; no subscription is opened",
            ));
            return Ok(report);
        }
        let stream_name = self.config.jetstream_stream.as_deref().unwrap_or_default();
        let consumer_name = self
            .config
            .jetstream_consumer
            .as_deref()
            .unwrap_or_default();
        let js = async_nats::jetstream::new(client);
        let at = Instant::now();
        let stream = tokio::time::timeout(ctx.timeout, js.get_stream(stream_name)).await;
        let stream = match stream {
            Ok(Ok(stream)) => {
                report.probes.push(Probe::pass("stream", at.elapsed()));
                stream
            }
            Ok(Err(e)) => {
                report.probes.push(Probe::fail(
                    "stream",
                    at.elapsed(),
                    format!("get_stream '{stream_name}': {e}"),
                ));
                return Ok(report);
            }
            Err(_) => {
                report
                    .probes
                    .push(Probe::fail("stream", at.elapsed(), "timed out"));
                return Ok(report);
            }
        };
        let at = Instant::now();
        let consumer: Result<async_nats::jetstream::consumer::PullConsumer, _> =
            match tokio::time::timeout(ctx.timeout, stream.get_consumer(consumer_name)).await {
                Ok(c) => c.map_err(|e| e.to_string()),
                Err(_) => Err("timed out".to_string()),
            };
        match consumer {
            Ok(consumer) => {
                let policy = check_ack_policy(&consumer.cached_info().config);
                report.probes.push(match policy {
                    Ok(()) => Probe::pass("consumer", at.elapsed()),
                    Err(e) => Probe::fail("consumer", at.elapsed(), e.to_string()),
                });
            }
            Err(e) => report.probes.push(Probe::fail(
                "consumer",
                at.elapsed(),
                format!("get_consumer '{consumer_name}': {e}"),
            )),
        }
        Ok(report)
    }

    /// Stream messages page-by-page. The trait-level `batch_size` argument is
    /// ignored in favour of the config field (the user-facing knob).
    ///
    /// No page carries a bookmark: core NATS is fire-and-forget and the
    /// JetStream path acks rather than persisting a resumable position, so this
    /// source is not resumable / exactly-once (the defaults hold).
    fn stream_pages<'a>(
        &'a self,
        _context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        self.pages(None)
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(NatsSourceConfig)).unwrap_or(Value::Null)
    }

    fn consumes_destructively(&self) -> bool {
        self.config.consumes_destructively()
    }

    fn connector_name(&self) -> &'static str {
        "nats"
    }

    fn dataset_uri(&self) -> String {
        faucet_common_nats::dataset_uri(&self.config.connection.servers, &self.config.subject)
    }
}

impl NatsSource {
    /// The drain loop behind both the streaming and the buffered read.
    /// `defer = None` acks each page after it is written (the streaming
    /// contract); `defer = Some(..)` holds every page's messages un-acked and
    /// hands them over when the stream ends cleanly.
    fn pages<'a>(
        &'a self,
        defer: Option<Deferred>,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        let batch_size = self.config.batch_size;
        let page_chunk = if batch_size == 0 {
            usize::MAX
        } else {
            batch_size
        };
        let cap = if batch_size == 0 { 1024 } else { batch_size };
        let max_messages = self.config.max_messages.unwrap_or(usize::MAX);
        let idle = self.config.idle_timeout_secs.map(Duration::from_secs);
        let format = self.config.value_format;
        let poll_fallback = Duration::from_millis(500);

        let with_meta = self.config.include_metadata;
        let on_decode_error = self.config.on_decode_error;

        Box::pin(async_stream::try_stream! {
            let client = self.client().await?;
            let calls = self.calls.get();
            // A read of an already-requested batch is not a round trip of its own.
            let steps = calls.clone().with_roundtrip_metering(false);

            if self.config.is_jetstream() {
                // ── JetStream pull-consumer mode ────────────────────────────
                let stream_name = self
                    .config
                    .jetstream_stream
                    .as_deref()
                    .expect("validated: jetstream_stream is Some in JetStream mode");
                let consumer_name = self
                    .config
                    .jetstream_consumer
                    .as_deref()
                    .expect("validated: jetstream_consumer is Some in JetStream mode");

                let js = async_nats::jetstream::new(client.clone());
                let js_stream = calls
                    .call_once("query", async {
                        js.get_stream(stream_name).await.map_err(|e| {
                            FaucetError::Source(format!("nats jetstream get_stream '{stream_name}': {e}"))
                        })
                    })
                    .await?;
                let mut consumer: async_nats::jetstream::consumer::PullConsumer = calls
                    .call_once("query", async {
                        js_stream.get_consumer(consumer_name).await.map_err(|e| {
                            FaucetError::Source(format!(
                                "nats jetstream get_consumer '{consumer_name}': {e}"
                            ))
                        })
                    })
                    .await?;
                // Acks happen only after a page is written, which needs an
                // explicit-ack consumer: under `none` a message settles on
                // delivery and under `all` one ack settles earlier deliveries,
                // other workers' included (#1168 R212).
                check_ack_policy(&consumer.cached_info().config)?;
                let max_ack_pending = consumer.cached_info().config.max_ack_pending;
                // Acks happen only after a page is written, so a page larger
                // than the consumer's `max_ack_pending` would stall: the server
                // stops delivering and later redelivers (#789 MSG-47).
                let page_cap = page_capacity(page_chunk, consumer.cached_info().config.max_ack_pending);

                let mut buffer: Vec<Value> = Vec::with_capacity(cap);
                // Messages for the page currently being buffered, acked after
                // the page is yielded (i.e. once the pipeline has written it).
                let mut page_msgs: Vec<async_nats::jetstream::Message> = Vec::with_capacity(cap);
                let mut to_ack: Vec<async_nats::jetstream::Message> = Vec::new();
                // A buffered read keeps its collected pages here, un-acked.
                let mut kept: Vec<async_nats::jetstream::Message> = Vec::new();
                let mut total = 0usize;
                let mut last_at = Instant::now();
                let progress = self.config.progress_interval_secs;
                let lease = (progress > 0).then(|| {
                    LeaseExtender::spawn(Duration::from_secs(progress), mark_in_progress)
                });
                loop {
                    if !to_ack.is_empty() {
                        // Pages are acked in arrival order, so the acked page
                        // is the prefix of the held set.
                        let acked = to_ack.len();
                        ack_page(&calls, &client, std::mem::take(&mut to_ack)).await;
                        if let Some(l) = &lease {
                            l.update(|v| {
                                v.drain(..acked.min(v.len()));
                            });
                        }
                    }
                    // The pull window is capped at the poll interval so an empty
                    // window is noticed, and a partial page flushed, at least
                    // that often (#1168 R214).

                    // Pull exactly what the page and the run still need — never
                    // a prefetch past `max_messages` that would sit leased,
                    // unacked, until `ack_wait` (#789 MSG-45).
                    let want = pull_size(page_cap, buffer.len(), max_messages, total);
                    let (budget, deadline) = poll_budget(idle, last_at, poll_fallback);
                    let expiry = pull_expiry(budget, poll_fallback);
                    let mut batch = Box::pin(
                        calls
                            .call_once("pull", async {
                                consumer
                                    .batch()
                                    .max_messages(want)
                                    .expires(expiry)
                                    .messages()
                                    .await
                                    .map_err(|e| FaucetError::Source(format!("nats jetstream pull: {e}")))
                            })
                            .await?,
                    );
                    let mut got = 0usize;
                    while let Some(item) = steps.call_once("pull", async { Ok(batch.next().await) }).await? {
                        let msg = item.map_err(|e| FaucetError::Source(format!("nats jetstream recv: {e}")))?;
                        let Some(mut record) = decode_payload(&msg.payload, format, &msg.subject, on_decode_error)? else {
                            if let Err(e) = msg.ack_with(async_nats::jetstream::AckKind::Term).await {
                                tracing::warn!(error = %e, "nats source: terminating an undecodable message failed (it may be redelivered)");
                            }
                            continue;
                        };
                        if with_meta {
                            let seq = msg.info().ok().map(|i| i.stream_sequence);
                            record = with_metadata(record, &msg.subject, seq, message_id(msg.headers.as_ref()));
                        }
                        if let Some(l) = &lease {
                            l.push(msg.clone());
                        }
                        page_msgs.push(msg);
                        buffer.push(record);
                        total += 1;
                        got += 1;
                    }
                    if got > 0 {
                        last_at = Instant::now();
                    }
                    let mut stop = total >= max_messages || (got == 0 && idle_expired(deadline));

                    // A buffered read holds every message un-acked; at the
                    // consumer's `max_ack_pending` the server stops delivering,
                    // which is indistinguishable from "queue complete" unless
                    // the consumer reports nothing left to deliver.
                    // `max_ack_pending` is per consumer, so another worker holding
                    // part of it stalls delivery below this reader's own cap: the
                    // end of a buffered read by idle expiry asks the consumer
                    // too, and a read that ends with messages still pending
                    // fails rather than end short.
                    if got == 0
                        && defer.is_some()
                        && total < max_messages
                        && (cap_reached(page_msgs.len() + kept.len(), max_ack_pending)
                            || idle_expired(deadline))
                    {
                        let info = calls
                            .call_once("query", async {
                                consumer.info().await.map(|i| i.num_pending).map_err(|e| {
                                    FaucetError::Source(format!("nats jetstream consumer info: {e}"))
                                })
                            })
                            .await?;
                        buffered_end(info, max_ack_pending)?;
                        stop = true;
                    }

                    if !buffer.is_empty()
                        && (buffer.len() >= page_cap || (flush_partial(got, buffer.len()) && !stop))
                    {
                        let records = std::mem::replace(&mut buffer, Vec::with_capacity(cap));
                        if defer.is_some() {
                            kept.append(&mut page_msgs);
                        } else {
                            to_ack = std::mem::take(&mut page_msgs);
                        }
                        // The bookmark makes the pipeline flush the sink before
                        // it resumes us — and resuming is when this page is acked.
                        yield StreamPage {
                            records,
                            bookmark: Some(page_bookmark(stream_name, consumer_name, total)),
                        };
                        // The idle window restarts when the pipeline resumes us,
                        // not when the last message arrived: a slow sink must not
                        // eat it (#1168 R217).
                        last_at = Instant::now();
                    }

                    if stop {
                        break;
                    }
                }

                // Flush any acks pending from the last full page, then the
                // trailing partial page (and its acks).
                ack_page(&calls, &client, std::mem::take(&mut to_ack)).await;
                if !buffer.is_empty() {
                    yield StreamPage {
                        records: buffer,
                        bookmark: Some(page_bookmark(stream_name, consumer_name, total)),
                    };
                    if defer.is_some() {
                        kept.append(&mut page_msgs);
                    } else {
                        ack_page(&calls, &client, std::mem::take(&mut page_msgs)).await;
                    }
                }
                if let Some(deferred) = &defer {
                    deferred.lock().unwrap_or_else(|p| p.into_inner()).append(&mut kept);
                }
                drop(lease);
                tracing::info!(messages = total, "nats source: jetstream stream complete");
            } else {
                // ── Core NATS subscription mode ─────────────────────────────
                let subscribed = calls
                    .call_once("subscribe", async {
                        match &self.config.queue_group {
                            Some(group) => client
                                .queue_subscribe(self.config.subject.clone(), group.clone())
                                .await
                                .map_err(|e| FaucetError::Source(format!("nats queue_subscribe '{}': {e}", self.config.subject))),
                            None => client
                                .subscribe(self.config.subject.clone())
                                .await
                                .map_err(|e| FaucetError::Source(format!("nats subscribe '{}': {e}", self.config.subject))),
                        }
                    })
                    .await?;
                let mut sub: Pin<Box<async_nats::Subscriber>> = Box::pin(subscribed);

                let mut buffer: Vec<Value> = Vec::with_capacity(cap);
                let mut total = 0usize;
                let mut last_at = Instant::now();
                // Set when the subscription ended on its own: the source never
                // unsubscribes before the loop ends, so that can only mean the
                // connection is gone (the client spent its reconnect budget).
                let mut closed = false;

                // Shutdown is the pipeline's cancel token, not a process-wide
                // signal handler a library must not install (#789 MSG-89).
                loop {
                    let (budget, deadline) = poll_budget(idle, last_at, poll_fallback);
                    // The run's deadline and cancel token end the wait with an
                    // error (#880); the pipeline has already stopped reading.
                    let next = steps
                        .call_once("poll", async { Ok(tokio::time::timeout(budget, sub.next()).await) })
                        .await?;
                    let polled = match next {
                        Ok(Some(msg)) => {
                            last_at = Instant::now();
                            match decode_payload(&msg.payload, format, &msg.subject, on_decode_error)? {
                                Some(mut record) => {
                                    if with_meta {
                                        record = with_metadata(record, &msg.subject, None, message_id(msg.headers.as_ref()));
                                    }
                                    Polled::Record(record)
                                }
                                None => Polled::Skipped,
                            }
                        }
                        Ok(None) => Polled::Closed,
                        Err(_elapsed) => Polled::Idle,
                    };

                    let mut stop = false;
                    match polled {
                        Polled::Record(record) => {
                            buffer.push(record);
                            total += 1;
                            if total >= max_messages {
                                stop = true;
                            }
                        }
                        Polled::Closed => {
                            stop = true;
                            closed = true;
                        }
                        Polled::Skipped => {}
                        Polled::Idle => {
                            if idle_expired(deadline) {
                                stop = true;
                            }
                        }
                    }

                    if !buffer.is_empty() && buffer.len() >= page_chunk {
                        let records = std::mem::replace(&mut buffer, Vec::with_capacity(cap));
                        yield StreamPage { records, bookmark: None };
                        last_at = Instant::now();
                    }

                    if stop {
                        break;
                    }
                }

                // Messages already received are delivered first (a queue-group
                // consumer has consumed them), then the run fails: a dropped
                // connection must not look like a finished read.
                if !buffer.is_empty() {
                    yield StreamPage { records: buffer, bookmark: None };
                }
                if closed {
                    Err(closed_error(&self.config.subject))?;
                }
                tracing::info!(messages = total, "nats source: core stream complete");
            }
        })
    }
}

/// The failure for a core subscription that ended on its own.
fn closed_error(subject: &str) -> FaucetError {
    FaucetError::Source(format!(
        "nats: the subscription to '{subject}' closed (the connection was lost and could not be \
         re-established, or the client shut down); the read did not finish"
    ))
}

/// Compute the poll timeout for this iteration and the idle deadline (if any).
/// With no idle timeout configured we poll in short bursts so cancellation
/// and `max_messages` termination stay responsive.
fn poll_budget(
    idle: Option<Duration>,
    last_at: Instant,
    fallback: Duration,
) -> (Duration, Option<Instant>) {
    match idle {
        Some(t) => {
            let deadline = last_at + t;
            let budget = deadline
                .checked_duration_since(Instant::now())
                .unwrap_or(Duration::ZERO);
            (budget, Some(deadline))
        }
        None => (fallback, None),
    }
}

/// Whether the idle deadline (if set) has passed.
fn idle_expired(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|d| Instant::now() >= d)
}

/// An empty pull window while messages are buffered: yield them as a partial
/// page rather than wait for `page_cap` messages that two readers sharing a
/// consumer's `max_ack_pending` may never receive (#1168 R214). Pure.
fn flush_partial(got: usize, buffered: usize) -> bool {
    got == 0 && buffered > 0
}

/// The pull window: the remaining idle budget, capped at the poll interval so
/// an empty window is noticed at least that often, and never below the 100 ms
/// the server accepts. Pure.
fn pull_expiry(budget: Duration, poll_fallback: Duration) -> Duration {
    budget.min(poll_fallback).max(Duration::from_millis(100))
}

/// Whether `held` un-acked messages sit at the consumer's `max_ack_pending`
/// (`<= 0` = unlimited). Pure.
fn cap_reached(held: usize, max_ack_pending: i64) -> bool {
    max_ack_pending > 0 && held >= max_ack_pending as usize
}

/// The source acks a page only after the sink wrote it, which needs a consumer
/// with `ack_policy: explicit`. Under `none` a message settles on delivery and
/// under `all` one ack settles earlier deliveries, other workers' included on a
/// shared pull consumer (#1168 R212). Pure.
fn check_ack_policy(config: &async_nats::jetstream::consumer::Config) -> Result<(), FaucetError> {
    use async_nats::jetstream::consumer::AckPolicy;
    let policy = match config.ack_policy {
        AckPolicy::Explicit => return Ok(()),
        AckPolicy::None => "none",
        AckPolicy::All => "all",
        _ => "an unsupported policy",
    };
    Err(FaucetError::Config(format!(
        "nats jetstream consumer '{}' has ack_policy {policy}; the source acknowledges after the \
         sink has written, which requires ack_policy: explicit (recreate the consumer)",
        config
            .name
            .as_deref()
            .or(config.durable_name.as_deref())
            .unwrap_or("?")
    )))
}

/// How far the final settlement of a buffered read got.
pub(crate) struct Settlement {
    /// Messages acked.
    pub(crate) settled: usize,
    /// Messages not acked (redelivered by the server).
    pub(crate) unsettled: usize,
    /// The failure that stopped the pass.
    pub(crate) first: Option<FaucetError>,
}

/// What a settlement that stopped part-way means for the caller. Nothing acked:
/// the error is returned and every message is redelivered, so no record is
/// lost. Some acked: those messages are gone from the server, so their records
/// must reach the caller; the rest are redelivered (a duplicate, never a loss)
/// and the failure is warned and counted.
pub(crate) fn finish_settlement(s: Settlement) -> Result<(), FaucetError> {
    let Some(first) = s.first else {
        return Ok(());
    };
    if s.settled == 0 {
        return Err(first);
    }
    metrics::counter!("faucet_source_unsettled_total", "connector" => "nats")
        .increment(s.unsettled as u64);
    tracing::warn!(
        settled = s.settled,
        unsettled = s.unsettled,
        error = %first,
        "nats source: settling the buffered read stopped part-way; the unacked messages will be redelivered"
    );
    Ok(())
}

/// Ack every message of a finished buffered read, stopping at the first failure.
async fn settle_all(
    client: &async_nats::Client,
    messages: Vec<async_nats::jetstream::Message>,
) -> Settlement {
    let total = messages.len();
    let mut settled = 0usize;
    for msg in messages {
        if let Err(e) = msg.ack().await {
            return Settlement {
                settled,
                unsettled: total - settled,
                first: Some(FaucetError::Source(format!(
                    "nats: acking the buffered read failed: {e}"
                ))),
            };
        }
        settled += 1;
    }
    let first = client.flush().await.err().map(|e| {
        FaucetError::Source(format!(
            "nats: flushing the buffered read's acks failed: {e}"
        ))
    });
    Settlement {
        settled,
        unsettled: 0,
        first,
    }
}

/// The informational bookmark every JetStream page carries: the consumer, not
/// faucet, owns the position; the bookmark exists so the pipeline flushes the
/// sink before resuming the generator, which is when the page is acked
/// (MSG-07). Pure.
pub(crate) fn page_bookmark(stream: &str, consumer: &str, consumed: usize) -> Value {
    serde_json::json!({ "stream": stream, "consumer": consumer, "consumed": consumed })
}

/// Send an in-progress ack for every held message, resetting its `ack_wait`.
/// Best-effort.
async fn mark_in_progress(messages: Vec<async_nats::jetstream::Message>) {
    for msg in messages {
        if let Err(e) = msg.ack_with(async_nats::jetstream::AckKind::Progress).await {
            tracing::warn!(error = %e, "nats source: in-progress ack failed");
        }
    }
}

/// [`ack_all`] as one backend call (`ack`) under the run's call context; a call
/// cut short is logged like a failed ack (the messages may be redelivered).
async fn ack_page(
    calls: &faucet_core::CallContext,
    client: &async_nats::Client,
    messages: Vec<async_nats::jetstream::Message>,
) {
    if messages.is_empty() {
        return;
    }
    let acked = calls
        .call_once("ack", async {
            ack_all(client, messages).await;
            Ok(())
        })
        .await;
    if let Err(e) = acked {
        tracing::warn!(error = %e, "nats source: acking a page was cut short (messages may be redelivered)");
    }
}

/// Ack a page's JetStream messages best-effort — a failed ack triggers at most
/// a redelivery (at-least-once), never data loss, so it is logged not fatal.
/// `ack` only queues the publish, so the client is flushed: the final page's
/// acks would otherwise be lost when the run exits right after (#789 MSG-81).
async fn ack_all(client: &async_nats::Client, messages: Vec<async_nats::jetstream::Message>) {
    if messages.is_empty() {
        return;
    }
    for msg in messages {
        if let Err(e) = msg.ack().await {
            tracing::warn!(error = %e, "nats source: jetstream ack failed (message may be redelivered)");
        }
    }
    if let Err(e) = client.flush().await {
        tracing::warn!(error = %e, "nats source: flushing acks failed (messages may be redelivered)");
    }
}

/// The page size that never exceeds the consumer's `max_ack_pending`
/// (`<= 0` = unlimited).
fn page_capacity(page_chunk: usize, max_ack_pending: i64) -> usize {
    if max_ack_pending > 0 {
        page_chunk.min(max_ack_pending as usize)
    } else {
        page_chunk
    }
}

/// The end of a buffered read that found nothing more to pull: fine when the
/// consumer reports nothing left to deliver, a typed stall when messages are
/// still pending (the server stopped delivering at `max_ack_pending`, which
/// other workers of the consumer share).
fn buffered_end(num_pending: u64, max_ack_pending: i64) -> Result<(), FaucetError> {
    if num_pending == 0 {
        return Ok(());
    }
    Err(FaucetError::Source(format!(
        "nats: a buffered read stalled with {num_pending} message(s) still pending and the \
         consumer delivering no more (its max_ack_pending is {max_ack_pending}, shared with \
         other workers of the consumer); raise it or use stream_pages"
    )))
}

/// How many messages one pull requests: what the page and the run still need,
/// capped at the server's per-request batch limit.
fn pull_size(page_cap: usize, buffered: usize, max_messages: usize, total: usize) -> usize {
    page_cap
        .saturating_sub(buffered)
        .min(max_messages.saturating_sub(total))
        .clamp(1, 10_000)
}

/// The `Nats-Msg-Id` header, the publisher's deduplication id.
fn message_id(headers: Option<&async_nats::HeaderMap>) -> Option<String> {
    headers
        .and_then(|h| h.get("Nats-Msg-Id"))
        .map(|v| v.as_str().to_string())
}

/// `{ subject, sequence, message_id, payload }` (`include_metadata: true`).
fn with_metadata(
    payload: Value,
    subject: &str,
    sequence: Option<u64>,
    message_id: Option<String>,
) -> Value {
    serde_json::json!({
        "subject": subject,
        "sequence": sequence,
        "message_id": message_id,
        "payload": payload,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_closed_subscription_is_a_source_error_naming_the_subject() {
        let e = closed_error("orders.created");
        assert!(matches!(e, FaucetError::Source(_)));
        let text = e.to_string();
        assert!(text.contains("'orders.created'"), "{text}");
        assert!(text.contains("did not finish"), "{text}");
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
            landed.push(payload_to_value(&bytes, NatsValueFormat::Json, "s").unwrap());
        }
        fidelity::assert_round_trip(&sent, &landed, fidelity::Tolerance::exact());
    }

    #[test]
    fn skip_drops_an_undecodable_payload_and_fail_keeps_the_error() {
        use crate::config::NatsOnDecodeError;
        let bin = [0xff_u8, 0xfe];
        assert_eq!(
            decode_payload(&bin, NatsValueFormat::Auto, "s", NatsOnDecodeError::Skip).unwrap(),
            None
        );
        assert!(decode_payload(&bin, NatsValueFormat::Auto, "s", NatsOnDecodeError::Fail).is_err());
        assert_eq!(
            decode_payload(b"1", NatsValueFormat::Auto, "s", NatsOnDecodeError::Skip).unwrap(),
            Some(serde_json::json!(1))
        );
    }

    #[test]
    fn pulls_never_exceed_the_page_the_run_or_max_ack_pending() {
        assert_eq!(page_capacity(1000, 200), 200);
        assert_eq!(page_capacity(1000, -1), 1000);
        assert_eq!(page_capacity(50, 200), 50);
        assert_eq!(pull_size(200, 150, 10_000, 0), 50);
        assert_eq!(pull_size(200, 0, 30, 25), 5);
        assert_eq!(pull_size(usize::MAX, 0, usize::MAX, 0), 10_000);
        assert_eq!(pull_size(10, 10, 100, 0), 1);
    }

    #[test]
    fn only_an_explicit_ack_consumer_is_accepted() {
        use async_nats::jetstream::consumer::{AckPolicy, Config};
        let cfg = |policy| Config {
            ack_policy: policy,
            durable_name: Some("faucet".into()),
            ..Default::default()
        };
        assert!(check_ack_policy(&cfg(AckPolicy::Explicit)).is_ok());
        let none = check_ack_policy(&cfg(AckPolicy::None))
            .unwrap_err()
            .to_string();
        assert!(
            none.contains("ack_policy none") && none.contains("faucet"),
            "{none}"
        );
        let all = check_ack_policy(&cfg(AckPolicy::All))
            .unwrap_err()
            .to_string();
        assert!(
            all.contains("ack_policy all") && all.contains("ack_policy: explicit"),
            "{all}"
        );
        assert!(matches!(
            check_ack_policy(&cfg(AckPolicy::None)),
            Err(FaucetError::Config(_))
        ));
    }

    #[test]
    fn an_empty_pull_window_flushes_a_partial_page() {
        assert!(flush_partial(0, 3));
        assert!(!flush_partial(0, 0), "nothing buffered");
        assert!(!flush_partial(2, 3), "messages still arriving");
    }

    #[test]
    fn the_pull_window_is_capped_at_the_poll_interval() {
        let poll = Duration::from_millis(500);
        assert_eq!(pull_expiry(Duration::from_secs(30), poll), poll);
        assert_eq!(
            pull_expiry(Duration::from_millis(200), poll),
            Duration::from_millis(200)
        );
        assert_eq!(
            pull_expiry(Duration::ZERO, poll),
            Duration::from_millis(100)
        );
    }

    #[test]
    fn the_ack_pending_cap_is_reached_only_when_one_is_set() {
        assert!(cap_reached(10, 10));
        assert!(cap_reached(11, 10));
        assert!(!cap_reached(9, 10));
        assert!(!cap_reached(1_000_000, -1));
        assert!(!cap_reached(1_000_000, 0));
    }

    #[test]
    fn the_idle_window_restarts_when_the_clock_does() {
        // After a resume, `last_at` is reset to now: a full window remains no
        // matter how long the downstream sink took.
        let idle = Some(Duration::from_secs(5));
        let (_, deadline) = poll_budget(
            idle,
            Instant::now() - Duration::from_secs(60),
            Duration::from_millis(500),
        );
        assert!(idle_expired(deadline), "a stale clock has expired");
        let (budget, deadline) = poll_budget(idle, Instant::now(), Duration::from_millis(500));
        assert!(!idle_expired(deadline));
        assert!(budget > Duration::from_secs(4));
    }

    #[test]
    fn metadata_wraps_the_payload() {
        let mut h = async_nats::HeaderMap::new();
        h.insert("Nats-Msg-Id", "m-1");
        assert_eq!(message_id(Some(&h)).as_deref(), Some("m-1"));
        assert_eq!(message_id(None), None);
        assert_eq!(
            with_metadata(
                serde_json::json!({"a": 1}),
                "s.x",
                Some(7),
                Some("m-1".into())
            ),
            serde_json::json!({"subject": "s.x", "sequence": 7, "message_id": "m-1", "payload": {"a": 1}})
        );
    }

    #[test]
    fn every_jetstream_page_carries_an_informational_bookmark() {
        assert_eq!(
            page_bookmark("ORDERS", "faucet", 3),
            serde_json::json!({"stream": "ORDERS", "consumer": "faucet", "consumed": 3})
        );
    }

    fn decode(payload: &[u8], format: NatsValueFormat) -> Result<Value, FaucetError> {
        payload_to_value(payload, format, "s.x")
    }

    #[test]
    fn payload_json_passthrough() {
        let v = decode(br#"{"id":1,"name":"a"}"#, NatsValueFormat::Auto).unwrap();
        assert_eq!(v["id"], 1);
        assert_eq!(v["name"], "a");
    }

    #[test]
    fn payload_non_json_becomes_string() {
        let v = decode(b"hello world", NatsValueFormat::Auto).unwrap();
        assert_eq!(v, Value::String("hello world".into()));
    }

    #[test]
    fn binary_payloads_are_never_mangled() {
        // #789 MSG-39: invalid UTF-8 used to become U+FFFD text.
        let bin = [0xff, 0xfe, 0x00];
        let err = decode(&bin, NatsValueFormat::Auto).unwrap_err().to_string();
        assert!(
            err.contains("value_format: bytes") && err.contains("s.x"),
            "{err}"
        );
        assert!(decode(&bin, NatsValueFormat::String).is_err());
        assert_eq!(
            decode(&bin, NatsValueFormat::Bytes).unwrap(),
            Value::String("//4A".into())
        );
        assert_eq!(
            decode(b"{\"a\":1}", NatsValueFormat::String).unwrap(),
            Value::String("{\"a\":1}".into())
        );
        assert!(decode(b"plain", NatsValueFormat::Json).is_err());
        assert_eq!(
            decode(b"[1]", NatsValueFormat::Json).unwrap(),
            serde_json::json!([1])
        );
    }

    #[test]
    fn poll_budget_none_uses_fallback() {
        let (budget, deadline) = poll_budget(None, Instant::now(), Duration::from_millis(500));
        assert_eq!(budget, Duration::from_millis(500));
        assert!(deadline.is_none());
    }

    #[test]
    fn poll_budget_idle_sets_deadline() {
        let (_budget, deadline) = poll_budget(
            Some(Duration::from_secs(5)),
            Instant::now(),
            Duration::from_millis(500),
        );
        assert!(deadline.is_some());
    }

    #[test]
    fn idle_expired_true_when_past() {
        let past = Instant::now() - Duration::from_secs(1);
        assert!(idle_expired(Some(past)));
    }

    #[test]
    fn idle_expired_false_when_none() {
        assert!(!idle_expired(None));
    }

    #[tokio::test]
    async fn new_validates_config() {
        let mut cfg = NatsSourceConfig::new("x");
        cfg.idle_timeout_secs = None;
        cfg.max_messages = None;
        assert!(NatsSource::new(cfg).await.is_err());
    }

    #[tokio::test]
    async fn connector_name_and_uri() {
        let source = NatsSource::new(NatsSourceConfig::new("events.>"))
            .await
            .unwrap();
        assert_eq!(source.connector_name(), "nats");
        assert!(source.dataset_uri().contains("subject=events.>"));
    }

    #[tokio::test]
    async fn unreachable_server_errors_on_first_poll() {
        let mut cfg = NatsSourceConfig::new("events.>");
        cfg.connection.servers = vec!["nats://127.0.0.1:1".into()];
        cfg.idle_timeout_secs = Some(1);
        let source = NatsSource::new(cfg)
            .await
            .expect("lazy construction succeeds");
        // First poll connects and must surface a typed error, not panic.
        let ctx = HashMap::new();
        let mut pages = source.stream_pages(&ctx, 10);
        let first = pages.next().await;
        assert!(matches!(first, Some(Err(FaucetError::Custom(_)))));
    }

    #[test]
    fn a_buffered_end_with_messages_pending_is_a_stall() {
        assert!(buffered_end(0, 1000).is_ok());
        let err = buffered_end(5000, 1000).unwrap_err().to_string();
        assert!(
            err.contains("5000") && err.contains("max_ack_pending"),
            "{err}"
        );
    }

    #[test]
    fn a_partly_settled_read_keeps_its_records_and_an_unsettled_one_errors() {
        let boom = || Some(FaucetError::Source("connection reset".into()));
        finish_settlement(Settlement {
            settled: 10,
            unsettled: 0,
            first: None,
        })
        .unwrap();
        finish_settlement(Settlement {
            settled: 2,
            unsettled: 8,
            first: boom(),
        })
        .expect("records of acked messages must reach the caller");
        let err = finish_settlement(Settlement {
            settled: 0,
            unsettled: 10,
            first: boom(),
        })
        .unwrap_err();
        assert!(err.to_string().contains("connection reset"), "{err}");
    }
}
