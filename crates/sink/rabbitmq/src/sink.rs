//! `RabbitMqSink` — the AMQP publisher (the one module that does I/O).
//!
//! Records are encoded and routed row by row; each chunk of `batch_size`
//! messages is published back-to-back on one channel and then its publisher
//! confirms are awaited together (`FuturesUnordered`). A per-row problem — an
//! unresolvable routing key, an unencodable record, a broker `nack`, or a
//! `mandatory` return — becomes that row's error in `write_batch_partial`, so
//! the pipeline can route it to a DLQ. A channel-level failure fails the batch.
//!
//! Built on the messaging family driver (RFC 0014): `RabbitMqDriver` routes and
//! encodes one record and publishes a page's messages; `MessageSinkDriver`
//! reports each row and serves the plain, reported and per-row write paths.

use crate::config::{RabbitMqSinkConfig, RoutingKey};
use async_trait::async_trait;
use faucet_common_rabbitmq::{amqp_error, check_exchange, declare_exchange, encode_payload};
use faucet_core::driver::{
    DriverSink, MessageDriver, MessageSinkDriver, OutboundMessage, RowOutcomes,
};
use faucet_core::{CallSlot, FaucetError, RowOutcome, Sink};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
#[cfg(test)]
use jsonpath_rust::JsonPath;
use jsonpath_rust::parser::model::JpQuery;
use jsonpath_rust::parser::parse_json_path;
use jsonpath_rust::query::js_path_process;
use lapin::options::{BasicPublishOptions, ConfirmSelectOptions};
use lapin::{BasicProperties, Confirmation};
use serde_json::Value;
use std::time::Instant;
use tokio::sync::Mutex;

/// A sink that publishes each record as a RabbitMQ message.
///
/// The connection is opened on the first write and reused; if the channel is
/// found closed (e.g. after a broker-side error) the next write reconnects.
///
/// Built on the messaging family driver (RFC 0014).
pub struct RabbitMqSink {
    inner: DriverSink<MessageSinkDriver<RabbitMqDriver>>,
}

/// The AMQP I/O primitives the messaging driver runs on.
pub(crate) struct RabbitMqDriver {
    config: RabbitMqSinkConfig,
    routing: Routing,
    state: Mutex<Option<Publisher>>,
}

struct Publisher {
    conn: lapin::Connection,
    channel: lapin::Channel,
}

impl RabbitMqSink {
    /// Create a new RabbitMQ sink. Validates the config; does not connect.
    pub async fn new(config: RabbitMqSinkConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let routing = config.routing()?;
        Ok(Self {
            inner: DriverSink::new(MessageSinkDriver::new(RabbitMqDriver {
                config,
                routing: Routing::new(routing),
                state: Mutex::new(None),
            })),
        })
    }

    #[cfg(test)]
    fn properties(&self) -> BasicProperties {
        self.inner.driver().driver().properties()
    }
}

#[async_trait]
impl Sink for RabbitMqSink {
    faucet_core::forward_sink!(inner);
}

impl RabbitMqDriver {
    async fn channel(&self, calls: &CallSlot) -> Result<lapin::Channel, FaucetError> {
        let mut guard = self.state.lock().await;
        if let Some(p) = guard.as_ref()
            && p.channel.status().connected()
            && p.conn.status().connected()
        {
            return Ok(p.channel.clone());
        }
        let (conn, channel) = calls
            .call_once("connect", async {
                // `connect` bounds itself by `connect_timeout_secs`; the steps
                // after it get their own window of the same size, so a slow
                // connect does not starve them and none can hang unbounded
                // (#1168 R130). Worst case: twice `connect_timeout_secs`.
                let conn = faucet_common_rabbitmq::connect(&self.config.connection).await?;
                let setup =
                    std::time::Duration::from_secs(self.config.connection.connect_timeout_secs);
                let channel = bounded_setup(setup, async {
                    let channel = conn
                        .create_channel()
                        .await
                        .map_err(|e| sink_error("open channel", e))?;
                    if self.config.confirm {
                        channel
                            .confirm_select(ConfirmSelectOptions::default())
                            .await
                            .map_err(|e| sink_error("enable publisher confirms", e))?;
                    }
                    if let Some(kind) = self.config.exchange_kind {
                        declare_exchange(&channel, &self.config.exchange, kind).await?;
                    }
                    Ok(channel)
                })
                .await?;
                Ok((conn, channel))
            })
            .await?;
        *guard = Some(Publisher {
            conn,
            channel: channel.clone(),
        });
        Ok(channel)
    }

    fn properties(&self) -> BasicProperties {
        let props = BasicProperties::default()
            .with_content_type(self.config.value_format.content_type().into());
        if self.config.persistent {
            props.with_delivery_mode(2)
        } else {
            props.with_delivery_mode(1)
        }
    }

    /// Publish every message in chunks of `batch_size`, awaiting each
    /// chunk's confirms; returns one outcome per message.
    async fn publish_messages(
        &self,
        calls: &CallSlot,
        messages: Vec<OutboundMessage>,
    ) -> Result<Vec<RowOutcome>, FaucetError> {
        let total = messages.len();
        let mut outcomes = RowOutcomes::new();
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        let prepared: Vec<(usize, (String, Vec<u8>))> = messages
            .into_iter()
            .map(|m| (m.destination, m.payload))
            .enumerate()
            .collect();

        let channel = self.channel(calls).await?;
        let props = self.properties();
        let options = BasicPublishOptions {
            mandatory: self.config.effective_mandatory(),
            ..BasicPublishOptions::default()
        };
        let chunk = if self.config.batch_size == 0 {
            prepared.len()
        } else {
            self.config.batch_size
        };

        let limit = std::time::Duration::from_secs(self.config.publish_timeout_secs);
        for (n, group) in prepared.chunks(chunk).enumerate() {
            // Bounded: a broker resource alarm (`connection.blocked`) holds
            // publishers indefinitely (#789 MSG-84).
            // The group enforces `limit` itself (so confirmed rows keep their
            // outcome and the expiry is a typed timeout); this outer bound is
            // only a backstop.
            let done = calls
                .call_once("publish", async {
                    Ok(tokio::time::timeout(
                        limit + std::time::Duration::from_secs(1),
                        self.publish_group(&channel, group, &props, options, limit, &mut outcomes),
                    )
                    .await)
                })
                .await;
            match done {
                Ok(Ok(Ok(()))) => {}
                // A channel error: confirmed rows keep their outcome, the
                // rest fail, and the next write reconnects.
                Ok(Ok(Err(e))) => {
                    *self.state.lock().await = None;
                    let undecided = prepared[n * chunk..].iter().map(|(i, _)| *i);
                    outcomes.fail_undecided(undecided, &e, "rabbitmq");
                    return Ok(outcomes.into_rows(total, "rabbitmq"));
                }
                Ok(Err(_)) => {
                    let unconfirmed = prepared[n * chunk..].iter().map(|(i, _)| *i);
                    outcomes.fail_undecided(unconfirmed, &publish_timeout(limit), "rabbitmq");
                    return Ok(outcomes.into_rows(total, "rabbitmq"));
                }
                // The run's deadline cut the group (#880).
                Err(cause) => {
                    let unconfirmed = prepared[n * chunk..].iter().map(|(i, _)| *i);
                    outcomes.fail_undecided(unconfirmed, &cause, "rabbitmq");
                    return Ok(outcomes.into_rows(total, "rabbitmq"));
                }
            }
        }
        Ok(outcomes.into_rows(total, "rabbitmq"))
    }

    async fn publish_group(
        &self,
        channel: &lapin::Channel,
        group: &[(usize, (String, Vec<u8>))],
        props: &lapin::BasicProperties,
        options: BasicPublishOptions,
        limit: std::time::Duration,
        outcomes: &mut RowOutcomes,
    ) -> Result<(), FaucetError> {
        let items: Vec<(usize, (&String, &Vec<u8>))> = group
            .iter()
            .map(|(i, (key, body))| (*i, (key, body)))
            .collect();
        drive_group(
            items,
            tokio::time::Instant::now() + limit,
            limit,
            outcomes,
            |(key, body)| async move {
                channel
                    .basic_publish(
                        self.config.exchange.as_str().into(),
                        key.as_str().into(),
                        options,
                        body,
                        props.clone(),
                    )
                    .await
                    .map_err(|e| sink_error("publish", e))
            },
            |confirmation| confirmation_outcome(confirmation, &self.config.exchange),
            |e| sink_error("publisher confirm", e),
        )
        .await
    }
}

/// Publish a group and decide each row as its confirm arrives, within one
/// absolute `deadline`.
///
/// Enqueueing and confirming are interleaved: every ready confirm is decided
/// before the next message is enqueued, so a stalled enqueue cannot strand rows
/// the broker already confirmed. An enqueue error fails its own row; a confirm
/// error fails its own row and draining goes on (never `?`). When the deadline
/// passes the rows still open are an **unknown outcome** (the broker may confirm
/// them later and a DLQ replay would then duplicate them): the function returns
/// the typed [`FaucetError::Timeout`] for the caller to put on them (#1168 R129).
pub(crate) async fn drive_group<I, F, C, E, EnqFut>(
    items: impl IntoIterator<Item = (usize, I)>,
    deadline: tokio::time::Instant,
    limit: std::time::Duration,
    outcomes: &mut RowOutcomes,
    mut enqueue: impl FnMut(I) -> EnqFut,
    decide: impl Fn(C) -> RowOutcome,
    confirm_error: impl Fn(E) -> FaucetError,
) -> Result<(), FaucetError>
where
    F: std::future::Future<Output = Result<C, E>>,
    EnqFut: std::future::Future<Output = Result<F, FaucetError>>,
{
    use futures::FutureExt;
    let mut confirms = FuturesUnordered::new();
    let mut stalled = false;
    for (row, item) in items {
        while let Some(Some((r, result))) = confirms.next().now_or_never() {
            settle(outcomes, r, result, &decide, &confirm_error);
        }
        match tokio::time::timeout_at(deadline, enqueue(item)).await {
            Ok(Ok(confirm)) => confirms.push(async move { (row, confirm.await) }),
            Ok(Err(e)) => outcomes.fail(row, e),
            Err(_) => {
                // The frame may have been written before the stall.
                outcomes.fail(row, publish_timeout(limit));
                stalled = true;
                break;
            }
        }
    }
    loop {
        match tokio::time::timeout_at(deadline, confirms.next()).await {
            Ok(Some((row, result))) => settle(outcomes, row, result, &decide, &confirm_error),
            Ok(None) if !stalled => return Ok(()),
            // Everything confirmed, but an enqueue stalled and rows behind it
            // were never sent.
            Ok(None) => return Err(publish_timeout(limit)),
            Err(_) => return Err(publish_timeout(limit)),
        }
    }
}

fn settle<C, E>(
    outcomes: &mut RowOutcomes,
    row: usize,
    result: Result<C, E>,
    decide: &impl Fn(C) -> RowOutcome,
    confirm_error: &impl Fn(E) -> FaucetError,
) {
    match result {
        Ok(confirmation) => outcomes.decide(row, decide(confirmation)),
        Err(e) => outcomes.fail(row, confirm_error(e)),
    }
}

/// Run a connection setup step bounded by `limit`; an expiry is a typed
/// [`FaucetError::Timeout`] (#1168 R130).
pub(crate) async fn bounded_setup<T>(
    limit: std::time::Duration,
    fut: impl std::future::Future<Output = Result<T, FaucetError>>,
) -> Result<T, FaucetError> {
    match tokio::time::timeout(limit, fut).await {
        Ok(result) => result,
        Err(_) => Err(FaucetError::Timeout {
            operation: "rabbitmq connect".into(),
            after: limit,
        }),
    }
}

/// Map a publisher confirmation to a row outcome. Pure.
pub(crate) fn confirmation_outcome(c: Confirmation, exchange: &str) -> RowOutcome {
    match c {
        Confirmation::Ack(None) | Confirmation::NotRequested => Ok(()),
        Confirmation::Ack(Some(returned)) => Err(FaucetError::Sink(format!(
            "rabbitmq sink: message returned as unroutable by exchange '{exchange}' \
             (routing key '{}'): {} {}",
            returned.delivery.routing_key.as_str(),
            returned.reply_code,
            returned.reply_text.as_str()
        ))),
        Confirmation::Nack(_) => Err(FaucetError::Sink(format!(
            "rabbitmq sink: broker negatively acknowledged a message on exchange '{exchange}'"
        ))),
    }
}

/// A routing rule with its JSONPath parsed once.
pub(crate) enum Routing {
    Static(String),
    Field(String),
    JsonPath {
        path: String,
        query: Result<JpQuery, String>,
    },
}

impl Routing {
    pub(crate) fn new(key: RoutingKey) -> Self {
        match key {
            RoutingKey::Static(k) => Self::Static(k),
            RoutingKey::Field(f) => Self::Field(f),
            RoutingKey::JsonPath(path) => Self::JsonPath {
                query: parse_json_path(&path).map_err(|e| e.to_string()),
                path,
            },
        }
    }

    fn what(&self) -> String {
        match self {
            Self::Static(_) => String::new(),
            Self::Field(f) => format!("routing_key_field '{f}'"),
            Self::JsonPath { path, .. } => format!("routing_key_jsonpath '{path}'"),
        }
    }

    /// Derive one record's routing key. Pure.
    pub(crate) fn resolve(&self, record: &Value) -> Result<String, FaucetError> {
        let value = match self {
            Self::Static(k) => return Ok(k.clone()),
            Self::Field(f) => record.get(f),
            Self::JsonPath { path, query } => {
                let invalid = |e: &dyn std::fmt::Display| {
                    FaucetError::Config(format!("invalid JSONPath '{path}': {e}"))
                };
                let query = query.as_ref().map_err(|e| invalid(e))?;
                js_path_process(query, record)
                    .map_err(|e| invalid(&e))?
                    .into_iter()
                    .next()
                    .map(|hit| hit.val())
            }
        };
        let key = match value {
            None => {
                return Err(FaucetError::Sink(format!(
                    "rabbitmq sink: {} matched nothing in the record",
                    self.what()
                )));
            }
            Some(Value::String(s)) => s.clone(),
            Some(Value::Number(n)) => n.to_string(),
            Some(Value::Bool(b)) => b.to_string(),
            Some(Value::Null) => {
                return Err(FaucetError::Sink(format!(
                    "rabbitmq sink: {} resolved to null",
                    self.what()
                )));
            }
            Some(_) => {
                return Err(FaucetError::Sink(format!(
                    "rabbitmq sink: {} resolved to a container — routing keys must be scalars",
                    self.what()
                )));
            }
        };
        if key.len() > 255 {
            return Err(FaucetError::Sink(format!(
                "rabbitmq sink: {} resolved to a routing key longer than 255 bytes",
                self.what()
            )));
        }
        Ok(key)
    }
}

/// Derive one record's routing key, parsing the rule per call. The reference
/// [`Routing::resolve`] is checked against.
#[cfg(test)]
pub(crate) fn resolve_routing_key(
    record: &Value,
    routing: &RoutingKey,
) -> Result<String, FaucetError> {
    let (value, what) = match routing {
        RoutingKey::Static(k) => return Ok(k.clone()),
        RoutingKey::Field(f) => (record.get(f).cloned(), format!("routing_key_field '{f}'")),
        RoutingKey::JsonPath(p) => (
            record
                .query(p)
                .map_err(|e| FaucetError::Config(format!("invalid JSONPath '{p}': {e}")))?
                .into_iter()
                .next()
                .cloned(),
            format!("routing_key_jsonpath '{p}'"),
        ),
    };
    let key = match value {
        None => {
            return Err(FaucetError::Sink(format!(
                "rabbitmq sink: {what} matched nothing in the record"
            )));
        }
        Some(Value::String(s)) => s,
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Bool(b)) => b.to_string(),
        Some(Value::Null) => {
            return Err(FaucetError::Sink(format!(
                "rabbitmq sink: {what} resolved to null"
            )));
        }
        Some(_) => {
            return Err(FaucetError::Sink(format!(
                "rabbitmq sink: {what} resolved to a container — routing keys must be scalars"
            )));
        }
    };
    if key.len() > 255 {
        return Err(FaucetError::Sink(format!(
            "rabbitmq sink: {what} resolved to a routing key longer than 255 bytes"
        )));
    }
    Ok(key)
}

fn sink_error(context: &str, e: lapin::Error) -> FaucetError {
    match amqp_error(context, e) {
        FaucetError::Source(m) => FaucetError::Sink(m),
        other => other,
    }
}

#[async_trait]
impl MessageDriver for RabbitMqDriver {
    fn connector_name(&self) -> &'static str {
        "rabbitmq"
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(RabbitMqSinkConfig)).unwrap_or(Value::Null)
    }

    fn dataset_uri(&self) -> String {
        let exchange = if self.config.exchange.is_empty() {
            "(default)"
        } else {
            self.config.exchange.as_str()
        };
        format!(
            "{}?exchange={exchange}",
            self.config.connection.display_address()
        )
    }

    fn call_context(&self) -> faucet_core::CallContext {
        faucet_core::CallContext::new().without_timeout()
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    /// Resolve the routing key and encode the body; a record that cannot be
    /// routed or encoded fails alone.
    fn encode(&self, record: &Value) -> Result<OutboundMessage, FaucetError> {
        let key = self.routing.resolve(record)?;
        let body = encode_payload(record, self.config.value_format)?;
        Ok(OutboundMessage::new(key, body))
    }

    /// `publish` opens the channel and bounds each `batch_size` chunk itself.
    fn publish_is_one_call(&self) -> bool {
        false
    }

    async fn publish(
        &self,
        calls: &CallSlot,
        group: Vec<OutboundMessage>,
    ) -> Result<Vec<RowOutcome>, FaucetError> {
        self.publish_messages(calls, group).await
    }

    fn page_error(&self, offered: usize, failed: &[(usize, FaucetError)]) -> Option<FaucetError> {
        let (_, first) = failed.first()?;
        Some(FaucetError::Sink(format!(
            "rabbitmq sink: {} of {offered} record(s) failed (first: {first})",
            failed.len()
        )))
    }

    /// Connect, then passively check the target exchange — nothing is published.
    async fn check(
        &self,
        _calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};
        let start = Instant::now();
        let conn = match tokio::time::timeout(
            ctx.timeout,
            faucet_common_rabbitmq::connect(&self.config.connection),
        )
        .await
        {
            Ok(Ok(conn)) => conn,
            Ok(Err(e)) => {
                return Ok(CheckReport::single(Probe::fail_hint(
                    "connect",
                    start.elapsed(),
                    e.to_string(),
                    "verify the broker address, vhost, credentials and TLS settings",
                )));
            }
            Err(_) => {
                return Ok(CheckReport::single(Probe::fail_hint(
                    "connect",
                    start.elapsed(),
                    "connect timed out",
                    "no broker responded within the check timeout",
                )));
            }
        };
        let mut report = CheckReport::single(Probe::pass("connect", start.elapsed()));
        let probe = if self.config.exchange.is_empty() {
            Probe::skip("exchange", "the default exchange always exists")
        } else {
            let ex_start = Instant::now();
            let checked = match conn.create_channel().await {
                Ok(channel) => check_exchange(&channel, &self.config.exchange).await,
                Err(e) => Err(sink_error("open channel", e)),
            };
            match checked {
                Ok(()) => Probe::pass("exchange", ex_start.elapsed()),
                Err(_) if self.config.exchange_kind.is_some() => Probe::skip(
                    "exchange",
                    format!(
                        "exchange '{}' does not exist yet; it is declared on the first write",
                        self.config.exchange
                    ),
                ),
                Err(e) => Probe::fail_hint(
                    "exchange",
                    ex_start.elapsed(),
                    e.to_string(),
                    "create the exchange or set `exchange_kind` so the sink declares it",
                ),
            }
        };
        report.probes.push(probe);
        let _ = conn.close(200, "faucet check complete".into()).await;
        Ok(report)
    }
}

/// The error the rows of a publish group that timed out get, and those of
/// every group after it, unless already decided. It is the typed, retriable
/// [`FaucetError::Timeout`] (a broker resource alarm blocking publishers is
/// the usual cause).
fn publish_timeout(after: std::time::Duration) -> FaucetError {
    FaucetError::Timeout {
        operation: "rabbitmq publish (broker blocked by a resource alarm?)".into(),
        after,
    }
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
            let bytes: Vec<u8> = faucet_common_rabbitmq::encode_payload(
                record,
                faucet_common_rabbitmq::RabbitMqValueFormat::Json,
            )
            .unwrap();
            landed.push(faucet_core::fidelity::from_slice(&bytes).unwrap());
        }
        fidelity::assert_round_trip(&sent, &landed, fidelity::Tolerance::exact());
    }

    #[test]
    fn a_cut_group_fails_only_rows_not_yet_decided() {
        let mut outcomes = RowOutcomes::new();
        outcomes.fail(0, FaucetError::Sink("own".into()));
        outcomes.fail_undecided(
            [0, 1],
            &FaucetError::Cancelled {
                operation: "publish call".into(),
            },
            "rabbitmq",
        );
        outcomes.fail_undecided(
            [2],
            &FaucetError::Timeout {
                operation: "publish call (deadline)".into(),
                after: std::time::Duration::ZERO,
            },
            "rabbitmq",
        );
        outcomes.fail_undecided([3], &FaucetError::Source("x".into()), "rabbitmq");
        let rows = outcomes.into_rows(4, "rabbitmq");
        assert!(matches!(&rows[0], Err(FaucetError::Sink(m)) if m == "own"));
        assert!(matches!(&rows[1], Err(FaucetError::Cancelled { .. })));
        assert!(matches!(&rows[2], Err(FaucetError::Timeout { .. })));
        assert!(matches!(&rows[3], Err(FaucetError::Sink(m)) if m.contains("x")));
    }

    #[test]
    fn a_timeout_keeps_the_confirms_that_already_arrived() {
        let mut outcomes = RowOutcomes::new();
        outcomes.decide(0, confirmation_outcome(Confirmation::Ack(None), "ex"));
        outcomes.fail(1, FaucetError::Sink("unroutable".into()));
        outcomes.decide(2, confirmation_outcome(Confirmation::NotRequested, "ex"));
        outcomes.fail_undecided(
            0..4,
            &publish_timeout(std::time::Duration::from_secs(60)),
            "rabbitmq",
        );
        let rows = outcomes.into_rows(4, "rabbitmq");
        assert!(rows[0].is_ok() && rows[2].is_ok());
        assert!(
            rows[1]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("unroutable")
        );
        let err = rows[3].as_ref().unwrap_err();
        assert!(err.to_string().contains("timed out after 60s"), "{err}");
        assert_eq!(
            faucet_core::resilience::classify(err),
            Some(faucet_core::resilience::RetryClass::Timeout)
        );
    }
    use lapin::message::{BasicReturnMessage, Delivery};
    use serde_json::json;

    #[test]
    fn routing_static_field_jsonpath() {
        let rec = json!({"kind": "order.created", "n": 5, "ok": true, "meta": {"route": "r1"}});
        assert_eq!(
            resolve_routing_key(&rec, &RoutingKey::Static("q".into())).unwrap(),
            "q"
        );
        assert_eq!(
            resolve_routing_key(&rec, &RoutingKey::Field("kind".into())).unwrap(),
            "order.created"
        );
        assert_eq!(
            resolve_routing_key(&rec, &RoutingKey::Field("n".into())).unwrap(),
            "5"
        );
        assert_eq!(
            resolve_routing_key(&rec, &RoutingKey::Field("ok".into())).unwrap(),
            "true"
        );
        assert_eq!(
            resolve_routing_key(&rec, &RoutingKey::JsonPath("$.meta.route".into())).unwrap(),
            "r1"
        );
    }

    #[test]
    fn routing_errors_are_per_row() {
        let rec = json!({"nil": null, "obj": {"a": 1}, "long": "x".repeat(256)});
        for (routing, needle) in [
            (RoutingKey::Field("missing".into()), "matched nothing"),
            (RoutingKey::Field("nil".into()), "null"),
            (RoutingKey::Field("obj".into()), "container"),
            (RoutingKey::Field("long".into()), "255"),
            (RoutingKey::JsonPath("$.missing".into()), "matched nothing"),
        ] {
            let err = resolve_routing_key(&rec, &routing).unwrap_err();
            assert!(matches!(err, FaucetError::Sink(_)));
            assert!(err.to_string().contains(needle), "{err}");
        }
        let err = resolve_routing_key(&rec, &RoutingKey::JsonPath("$[".into())).unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)));
    }

    #[test]
    fn a_prepared_rule_resolves_like_a_rule_parsed_per_record() {
        let records = [
            json!({"kind": "order.created", "n": 5, "ok": true, "meta": {"route": "r1", "list": ["a", "b"]}}),
            json!({"kind": null, "meta": {"route": {"deep": 1}}}),
            json!({"kind": "x".repeat(256), "meta": {"route": 1.5}}),
            json!("not an object"),
            json!({}),
        ];
        let rules = [
            RoutingKey::Static("q".into()),
            RoutingKey::Field("kind".into()),
            RoutingKey::Field("n".into()),
            RoutingKey::Field("missing".into()),
            RoutingKey::JsonPath("$.meta.route".into()),
            RoutingKey::JsonPath("$.meta.list[1]".into()),
            RoutingKey::JsonPath("$.meta.list[*]".into()),
            RoutingKey::JsonPath("$..route".into()),
            RoutingKey::JsonPath("$.kind".into()),
            RoutingKey::JsonPath("$[".into()),
            RoutingKey::JsonPath("kind".into()),
        ];
        for rule in &rules {
            let prepared = Routing::new(rule.clone());
            for record in &records {
                let expected = resolve_routing_key(record, rule).map_err(|e| format!("{e:?}"));
                let got = prepared.resolve(record).map_err(|e| format!("{e:?}"));
                assert_eq!(got, expected, "{rule:?} over {record}");
            }
        }
    }

    #[test]
    fn confirmations_map_to_outcomes() {
        assert!(confirmation_outcome(Confirmation::Ack(None), "ex").is_ok());
        assert!(confirmation_outcome(Confirmation::NotRequested, "ex").is_ok());
        let err = confirmation_outcome(Confirmation::Nack(None), "ex").unwrap_err();
        assert!(err.to_string().contains("negatively"));
        let returned = BasicReturnMessage {
            delivery: Delivery::mock(0, "ex".into(), "nowhere".into(), false, Vec::new()),
            reply_code: 312,
            reply_text: "NO_ROUTE".into(),
        };
        let err = confirmation_outcome(Confirmation::Ack(Some(returned)), "ex").unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("unroutable") && msg.contains("nowhere") && msg.contains("312"));
    }

    #[tokio::test]
    async fn properties_follow_config() {
        let sink = RabbitMqSink::new(RabbitMqSinkConfig::to_queue("q"))
            .await
            .unwrap();
        let p = sink.properties();
        assert_eq!(*p.delivery_mode(), Some(2));
        assert_eq!(
            p.content_type().as_ref().map(|s| s.as_str()),
            Some("application/json")
        );
        let mut cfg = RabbitMqSinkConfig::to_queue("q");
        cfg.persistent = false;
        let sink = RabbitMqSink::new(cfg).await.unwrap();
        assert_eq!(*sink.properties().delivery_mode(), Some(1));
    }

    #[tokio::test]
    async fn new_validates_and_describes() {
        let mut cfg = RabbitMqSinkConfig::to_queue("q");
        cfg.routing_key = None;
        assert!(RabbitMqSink::new(cfg).await.is_err());
        let sink = RabbitMqSink::new(RabbitMqSinkConfig::to_queue("q"))
            .await
            .unwrap();
        assert_eq!(sink.connector_name(), "rabbitmq");
        assert_eq!(
            sink.dataset_uri(),
            "amqp://127.0.0.1:5672/%2f?exchange=(default)"
        );
        assert!(sink.config_schema().is_object());
        let mut cfg = RabbitMqSinkConfig::to_queue("q");
        cfg.exchange = "events".into();
        let sink = RabbitMqSink::new(cfg).await.unwrap();
        assert!(sink.dataset_uri().ends_with("exchange=events"));
    }

    fn unreachable() -> RabbitMqSinkConfig {
        let mut cfg = RabbitMqSinkConfig::to_queue("q");
        cfg.connection.port = Some(1);
        cfg.connection.connect_timeout_secs = 5;
        cfg
    }

    #[tokio::test]
    async fn empty_batches_never_connect() {
        let sink = RabbitMqSink::new(unreachable()).await.unwrap();
        assert_eq!(sink.write_batch(&[]).await.unwrap(), 0);
        assert!(sink.write_batch_partial(&[]).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn unpreparable_rows_fail_without_connecting() {
        let mut cfg = unreachable();
        cfg.routing_key = None;
        cfg.routing_key_field = Some("route".into());
        let sink = RabbitMqSink::new(cfg).await.unwrap();
        let out = sink.write_batch_partial(&[json!({"id": 1})]).await.unwrap();
        assert!(out[0].is_err());
        let err = sink.write_batch(&[json!({"id": 1})]).await.unwrap_err();
        assert!(err.to_string().contains("1 of 1"), "{err}");
    }

    #[tokio::test]
    async fn unreachable_broker_errors_not_panics() {
        let sink = RabbitMqSink::new(unreachable()).await.unwrap();
        let err = sink.write_batch(&[json!({"id": 1})]).await.unwrap_err();
        assert!(err.to_string().contains("connect to"), "{err}");
        let report = sink
            .check(&faucet_core::check::CheckContext::default())
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 1);
    }

    #[tokio::test]
    async fn check_times_out() {
        let mut cfg = unreachable();
        cfg.connection.port = None;
        cfg.connection.host = Some("10.255.255.1".into());
        let sink = RabbitMqSink::new(cfg).await.unwrap();
        let ctx = faucet_core::check::CheckContext {
            timeout: std::time::Duration::from_millis(200),
        };
        assert_eq!(sink.check(&ctx).await.unwrap().failed_count(), 1);
    }

    #[test]
    fn sink_error_rewraps_source_variant() {
        let e = lapin::Error::from(lapin::ErrorKind::IOError(std::sync::Arc::new(
            std::io::Error::other("x"),
        )));
        assert!(matches!(sink_error("ctx", e), FaucetError::Sink(_)));
    }

    // ─── drive_group / bounded_setup (#1168 R129, R130) ──────────────────────

    type Confirm =
        std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, String>> + Send>>;

    fn confirmed(ack: bool) -> Confirm {
        Box::pin(async move { Ok(ack) })
    }

    fn confirm_fails(msg: &'static str) -> Confirm {
        Box::pin(async move { Err(msg.to_string()) })
    }

    fn never() -> Confirm {
        Box::pin(std::future::pending())
    }

    /// What an enqueue does for each row of a scripted group.
    enum Step {
        Confirm(Confirm),
        EnqueueError,
        EnqueueStalls,
    }

    async fn run(
        steps: Vec<Step>,
        within: std::time::Duration,
    ) -> (Result<(), FaucetError>, RowOutcomes) {
        let mut outcomes = RowOutcomes::new();
        let limit = within;
        let result = drive_group(
            steps.into_iter().enumerate(),
            tokio::time::Instant::now() + within,
            limit,
            &mut outcomes,
            |step| async move {
                match step {
                    Step::Confirm(c) => Ok(c),
                    Step::EnqueueError => Err(FaucetError::Sink("enqueue failed".into())),
                    Step::EnqueueStalls => std::future::pending().await,
                }
            },
            |acked: bool| {
                if acked {
                    Ok(())
                } else {
                    Err(FaucetError::Sink("nack".into()))
                }
            },
            |e: String| FaucetError::Sink(format!("confirm: {e}")),
        )
        .await;
        (result, outcomes)
    }

    #[tokio::test]
    async fn a_failed_enqueue_keeps_earlier_confirmed_rows() {
        let (result, outcomes) = run(
            vec![
                Step::Confirm(confirmed(true)),
                Step::Confirm(confirmed(true)),
                Step::EnqueueError,
            ],
            std::time::Duration::from_secs(5),
        )
        .await;
        result.unwrap();
        assert!(matches!(outcomes.get(0), Some(Ok(()))));
        assert!(matches!(outcomes.get(1), Some(Ok(()))));
        assert!(matches!(outcomes.get(2), Some(Err(_))));
    }

    #[tokio::test]
    async fn a_confirm_error_does_not_stop_draining_the_rest() {
        let (result, outcomes) = run(
            vec![
                Step::Confirm(confirm_fails("channel closed")),
                Step::Confirm(confirmed(true)),
                Step::Confirm(confirmed(false)),
                Step::Confirm(confirmed(true)),
            ],
            std::time::Duration::from_secs(5),
        )
        .await;
        result.unwrap();
        assert!(
            matches!(outcomes.get(0), Some(Err(e)) if e.to_string().contains("channel closed"))
        );
        assert!(matches!(outcomes.get(1), Some(Ok(()))));
        assert!(matches!(outcomes.get(2), Some(Err(e)) if e.to_string().contains("nack")));
        assert!(matches!(outcomes.get(3), Some(Ok(()))));
    }

    #[tokio::test]
    async fn a_confirm_timeout_fails_only_unconfirmed_rows_with_a_typed_timeout() {
        let (result, mut outcomes) = run(
            vec![Step::Confirm(confirmed(true)), Step::Confirm(never())],
            std::time::Duration::from_millis(80),
        )
        .await;
        let err = result.unwrap_err();
        assert!(matches!(err, FaucetError::Timeout { .. }), "{err:?}");
        outcomes.fail_undecided(0..2, &err, "rabbitmq");
        let rows = outcomes.into_rows(2, "rabbitmq");
        assert!(rows[0].is_ok(), "{:?}", rows[0]);
        assert!(
            matches!(rows[1], Err(FaucetError::Timeout { .. })),
            "{:?}",
            rows[1]
        );
    }

    #[tokio::test]
    async fn confirmed_rows_are_decided_as_they_arrive() {
        // The second enqueue stalls forever: the first row's confirm was
        // already ready and is decided before it.
        let (result, outcomes) = run(
            vec![
                Step::Confirm(confirmed(true)),
                Step::EnqueueStalls,
                Step::Confirm(confirmed(true)),
            ],
            std::time::Duration::from_millis(80),
        )
        .await;
        assert!(matches!(result, Err(FaucetError::Timeout { .. })));
        assert!(matches!(outcomes.get(0), Some(Ok(()))));
        assert!(matches!(
            outcomes.get(1),
            Some(Err(FaucetError::Timeout { .. }))
        ));
        assert!(!outcomes.is_decided(2), "never enqueued");
    }

    #[tokio::test]
    async fn bounded_setup_times_out_a_pending_future() {
        let err = bounded_setup(
            std::time::Duration::from_millis(30),
            std::future::pending::<Result<(), FaucetError>>(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, FaucetError::Timeout { ref operation, .. } if operation == "rabbitmq connect")
        );
    }

    #[tokio::test]
    async fn bounded_setup_passes_through_the_inner_error() {
        let err = bounded_setup(std::time::Duration::from_secs(5), async {
            Err::<(), _>(FaucetError::Sink("channel refused".into()))
        })
        .await
        .unwrap_err();
        assert!(matches!(err, FaucetError::Sink(m) if m == "channel refused"));
        assert_eq!(
            bounded_setup(std::time::Duration::from_secs(5), async {
                Ok::<_, FaucetError>(7)
            })
            .await
            .unwrap(),
            7
        );
    }

    /// A slow earlier step does not shorten the window of a later one: each
    /// `bounded_setup` starts its own.
    #[tokio::test]
    async fn a_slow_connect_does_not_starve_channel_setup() {
        let window = std::time::Duration::from_millis(200);
        #[allow(clippy::disallowed_methods)] // test: stands in for a slow connect
        tokio::time::sleep(std::time::Duration::from_millis(180)).await;
        bounded_setup(window, async {
            #[allow(clippy::disallowed_methods)] // test: a setup step nearly as long as the window
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            Ok::<_, FaucetError>(())
        })
        .await
        .expect("the setup step has its own full window");
    }
}
