//! The DynamoDB `Sink` implementation: plan → `BatchWriteItem` chunks with
//! unprocessed-item retry, per-item isolation on validation failures, and
//! conditional item-by-item writes.

use crate::config::{DynamoDbSinkConfig, OnConditionFailure};
use crate::plan::{Op, OpKind, chunk_ops, plan_as, request_canon};
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::types::AttributeValue;
use faucet_common_dynamodb::{
    ErrorClass, KeyAttribute, classify_error, json_to_attribute, key_schema, sdk_error_parts,
};
use faucet_core::driver::{DriverSink, PageWrite, RowPolicy, SinkDriver};
use faucet_core::io::{CallContext, CallSlot};
use faucet_core::{FaucetError, RowOutcome, WriteMode};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};

/// What a successful op did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Applied {
    /// The item was written or deleted.
    Written,
    /// A failed condition was skipped by `on_condition_failure: skip`: the
    /// destination was not changed.
    Skipped,
}

/// Per-op outcome; the message is copied onto every row the op stands for.
type OpOutcome = (Vec<usize>, Result<Applied, String>);

const WRITE_MODES: &[WriteMode] = &[WriteMode::Append, WriteMode::Upsert, WriteMode::Delete];

/// Split a chunk into ops DynamoDB processed and ops it returned unprocessed.
/// Pure.
pub(crate) fn split_unprocessed(
    pending: Vec<Op>,
    unprocessed: &HashSet<String>,
) -> (Vec<Op>, Vec<Op>) {
    pending
        .into_iter()
        .partition(|op| !unprocessed.contains(&op.canon))
}

/// Check that a keyed `write_mode`'s `key` names exactly the table key. Pure.
pub(crate) fn check_key(configured: &[String], table: &[String]) -> Result<(), FaucetError> {
    let a: HashSet<&String> = configured.iter().collect();
    let b: HashSet<&String> = table.iter().collect();
    if a == b {
        Ok(())
    } else {
        Err(FaucetError::Config(format!(
            "dynamodb sink: key {configured:?} must equal the table key schema {table:?} \
             (writes always address the primary key)"
        )))
    }
}

/// Rows that were skipped by a failed condition, and rows coalesced into
/// another row's op, in a page of `offered` rows: `(skipped, coalesced)`
/// given how many rows were written. Pure.
pub(crate) fn skipped_rows(ops: &[OpOutcome]) -> usize {
    ops.iter()
        .filter(|(_, r)| matches!(r, Ok(Applied::Skipped)))
        .map(|(rows, _)| rows.len())
        .sum()
}

/// The accounting of the ops that succeeded: one accepted row per written op,
/// the other rows of a written op coalesced into it, and the rows of a skipped
/// op (a failed condition under `skip`) skipped, not written. Pure.
pub(crate) fn op_report(ops: &[OpOutcome]) -> faucet_core::WriteReport {
    let mut written = 0usize;
    let mut coalesced = 0usize;
    for (rows, result) in ops {
        if matches!(result, Ok(Applied::Written)) {
            written += 1;
            coalesced += rows.len().saturating_sub(1);
        }
    }
    faucet_core::WriteReport::accepted(written)
        .with_coalesced(coalesced)
        .with_skipped(skipped_rows(ops))
}

/// Spread op outcomes onto rows and merge with the planning failures.
pub(crate) fn row_outcomes(
    len: usize,
    mut failures: BTreeMap<usize, FaucetError>,
    ops: Vec<OpOutcome>,
) -> Vec<RowOutcome> {
    let mut by_row: HashMap<usize, Result<Applied, String>> = HashMap::new();
    for (rows, result) in ops {
        for r in rows {
            by_row.insert(r, result.clone());
        }
    }
    (0..len)
        .map(|i| {
            if let Some(e) = failures.remove(&i) {
                return Err(e);
            }
            match by_row.remove(&i) {
                Some(Err(m)) => Err(FaucetError::Sink(m)),
                _ => Ok(()),
            }
        })
        .collect()
}

/// `outcomes` plus every op in `pending` failed with `error` (the call context
/// ran out before they were confirmed).
fn fail_all(mut outcomes: Vec<OpOutcome>, pending: Vec<Op>, error: &FaucetError) -> Vec<OpOutcome> {
    let msg = error.to_string();
    outcomes.extend(pending.into_iter().map(|op| (op.rows, Err(msg.clone()))));
    outcomes
}

/// Amazon DynamoDB sink. See the crate README for semantics.
pub struct DynamoDbSink {
    inner: DriverSink<DynamoDbDriver>,
}

/// The connector's I/O primitives (RFC 0014).
pub(crate) struct DynamoDbDriver {
    config: DynamoDbSinkConfig,
    client: Client,
    keys: tokio::sync::OnceCell<(Vec<KeyAttribute>, Vec<String>)>,
    names: Option<HashMap<String, String>>,
    values: Option<HashMap<String, AttributeValue>>,
}

impl DynamoDbSink {
    /// Create a new DynamoDB sink. Validates the config and builds the client
    /// (no network I/O; the table key schema is read on first write).
    pub async fn new(config: DynamoDbSinkConfig) -> Result<Self, FaucetError> {
        Ok(Self {
            inner: DriverSink::new(DynamoDbDriver::new(config).await?),
        })
    }
}

#[faucet_core::async_trait]
impl faucet_core::Sink for DynamoDbSink {
    faucet_core::forward_sink!(inner);
}

impl DynamoDbDriver {
    async fn new(config: DynamoDbSinkConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let client = faucet_common_dynamodb::build_client(
            config.region.as_deref(),
            config.endpoint_url.as_deref(),
            &config.credentials,
        )
        .await?;
        let names = (!config.expression_attribute_names.is_empty()).then(|| {
            config
                .expression_attribute_names
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        });
        let values = (!config.expression_attribute_values.is_empty()).then(|| {
            config
                .expression_attribute_values
                .iter()
                .map(|(k, v)| (k.clone(), json_to_attribute(v)))
                .collect()
        });
        Ok(Self {
            config,
            client,
            keys: tokio::sync::OnceCell::new(),
            names,
            values,
        })
    }

    async fn describe(
        &self,
        calls: &CallSlot,
    ) -> Result<aws_sdk_dynamodb::types::TableDescription, FaucetError> {
        let what = format!("DescribeTable '{}'", self.config.table_name);
        let out = self
            .config
            .retry
            .run_in(
                &calls.get(),
                "describe_table",
                &what,
                FaucetError::Sink,
                || async move {
                    self.client
                        .describe_table()
                        .table_name(&self.config.table_name)
                        .send()
                        .await
                        .map_err(|e| sdk_error_parts(&e))
                },
            )
            .await?;
        out.table().cloned().ok_or_else(|| {
            FaucetError::Sink(format!(
                "dynamodb: DescribeTable '{}' returned no table",
                self.config.table_name
            ))
        })
    }

    /// The table key (partition key first) with its declared types, plus the names; read once.
    async fn table_keys(
        &self,
        calls: &CallSlot,
    ) -> Result<(&[KeyAttribute], &[String]), FaucetError> {
        let (keys, names) = self
            .keys
            .get_or_try_init(|| async {
                let desc = Box::pin(self.describe(calls)).await?;
                let keys = key_schema(&desc)?;
                let names: Vec<String> = keys.iter().map(|k| k.name.clone()).collect();
                if matches!(
                    self.config.write.write_mode,
                    WriteMode::Upsert | WriteMode::Delete
                ) {
                    check_key(&self.config.write.key, &names)?;
                }
                Ok::<_, FaucetError>((keys, names))
            })
            .await?;
        Ok((keys, names))
    }

    /// [`Self::single_write`] with a request failure reported against the op's
    /// rows, so a page never loses the outcomes of rows that already landed.
    async fn single_write_outcome(&self, calls: &CallSlot, op: &Op) -> Result<Applied, String> {
        match Box::pin(self.single_write(calls, op)).await {
            Ok(result) => result,
            Err(e) => Err(e.to_string()),
        }
    }

    /// Write one op item-by-item (conditional writes, validation isolation).
    /// `Ok(Err)` is a per-row failure; the outer `Err` a request failure.
    async fn single_write(
        &self,
        calls: &CallSlot,
        op: &Op,
    ) -> Result<Result<Applied, String>, FaucetError> {
        let table = &self.config.table_name;
        let what = format!("write to '{table}'");
        let on_fail = self.config.on_condition_failure;
        let conditional = self.config.condition_expression.is_some();
        let ambiguous = std::sync::atomic::AtomicBool::new(false);
        let ambiguous = &ambiguous;
        self.config
            .retry
            .run_in(
                &calls.get(),
                "write",
                &what,
                FaucetError::Sink,
                || async move {
                    let sent = match &op.kind {
                        OpKind::Put(item) => self
                            .client
                            .put_item()
                            .table_name(table)
                            .set_item(Some(item.clone()))
                            .set_condition_expression(self.config.condition_expression.clone())
                            .set_expression_attribute_names(self.names.clone())
                            .set_expression_attribute_values(self.values.clone())
                            .customize()
                            .config_override(sdk_retries(!conditional))
                            .send()
                            .await
                            .map(|_| ())
                            .map_err(|e| sdk_error_parts(&e)),
                        OpKind::Delete(key) => self
                            .client
                            .delete_item()
                            .table_name(table)
                            .set_key(Some(key.clone()))
                            .set_condition_expression(self.config.condition_expression.clone())
                            .set_expression_attribute_names(self.names.clone())
                            .set_expression_attribute_values(self.values.clone())
                            .customize()
                            .config_override(sdk_retries(!conditional))
                            .send()
                            .await
                            .map(|_| ())
                            .map_err(|e| sdk_error_parts(&e)),
                    };
                    if matches!(&sent, Err((code, _)) if outcome_unknown(code.as_deref())) {
                        ambiguous.store(true, std::sync::atomic::Ordering::Relaxed);
                    } else if is_condition_failure(&sent)
                        && ambiguous.load(std::sync::atomic::Ordering::Relaxed)
                    {
                        // An earlier attempt of this write may have been applied
                        // (its answer was lost), and that is what failed the
                        // condition now. Absence of a put item or a deleted key
                        // proves nothing about which write did it, so this is
                        // never read back and never skipped: it stays unknown.
                        return Ok(Err(
                            "dynamodb: the condition failed after an attempt whose \
                             outcome was unknown; whether this write applied cannot be \
                             determined"
                                .to_string(),
                        ));
                    }
                    classify_single(sent, on_fail)
                },
            )
            .await
    }

    /// Send one chunk, retrying unprocessed items; a validation failure falls
    /// back to item-by-item writes so only the bad rows fail.
    async fn batch_chunk(
        &self,
        calls: &CallSlot,
        ops: Vec<Op>,
        keys: &[String],
    ) -> Result<Vec<OpOutcome>, FaucetError> {
        let table = &self.config.table_name;
        let retry = self.config.retry;
        let mut pending = ops;
        let mut outcomes: Vec<OpOutcome> = Vec::new();
        let mut attempt = 0u32;
        let ctx = calls.get();
        loop {
            // Each attempt builds its requests from the pending ops once (the
            // SDK takes them by value); no second copy is kept alongside.
            let pending_ref = &pending;
            let sent = ctx
                .call("batch_write", || async move {
                    let requests: Vec<_> = pending_ref.iter().map(Op::write_request).collect();
                    Ok(self
                        .client
                        .batch_write_item()
                        .request_items(table.clone(), requests)
                        .send()
                        .await)
                })
                .await;
            let sent = match sent {
                Ok(sent) => sent,
                Err(spent) => return Ok(fail_all(outcomes, pending, &spent)),
            };
            match sent {
                Ok(out) => {
                    let unprocessed: HashSet<String> = out
                        .unprocessed_items()
                        .and_then(|m| m.get(table))
                        .map(|reqs| reqs.iter().filter_map(|r| request_canon(r, keys)).collect())
                        .unwrap_or_default();
                    let (done, left) = split_unprocessed(pending, &unprocessed);
                    outcomes.extend(done.into_iter().map(|op| (op.rows, Ok(Applied::Written))));
                    if left.is_empty() {
                        return Ok(outcomes);
                    }
                    if attempt >= retry.max_retries {
                        let msg = format!(
                            "dynamodb: item still unprocessed after {} BatchWriteItem attempts \
                             (throttled)",
                            attempt + 1
                        );
                        outcomes.extend(left.into_iter().map(|op| (op.rows, Err(msg.clone()))));
                        return Ok(outcomes);
                    }
                    tracing::debug!(table = %table, unprocessed = left.len(), attempt,
                        "dynamodb: retrying unprocessed items");
                    if let Err(spent) = ctx.wait(retry.delay(attempt)).await {
                        return Ok(fail_all(outcomes, left, &spent));
                    }
                    attempt += 1;
                    pending = left;
                }
                Err(e) => {
                    let (code, message) = sdk_error_parts(&e);
                    if code.as_deref() == Some("ValidationException") {
                        tracing::debug!(table = %table, error = %message,
                            "dynamodb: batch rejected; isolating rows");
                        for op in pending {
                            let result = Box::pin(self.single_write_outcome(calls, &op)).await;
                            outcomes.push((op.rows, result));
                        }
                        return Ok(outcomes);
                    }
                    let class = classify_error(code.as_deref());
                    if class == ErrorClass::Fatal || attempt >= retry.max_retries {
                        let msg = format!(
                            "dynamodb: BatchWriteItem to '{table}' failed after {} attempt(s): \
                             {message}",
                            attempt + 1
                        );
                        outcomes.extend(pending.into_iter().map(|op| (op.rows, Err(msg.clone()))));
                        return Ok(outcomes);
                    }
                    if let Err(spent) = ctx.wait(retry.delay(attempt)).await {
                        return Ok(fail_all(outcomes, pending, &spent));
                    }
                    attempt += 1;
                }
            }
        }
    }

    /// Apply planned ops with bounded concurrency.
    async fn execute(
        &self,
        calls: &CallSlot,
        ops: Vec<Op>,
        keys: &[String],
    ) -> Result<Vec<OpOutcome>, FaucetError> {
        use futures::StreamExt;
        let mut outcomes = Vec::with_capacity(ops.len());
        if self.config.condition_expression.is_some() {
            // Each key is a chain: its ops run strictly in page order, every
            // condition evaluated against what the previous op left. Chains of
            // different keys run concurrently. A failed condition does not stop
            // its chain: every op has its own row and its own outcome.
            let mut stream =
                futures::stream::iter(chains(ops).into_iter().map(|chain| async move {
                    let mut done = Vec::with_capacity(chain.len());
                    for op in chain {
                        let result = self.single_write_outcome(calls, &op).await;
                        done.push((op.rows, result));
                    }
                    done
                }))
                .buffer_unordered(self.config.concurrency);
            while let Some(r) = stream.next().await {
                outcomes.extend(r);
            }
            return Ok(outcomes);
        }
        let chunks = chunk_ops(ops, self.config.items_per_request());
        let mut stream = futures::stream::iter(
            chunks
                .into_iter()
                .map(|c| Box::pin(self.batch_chunk(calls, c, keys))),
        )
        .buffer_unordered(self.config.concurrency);
        while let Some(r) = stream.next().await {
            outcomes.extend(r?);
        }
        Ok(outcomes)
    }
}

/// Group ops by key, keeping page order inside each chain and first-seen order
/// between chains. Pure.
pub(crate) fn chains(ops: Vec<Op>) -> Vec<Vec<Op>> {
    let mut slot: HashMap<String, usize> = HashMap::new();
    let mut out: Vec<Vec<Op>> = Vec::new();
    for op in ops {
        match slot.get(&op.canon) {
            Some(&i) => out[i].push(op),
            None => {
                slot.insert(op.canon.clone(), out.len());
                out.push(vec![op]);
            }
        }
    }
    out
}

/// Map a single-item write result: a failed condition per
/// `on_condition_failure`, a validation error as a row failure, anything
/// else back to the retry loop.
fn is_condition_failure(sent: &Result<(), (Option<String>, String)>) -> bool {
    matches!(sent, Err((Some(code), _)) if code == "ConditionalCheckFailedException")
}

pub(crate) fn classify_single(
    sent: Result<(), (Option<String>, String)>,
    on_fail: OnConditionFailure,
) -> Result<Result<Applied, String>, (Option<String>, String)> {
    match sent {
        Ok(()) => Ok(Ok(Applied::Written)),
        Err((Some(code), message)) if code == "ConditionalCheckFailedException" => {
            Ok(match on_fail {
                OnConditionFailure::Skip => Ok(Applied::Skipped),
                OnConditionFailure::Fail => {
                    Err(format!("dynamodb: condition_expression not met: {message}"))
                }
            })
        }
        Err((Some(code), message)) if code == "ValidationException" => {
            Ok(Err(format!("dynamodb: item rejected: {message}")))
        }
        Err(other) => Err(other),
    }
}

/// A per-request override: a conditional write gets no SDK-level retries, so
/// only `classify_single` decides whether it is resent.
fn sdk_retries(enabled: bool) -> aws_sdk_dynamodb::config::Builder {
    let builder = aws_sdk_dynamodb::config::Builder::default();
    if enabled {
        builder
    } else {
        builder.retry_config(aws_sdk_dynamodb::config::retry::RetryConfig::disabled())
    }
}

/// Whether a failed request may still have been applied: a transport failure
/// with no service answer, or an internal server error. A retry of such a
/// conditional write is read back when its condition then fails.
fn outcome_unknown(code: Option<&str>) -> bool {
    matches!(code, None | Some("InternalServerError" | "InternalFailure"))
}

#[faucet_core::async_trait]
impl SinkDriver for DynamoDbDriver {
    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    fn call_context(&self) -> CallContext {
        CallContext::new()
    }

    async fn write(
        &self,
        calls: &CallSlot,
        records: &[Value],
        policy: RowPolicy,
    ) -> Result<PageWrite, FaucetError> {
        match policy {
            RowPolicy::PerRow => {
                let (outcomes, report) = self.write_rows(calls, records).await?;
                let mut write = PageWrite::from_outcomes(outcomes);
                write.report = report;
                Ok(write)
            }
            _ => Ok(PageWrite::reported(
                self.write_records(calls, records).await?,
            )),
        }
    }

    fn write_modes(&self) -> &'static [WriteMode] {
        WRITE_MODES
    }

    fn dedups_by_key(&self) -> bool {
        self.config.write.dedups_by_key()
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(DynamoDbSinkConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "dynamodb"
    }

    fn dataset_uri(&self) -> String {
        format!(
            "dynamodb://{}/{}",
            self.config.region.as_deref().unwrap_or("default"),
            self.config.table_name
        )
    }

    /// Side-effect-free probe: `DescribeTable` (and the key check for keyed
    /// write modes). Nothing is written.
    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::CheckContext,
    ) -> Result<faucet_core::CheckReport, FaucetError> {
        use faucet_core::{CheckReport, Probe};
        let start = std::time::Instant::now();
        let probe = match tokio::time::timeout(ctx.timeout, self.table_keys(calls)).await {
            Err(_) => Probe::fail("describe_table", start.elapsed(), "timed out"),
            Ok(Ok(_)) => Probe::pass("describe_table", start.elapsed()),
            Ok(Err(e)) => Probe::fail("describe_table", start.elapsed(), e.to_string()),
        };
        Ok(CheckReport::single(probe))
    }
}

impl DynamoDbDriver {
    async fn write_records(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        if records.is_empty() {
            return Ok(faucet_core::WriteReport::accepted(0));
        }
        let (keys, names) = self.table_keys(calls).await?;
        let planned = plan_as(
            records,
            &self.config.write,
            keys,
            self.config.value_format,
            self.config.condition_expression.is_some(),
        );
        if let Some((row, e)) = planned.failures.iter().next() {
            return Err(FaucetError::Sink(format!(
                "dynamodb: row {row} of {}: {e}",
                records.len()
            )));
        }
        let outcomes = self.execute(calls, planned.ops, names).await?;
        let report = op_report(&outcomes);
        let failed: Vec<&String> = outcomes
            .iter()
            .filter_map(|(_, r)| r.as_ref().err())
            .collect();
        if let Some(first) = failed.first() {
            return Err(FaucetError::Sink(format!(
                "dynamodb: {} write(s) failed (first: {first})",
                failed.len()
            )));
        }
        tracing::debug!(table = %self.config.table_name, records = records.len(),
            "dynamodb sink write complete");
        Ok(report)
    }

    /// Per-row outcomes: unkeyed / non-object / oversized rows, items
    /// DynamoDB rejects as invalid, items still unprocessed after the retry
    /// budget and (with `on_condition_failure: fail`) failed conditions come
    /// back as `Err` rows for the DLQ, and so does a request that fails for
    /// good — its rows only, so rows another request committed stay `Ok`. The
    /// outer `Err` means nothing was sent.
    async fn write_rows(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<(Vec<RowOutcome>, faucet_core::WriteReport), FaucetError> {
        if records.is_empty() {
            return Ok((Vec::new(), faucet_core::WriteReport::accepted(0)));
        }
        let (keys, names) = self.table_keys(calls).await?;
        let planned = plan_as(
            records,
            &self.config.write,
            keys,
            self.config.value_format,
            self.config.condition_expression.is_some(),
        );
        let outcomes = self.execute(calls, planned.ops, names).await?;
        let report = op_report(&outcomes);
        Ok((
            row_outcomes(records.len(), planned.failures, outcomes),
            report,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use faucet_core::Sink as _;
    use serde_json::json;

    /// The value-fidelity corpus (#885) through the attribute-value
    /// conversion this sink writes items through. DynamoDB numbers have no negative zero.
    #[test]
    fn the_fidelity_corpus_encodes_unchanged() {
        use faucet_conformance::fidelity;
        let sent = fidelity::corpus();
        let landed: Vec<serde_json::Value> = sent
            .iter()
            .map(|r| {
                let item = faucet_common_dynamodb::json_to_item(r).unwrap();
                faucet_common_dynamodb::item_to_json(&item).unwrap()
            })
            .collect();
        fidelity::assert_round_trip(
            &sent,
            &landed,
            fidelity::Tolerance::exact().skipping("negative_zero"),
        );
    }

    fn op(canon: &str, rows: Vec<usize>) -> Op {
        Op::new(rows, OpKind::Delete(HashMap::new()), canon.into())
    }

    #[test]
    fn unprocessed_split() {
        let set: HashSet<String> = ["b".to_string()].into();
        let (done, left) = split_unprocessed(vec![op("a", vec![0]), op("b", vec![1])], &set);
        assert_eq!(done.len(), 1);
        assert_eq!(left[0].canon, "b");
    }

    #[test]
    fn key_check() {
        let t = vec!["pk".to_string(), "sk".to_string()];
        check_key(&["sk".into(), "pk".into()], &t).unwrap();
        let e = check_key(&["pk".into()], &t).unwrap_err().to_string();
        assert!(e.contains("table key schema"), "{e}");
    }

    #[test]
    fn outcomes_spread_onto_rows() {
        let mut failures = BTreeMap::new();
        failures.insert(3, FaucetError::Sink("bad".into()));
        let out = row_outcomes(
            5,
            failures,
            vec![
                (vec![0, 2], Ok(Applied::Written)),
                (vec![1], Err("rejected".into())),
            ],
        );
        assert!(out[0].is_ok() && out[2].is_ok() && out[4].is_ok());
        assert!(
            out[1]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("rejected")
        );
        assert!(out[3].as_ref().unwrap_err().to_string().contains("bad"));
    }

    #[test]
    fn single_write_classification() {
        let c = |code: &str| Err((Some(code.to_string()), "m".to_string()));
        assert_eq!(
            classify_single(Ok(()), OnConditionFailure::Fail),
            Ok(Ok(Applied::Written))
        );
        assert_eq!(
            classify_single(
                c("ConditionalCheckFailedException"),
                OnConditionFailure::Skip
            ),
            Ok(Ok(Applied::Skipped))
        );
        assert!(matches!(
            classify_single(c("ConditionalCheckFailedException"), OnConditionFailure::Fail),
            Ok(Err(m)) if m.contains("condition_expression")
        ));
        assert!(matches!(
            classify_single(c("ValidationException"), OnConditionFailure::Skip),
            Ok(Err(m)) if m.contains("rejected")
        ));
        assert!(classify_single(c("ThrottlingException"), OnConditionFailure::Skip).is_err());
        let transport = || Err((None, "connection reset".to_string()));
        assert!(classify_single(transport(), OnConditionFailure::Fail).is_err());
        assert!(classify_single(c("InternalServerError"), OnConditionFailure::Skip).is_err());
        assert!(outcome_unknown(None));
        assert!(outcome_unknown(Some("InternalServerError")));
        assert!(outcome_unknown(Some("InternalFailure")));
        assert!(!outcome_unknown(Some("ThrottlingException")));
    }

    async fn offline(mut config: DynamoDbSinkConfig) -> DynamoDbSink {
        config.endpoint_url = Some("http://127.0.0.1:1".into());
        config.region = Some("us-east-1".into());
        config.credentials = faucet_common_dynamodb::DynamoDbCredentials::AccessKey {
            access_key_id: "test".into(),
            secret_access_key: "test".into(),
            session_token: None,
        };
        config.retry.max_retries = 0;
        DynamoDbSink::new(config).await.expect("sink builds")
    }

    #[tokio::test]
    async fn identity_and_offline_failures() {
        let mut cfg = DynamoDbSinkConfig::new("orders");
        cfg.condition_expression = Some("attribute_not_exists(pk)".into());
        cfg.expression_attribute_names
            .insert("#p".into(), "pk".into());
        cfg.expression_attribute_values
            .insert(":v".into(), json!(1));
        let sink = offline(cfg).await;
        assert_eq!(sink.connector_name(), "dynamodb");
        assert_eq!(sink.dataset_uri(), "dynamodb://us-east-1/orders");
        assert_eq!(sink.supported_write_modes(), WRITE_MODES);
        assert!(!sink.dedups_by_key());
        assert!(!sink.supports_idempotent_writes());
        assert!(sink.config_schema()["properties"]["table_name"].is_object());
        assert_eq!(sink.write_batch(&[]).await.unwrap(), 0);
        assert!(sink.write_batch_partial(&[]).await.unwrap().is_empty());
        let err = sink.write_batch(&[json!({"pk": "a"})]).await.unwrap_err();
        assert!(err.to_string().contains("DescribeTable"), "{err}");
        assert!(
            sink.write_batch_partial(&[json!({"pk": "a"})])
                .await
                .is_err()
        );
        let report = sink
            .check(&faucet_core::CheckContext {
                timeout: std::time::Duration::from_secs(30),
            })
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 1);
        let report = sink
            .check(&faucet_core::CheckContext {
                timeout: std::time::Duration::from_millis(1),
            })
            .await
            .unwrap();
        assert_eq!(report.failed_count(), 1);
    }

    #[tokio::test]
    async fn new_validates_and_upsert_dedups() {
        assert!(
            DynamoDbSink::new(DynamoDbSinkConfig::new(""))
                .await
                .is_err()
        );
        let mut cfg = DynamoDbSinkConfig::new("t");
        cfg.write.write_mode = WriteMode::Upsert;
        cfg.write.key = vec!["pk".into()];
        assert!(offline(cfg).await.dedups_by_key());
    }

    use crate::test_support::{dynamo, err, ok, on};
    use wiremock::MockServer;

    const BATCH: &str = "DynamoDB_20120810.BatchWriteItem";
    const PUT: &str = "DynamoDB_20120810.PutItem";
    const DELETE: &str = "DynamoDB_20120810.DeleteItem";

    fn mock_sink(uri: &str, mut config: DynamoDbSinkConfig) -> DynamoDbSink {
        config.retry.initial_backoff_ms = 1;
        config.retry.max_backoff_ms = 2;
        let keys = tokio::sync::OnceCell::new();
        keys.set((
            vec![KeyAttribute {
                name: "pk".into(),
                role: faucet_common_dynamodb::KeyRole::Hash,
                scalar: faucet_common_dynamodb::ScalarType::String,
            }],
            vec!["pk".to_string()],
        ))
        .unwrap();
        DynamoDbSink {
            inner: DriverSink::new(DynamoDbDriver {
                config,
                client: dynamo(uri),
                keys,
                names: None,
                values: None,
            }),
        }
    }

    fn rows() -> Vec<Value> {
        vec![json!({"pk": "a"}), json!({"pk": "b"})]
    }

    fn unprocessed_b() -> Value {
        json!({"UnprocessedItems": {"t": [{"PutRequest": {"Item": {"pk": {"S": "b"}}}}]}})
    }

    #[tokio::test]
    async fn unprocessed_items_are_retried_until_accepted() {
        let server = MockServer::start().await;
        on(
            &server,
            BATCH,
            err(400, "ProvisionedThroughputExceededException"),
            1,
        )
        .await;
        on(&server, BATCH, ok(unprocessed_b()), 1).await;
        on(&server, BATCH, ok(json!({})), 1).await;
        let sink = mock_sink(&server.uri(), DynamoDbSinkConfig::new("t"));
        let out = sink.write_batch_partial(&rows()).await.unwrap();
        assert!(out.iter().all(Result::is_ok));
    }

    #[tokio::test]
    async fn items_still_unprocessed_after_the_budget_fail_their_rows() {
        let server = MockServer::start().await;
        on(&server, BATCH, ok(unprocessed_b()), 10).await;
        let mut cfg = DynamoDbSinkConfig::new("t");
        cfg.retry.max_retries = 1;
        let sink = mock_sink(&server.uri(), cfg);
        let out = sink.write_batch_partial(&rows()).await.unwrap();
        assert!(out[0].is_ok());
        assert!(
            out[1]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("unprocessed")
        );
        let e = sink.write_batch(&rows()).await.unwrap_err().to_string();
        assert!(e.contains("1 write(s) failed"), "{e}");
    }

    #[tokio::test]
    async fn request_failures_fail_their_rows() {
        let row_errors = |out: Vec<RowOutcome>| -> Vec<String> {
            out.into_iter()
                .map(|o| {
                    o.expect_err("every row of a failed request fails")
                        .to_string()
                })
                .collect()
        };
        let server = MockServer::start().await;
        on(&server, BATCH, err(400, "ResourceNotFoundException"), 1).await;
        on(&server, BATCH, err(500, "InternalServerError"), 10).await;
        let mut cfg = DynamoDbSinkConfig::new("t");
        cfg.retry.max_retries = 1;
        let sink = mock_sink(&server.uri(), cfg);
        let errs = row_errors(sink.write_batch_partial(&rows()).await.unwrap());
        assert_eq!(errs.len(), rows().len());
        assert!(
            errs.iter()
                .all(|e| e.contains("BatchWriteItem") && e.contains("1 attempt")),
            "{errs:?}"
        );
        let errs = row_errors(sink.write_batch_partial(&rows()).await.unwrap());
        assert!(errs.iter().all(|e| e.contains("2 attempt")), "{errs:?}");
        let e = sink.write_batch(&rows()).await.unwrap_err().to_string();
        assert!(e.contains("write(s) failed"), "{e}");
    }

    #[tokio::test]
    async fn validation_failures_isolate_rows() {
        let server = MockServer::start().await;
        on(&server, BATCH, err(400, "ValidationException"), 1).await;
        on(&server, PUT, ok(json!({})), 1).await;
        on(&server, PUT, err(400, "ValidationException"), 1).await;
        let sink = mock_sink(&server.uri(), DynamoDbSinkConfig::new("t"));
        let out = sink.write_batch_partial(&rows()).await.unwrap();
        assert_eq!(out.iter().filter(|o| o.is_ok()).count(), 1);
        assert!(out.iter().any(|o| {
            o.as_ref()
                .is_err_and(|e| e.to_string().contains("rejected"))
        }));

        let server = MockServer::start().await;
        on(&server, BATCH, err(400, "ValidationException"), 1).await;
        on(&server, PUT, err(400, "ResourceNotFoundException"), 1).await;
        let sink = mock_sink(&server.uri(), DynamoDbSinkConfig::new("t"));
        let out = sink.write_batch_partial(&rows()).await.unwrap();
        assert!(out.iter().all(|o| o.is_err()), "{out:?}");
    }

    #[tokio::test]
    async fn conditional_writes_go_item_by_item() {
        let server = MockServer::start().await;
        on(&server, DELETE, ok(json!({})), 1).await;
        on(
            &server,
            DELETE,
            err(400, "ConditionalCheckFailedException"),
            1,
        )
        .await;
        let mut cfg = DynamoDbSinkConfig::new("t");
        cfg.write.write_mode = WriteMode::Delete;
        cfg.write.key = vec!["pk".into()];
        cfg.condition_expression = Some("attribute_exists(pk)".into());
        let sink = mock_sink(&server.uri(), cfg.clone());
        // The second delete fails its condition and is skipped by the default
        // policy: the destination was not changed, so it is not a written row.
        let report = sink.write_batch_reported(&rows()).await.unwrap();
        assert_eq!((report.accepted, report.skipped), (1, 1), "{report:?}");

        let server = MockServer::start().await;
        on(&server, DELETE, err(400, "ResourceNotFoundException"), 2).await;
        let sink = mock_sink(&server.uri(), cfg);
        let out = sink.write_batch_partial(&rows()).await.unwrap();
        assert!(out.iter().all(|o| o.is_err()), "{out:?}");
        assert!(sink.write_batch(&rows()).await.is_err());
    }

    fn garbled() -> wiremock::ResponseTemplate {
        wiremock::ResponseTemplate::new(200)
            .insert_header("content-type", "application/x-amz-json-1.0")
            .set_body_string("{not json")
    }

    fn conditional_fail_sink(uri: &str) -> DynamoDbSink {
        let mut cfg = DynamoDbSinkConfig::new("t");
        cfg.condition_expression = Some("attribute_not_exists(pk)".into());
        cfg.on_condition_failure = OnConditionFailure::Fail;
        mock_sink(uri, cfg)
    }

    const GET: &str = "DynamoDB_20120810.GetItem";

    /// An attempt whose answer was lost followed by a failed condition: the
    /// condition may have been failed by that very attempt, and a read-back
    /// cannot tell (an absent key or an equal item proves nothing). It is a
    /// failure whatever `on_condition_failure` says, and nothing is read.
    #[tokio::test]
    async fn a_condition_failure_after_a_lost_response_stays_unknown_and_is_never_read_back() {
        for policy in [OnConditionFailure::Fail, OnConditionFailure::Skip] {
            let server = MockServer::start().await;
            on(&server, PUT, garbled(), 1).await;
            on(&server, PUT, err(400, "ConditionalCheckFailedException"), 1).await;
            let mut cfg = DynamoDbSinkConfig::new("t");
            cfg.condition_expression = Some("attribute_not_exists(pk)".into());
            cfg.on_condition_failure = policy;
            let sink = mock_sink(&server.uri(), cfg);
            let out = sink
                .write_batch_partial(&[json!({"pk": "a"})])
                .await
                .unwrap();
            let e = out[0].as_ref().unwrap_err().to_string();
            assert!(e.contains("outcome was unknown"), "{policy:?}: {e}");
            let reqs = server.received_requests().await.unwrap();
            assert!(
                reqs.iter()
                    .all(|r| r.headers.get("x-amz-target").is_none_or(|v| v != GET)),
                "no read-back"
            );
        }
    }

    #[tokio::test]
    async fn a_condition_failure_without_a_lost_response_is_not_read_back() {
        let server = MockServer::start().await;
        on(&server, PUT, err(400, "ConditionalCheckFailedException"), 1).await;
        let sink = conditional_fail_sink(&server.uri());
        let out = sink
            .write_batch_partial(&[json!({"pk": "a"})])
            .await
            .unwrap();
        assert!(out[0].is_err());
        let reqs = server.received_requests().await.unwrap();
        assert!(
            reqs.iter()
                .all(|r| r.headers.get("x-amz-target").is_none_or(|v| v != GET))
        );
    }

    #[tokio::test]
    async fn describe_without_a_table_errors() {
        let server = MockServer::start().await;
        on(&server, "DynamoDB_20120810.DescribeTable", ok(json!({})), 1).await;
        let mut sink = mock_sink(&server.uri(), DynamoDbSinkConfig::new("t"));
        sink.inner.driver_mut().keys = tokio::sync::OnceCell::new();
        let e = sink.write_batch(&rows()).await.unwrap_err().to_string();
        assert!(e.contains("returned no table"), "{e}");
    }

    #[test]
    fn chains_group_by_key_in_page_order() {
        let ops = vec![
            op("k1", vec![0]),
            op("k2", vec![1]),
            op("k1", vec![2]),
            op("k1", vec![3]),
        ];
        let c = chains(ops);
        assert_eq!(c.len(), 2);
        assert_eq!(
            c[0].iter().map(|o| o.rows[0]).collect::<Vec<_>>(),
            vec![0, 2, 3]
        );
        assert_eq!(c[1][0].rows, vec![1]);
    }

    #[test]
    fn the_report_separates_written_coalesced_and_skipped() {
        let r = op_report(&[
            (vec![0, 1, 2], Ok(Applied::Written)),
            (vec![3], Ok(Applied::Skipped)),
            (vec![4], Err("x".into())),
        ]);
        assert_eq!((r.accepted, r.coalesced, r.skipped), (1, 2, 1));
    }

    /// A conditional page names one key twice: both rows are sent, in order,
    /// each judged against what the previous one left (the create-only
    /// condition passes for the first and fails for the second), exactly as
    /// two pages would.
    #[tokio::test]
    async fn a_conditional_page_does_not_coalesce_rows_of_one_key() {
        let server = MockServer::start().await;
        on(&server, PUT, ok(json!({})), 1).await;
        on(&server, PUT, err(400, "ConditionalCheckFailedException"), 1).await;
        let mut cfg = DynamoDbSinkConfig::new("t");
        cfg.condition_expression = Some("attribute_not_exists(pk)".into());
        cfg.on_condition_failure = OnConditionFailure::Skip;
        let sink = mock_sink(&server.uri(), cfg);
        let report = sink
            .write_batch_reported(&[json!({"pk": "a", "v": 1}), json!({"pk": "a", "v": 2})])
            .await
            .unwrap();
        assert_eq!(
            (report.accepted, report.coalesced, report.skipped),
            (1, 0, 1),
            "{report:?}"
        );
        let puts = server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|r| r.headers.get("x-amz-target").is_some_and(|v| v == PUT))
            .count();
        assert_eq!(puts, 2);
    }
}
