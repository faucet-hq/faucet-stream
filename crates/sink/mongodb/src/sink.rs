//! MongoDB sink implementation.

use crate::config::MongoSinkConfig;
use async_trait::async_trait;
use faucet_core::driver::{
    CleanupDriver, CommitTokenDriver, DriverSink, PageWrite, RowPolicy, SinkDriver, StagingDriver,
};
use faucet_core::{CallSlot, FaucetError};
use futures::StreamExt;
use mongodb::Client;
use mongodb::bson::{self, Bson, Document};
use serde_json::{Map, Value};

/// Max in-flight `replace_one` / `delete_one` operations issued concurrently
/// from a single planned page. The planner has already deduped by key, so
/// every concurrent op targets a distinct key — there is no intra-batch
/// ordering hazard. A modest bound keeps round-trips overlapping without
/// flooding the connection pool.
const APPLY_CONCURRENCY: usize = 50;

/// Max `commit_transaction()` retries while the error carries the driver's
/// `UnknownTransactionCommitResult` label (the driver-recommended retry loop,
/// bounded so a partitioned primary can't wedge the pipeline forever).
const MAX_COMMIT_RETRIES: usize = 8;

/// MongoDB server error code for `NamespaceExists` (raised by
/// `create_collection` when the collection already exists — benign for the
/// idempotent pre-creation of the watermark/data collections).
const NAMESPACE_EXISTS_CODE: i32 = 48;

/// Convert a JSON object map (a key filter from
/// [`faucet_core::key_to_filter`]) into a BSON filter [`Document`].
///
/// Returns a `Sink` error if the map does not convert to a BSON document.
fn json_map_to_bson_filter(map: &Map<String, Value>) -> Result<Document, FaucetError> {
    let doc = MongoDriver::value_to_document(&Value::Object(map.clone()))?;
    for (col, v) in &doc {
        check_filter_value(col, v)?;
    }
    Ok(doc)
}

/// Refuse a key or scope value the server would read as a query operator or a
/// pattern: a document that still has a `$`-prefixed field after extended-JSON
/// conversion (`$oid`, `$date`, … have already become typed values), or a
/// regular expression / code value.
fn check_filter_value(col: &str, v: &Bson) -> Result<(), FaucetError> {
    fn reads_as_query(v: &Bson) -> bool {
        match v {
            Bson::Document(d) => d
                .iter()
                .any(|(k, v)| k.starts_with('$') || reads_as_query(v)),
            Bson::Array(a) => a.iter().any(reads_as_query),
            Bson::RegularExpression(_)
            | Bson::JavaScriptCode(_)
            | Bson::JavaScriptCodeWithScope(_) => true,
            _ => false,
        }
    }
    if reads_as_query(v) {
        return Err(FaucetError::Sink(format!(
            "MongoDB key or scope value for '{col}' would be read as a query operator or pattern; \
             only plain values can identify a document"
        )));
    }
    Ok(())
}

/// [`check_filter_value`] for a JSON value, judged after BSON conversion.
fn check_filter_json(col: &str, v: &Value) -> Result<(), FaucetError> {
    let mut m = Map::with_capacity(1);
    m.insert(col.to_string(), v.clone());
    json_map_to_bson_filter(&m).map(|_| ())
}

/// A single planned upsert/delete op, pre-converted to BSON so all conversion
/// errors surface before any write (or transaction) is issued.
enum PlannedOp {
    /// `replace_one(filter, replacement).upsert(true)`.
    Upsert(Document, Document),
    /// `delete_one(filter)`.
    Delete(Document),
}

/// The lowest wire version whose server takes the client-level `bulkWrite`
/// command (MongoDB 8.0).
const BULK_WRITE_WIRE_VERSION: i64 = 25;

/// Whether a `hello` reply advertises the client-level `bulkWrite` command.
fn hello_supports_bulk_write(reply: &Document) -> bool {
    let version = match reply.get("maxWireVersion") {
        Some(Bson::Int32(v)) => i64::from(*v),
        Some(Bson::Int64(v)) => *v,
        Some(Bson::Double(v)) => *v as i64,
        _ => 0,
    };
    version >= BULK_WRITE_WIRE_VERSION
}

/// The comparison fold for a MongoDB collection whose collation is unknown: ASCII
/// case and trailing spaces fold, and every non-ASCII key text is one token
/// (a collation may equate accented and cased letters), so keys that might be
/// equal never share a run. Conservative: it only ever cuts more runs.
pub(crate) fn mongo_fold(s: &str) -> String {
    if s.is_ascii() {
        faucet_core::write_mode::text_fold_ascii_ci(s)
    } else {
        "\u{1}non-ascii".to_string()
    }
}

/// Exact key identity: a collection on the default (binary) collation compares
/// key text byte for byte, so only identical keys share an identity and a page
/// of distinct keys stays one run.
pub(crate) fn exact_fold(s: &str) -> String {
    s.to_string()
}

/// A typed identity of a key tuple (distinct JSON types stay distinct).
fn typed_key_id(k: &faucet_core::KeyTuple) -> String {
    let values: Vec<&Value> = k.0.iter().map(|(_, v)| v).collect();
    serde_json::to_string(&values).unwrap_or_default()
}

/// Fail the keys of every plan that was never sent because an earlier command
/// failed as a whole, so a later run is never reported as written.
fn fail_unsent(
    later: impl Iterator<Item = faucet_core::WritePlan>,
    key: &[String],
    cause: &str,
    failed: &mut std::collections::HashMap<String, String>,
) {
    let msg = format!("not sent: an earlier command failed ({cause})");
    for plan in later {
        for row in &plan.upserts {
            if let Some(k) = faucet_core::write_mode::record_key(row, key) {
                failed.insert(typed_key_id(&k), msg.clone());
            }
        }
        for k in &plan.deletes {
            failed.insert(typed_key_id(k), msg.clone());
        }
    }
}

/// What applying one plan did.
struct PlanOutcome {
    applied: usize,
    /// `(op position in the plan, message)` of every refused op.
    refused: Vec<(usize, String)>,
}

/// How one failed `bulkWrite` of planned ops ends.
enum BulkFailure {
    /// The server does not take the command (the driver's version check, or
    /// the server refusing it as unknown or unsupported); nothing was written.
    Unsupported(mongodb::error::Error),
    /// The lowest op at this page-plan position that was refused, with the
    /// error a single-document write would have returned, and every refused
    /// op (position, message) so a partial result can name them all.
    Op(usize, mongodb::error::Error, Box<[(usize, String)]>),
    /// The command failed as a whole.
    Command(mongodb::error::Error),
}

/// Sort a `bulk_write` error: the lowest refused op, a server too old for
/// the command, or the command's own failure.
fn classify_bulk_error(error: mongodb::error::Error) -> BulkFailure {
    use mongodb::error::{ErrorKind, WriteFailure};
    match *error.kind {
        ErrorKind::IncompatibleServer { .. } => BulkFailure::Unsupported(error),
        ErrorKind::Command(ref c) if refuses_command(c.code) => BulkFailure::Unsupported(error),
        ErrorKind::BulkWrite(ref bulk) if !bulk.write_errors.is_empty() => {
            let Some((index, write_error)) = bulk
                .write_errors
                .iter()
                .min_by_key(|(index, _)| **index)
                .map(|(index, e)| (*index, e.clone()))
            else {
                return BulkFailure::Command(error);
            };
            let all: Vec<(usize, String)> = {
                let mut v: Vec<(usize, String)> = bulk
                    .write_errors
                    .iter()
                    .map(|(i, e)| (*i, e.message.clone()))
                    .collect();
                v.sort_by_key(|(i, _)| *i);
                v
            };
            BulkFailure::Op(
                index,
                ErrorKind::Write(WriteFailure::WriteError(write_error)).into(),
                all.into_boxed_slice(),
            )
        }
        _ => BulkFailure::Command(error),
    }
}

/// `CommandNotFound` (59) and `CommandNotSupported` (115): a server that
/// does not run `bulkWrite` although its wire version says it could.
fn refuses_command(code: i32) -> bool {
    matches!(code, 59 | 115)
}

/// The models of one planned page, in plan order.
fn bulk_models(
    namespace: &mongodb::Namespace,
    ops: Vec<PlannedOp>,
) -> (Vec<mongodb::options::WriteModel>, Vec<bool>) {
    use mongodb::options::{DeleteOneModel, ReplaceOneModel, WriteModel};
    let mut upserts = Vec::with_capacity(ops.len());
    let models = ops
        .into_iter()
        .map(|op| match op {
            PlannedOp::Upsert(filter, replacement) => {
                upserts.push(true);
                WriteModel::ReplaceOne(
                    ReplaceOneModel::builder()
                        .namespace(namespace.clone())
                        .filter(filter)
                        .replacement(replacement)
                        .upsert(true)
                        .build(),
                )
            }
            PlannedOp::Delete(filter) => {
                upserts.push(false);
                WriteModel::DeleteOne(
                    DeleteOneModel::builder()
                        .namespace(namespace.clone())
                        .filter(filter)
                        .build(),
                )
            }
        })
        .collect();
    (models, upserts)
}

/// A page fully prepared (planned + converted to BSON) **before** the
/// exactly-once transaction is opened, so no preparation failure can leave a
/// dangling transaction.
enum PreparedWrite {
    /// Append mode: the whole page as one `insert_many`.
    Append(Vec<Document>),
    /// Upsert/delete mode: the planned per-document ops.
    Planned(Vec<PlannedOp>),
}

// ---------------------------------------------------------------------------
// Exactly-once (effectively-once) helpers — pure, unit-testable functions.
// ---------------------------------------------------------------------------

/// Filter selecting the per-scope watermark document in the
/// [`_faucet_commit_token`](faucet_core::idempotency::COMMIT_TOKEN_TABLE)
/// collection. The scope is the document `_id`, so MongoDB's mandatory
/// unique index on `_id` enforces one watermark per scope for free.
fn commit_token_filter(scope: &str) -> Document {
    bson::doc! { "_id": scope }
}

/// Full watermark document `{ _id: <scope>, token: <token> }` upserted (via
/// `replace_one(upsert = true)`) inside the same transaction as the page's
/// data writes. The token is **opaque** — it may contain `#` + JSON payload —
/// and is stored/returned verbatim, never parsed.
fn commit_token_doc(scope: &str, token: &str) -> Document {
    bson::doc! {
        "_id": scope,
        faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL: token,
    }
}

/// Extract the opaque token string from a watermark document read back by
/// [`last_committed_token`](faucet_core::Sink::last_committed_token).
///
/// A missing or non-string `token` field means the watermark collection was
/// tampered with (or written by something other than this sink) — surface a
/// typed error rather than silently treating the scope as uncommitted, which
/// would replay pages and duplicate data.
fn token_from_commit_doc(doc: &Document) -> Result<String, FaucetError> {
    match doc.get(faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL) {
        Some(Bson::String(s)) => Ok(s.clone()),
        Some(other) => Err(FaucetError::Sink(format!(
            "malformed watermark document in '{}': expected a string '{}' field, got {other:?}",
            faucet_core::idempotency::COMMIT_TOKEN_TABLE,
            faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL,
        ))),
        None => Err(FaucetError::Sink(format!(
            "malformed watermark document in '{}': missing the '{}' field",
            faucet_core::idempotency::COMMIT_TOKEN_TABLE,
            faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL,
        ))),
    }
}

/// True when a server error message indicates the deployment does not support
/// multi-document transactions — i.e. a standalone `mongod` (transactions
/// require a replica set or sharded cluster).
///
/// The canonical standalone-server message is
/// `"Transaction numbers are only allowed on a replica set member or mongos"`
/// (code 20, `IllegalOperation`). The Rust driver *rewrites* that exact server
/// errmsg into `"This MongoDB deployment does not support retryable writes"`
/// when rendering the error, so both phrasings are matched; older/alternate
/// builds phrase it as `"Transactions are not supported"`. Matched
/// case-insensitively over the rendered error string so the predicate stays
/// pure and unit-testable.
fn is_transactions_unsupported(message: &str) -> bool {
    let m = message.to_ascii_lowercase();
    m.contains("transaction numbers are only allowed on a replica set member or mongos")
        || m.contains("does not support retryable writes")
        || m.contains("transactions are not supported")
}

/// Map a driver error raised while starting or executing a transaction to a
/// typed [`FaucetError`]. A standalone-server "transactions unavailable"
/// failure gets a self-explanatory message (the config error is the
/// deployment topology, not the data); everything else keeps the original
/// context + driver message.
fn classify_transaction_error(context: &str, message: &str) -> FaucetError {
    if is_transactions_unsupported(message) {
        FaucetError::Sink(format!(
            "mongodb exactly-once (write_batch_idempotent) requires a replica set or sharded \
             cluster — transactions are unavailable on a standalone server: {message}"
        ))
    } else {
        FaucetError::Sink(format!("{context}: {message}"))
    }
}

/// True when a `create_collection` command error code means "already exists"
/// (`NamespaceExists`, code 48) — benign for idempotent pre-creation.
fn is_namespace_exists_code(code: Option<i32>) -> bool {
    code == Some(NAMESPACE_EXISTS_CODE)
}

/// Extract the server command error code from a driver error, if any.
fn command_error_code(e: &mongodb::error::Error) -> Option<i32> {
    match e.kind.as_ref() {
        mongodb::error::ErrorKind::Command(c) => Some(c.code),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Scoped cleanup (#478) — pure filter construction.
// ---------------------------------------------------------------------------

/// Ceiling on the serialized size of the scoped-cleanup `delete_many` filter.
///
/// The written-key set goes into the filter as a single `$nin` / `$nor` clause,
/// and that clause **cannot be chunked**: splitting it would make each chunk
/// delete the keys the other chunks kept — i.e. delete documents this run
/// actually wrote. So a filter too large for one command has to be refused, not
/// split. MongoDB rejects any command document above `maxBsonObjectSize`
/// (16 MiB); we cut off at half of that, leaving room for the `delete` command
/// envelope the driver wraps around the filter.
const MAX_CLEANUP_FILTER_BYTES: usize = 8 * 1024 * 1024;

/// Refuse a cleanup filter the server would reject, naming the ceiling and the
/// way out.
///
/// Issuing it anyway would surface as a driver error that says nothing about how
/// to fix it — and the natural workaround (split the keys across several
/// deletes) is unsafe here, so the ceiling is a hard stop rather than a hint.
fn check_cleanup_filter_size(filter_bytes: usize, written_keys: usize) -> Result<(), FaucetError> {
    if filter_bytes <= MAX_CLEANUP_FILTER_BYTES {
        return Ok(());
    }
    Err(FaucetError::Sink(format!(
        "cleanup: the delete filter for {written_keys} written keys serializes to \
         {filter_bytes} bytes, over this sink's ceiling of {MAX_CLEANUP_FILTER_BYTES} bytes \
         (MongoDB rejects any command document above its 16 MiB limit, and the written-key set \
         cannot be split across several deletes without deleting documents this run wrote). \
         Nothing was deleted — narrow the completeness claim so fewer documents fall inside one \
         scope."
    )))
}

/// Verify every accumulated key tuple is addressed by the same fields, in the
/// same order, as the sink's configured `key`.
///
/// The cleanup deletes everything in the scope that is *not* in this set, so a
/// tuple naming a different field would make a written document look unwritten
/// — and delete it. The pipeline builds the tuples from the sink's own `key`, so
/// a mismatch is an internal invariant violation; it is checked anyway because
/// the cost is a few string comparisons and the failure mode is data loss.
fn check_key_alignment(key: &[String], seen: &[faucet_core::KeyTuple]) -> Result<(), FaucetError> {
    for kt in seen {
        let aligned = kt.0.len() == key.len() && kt.0.iter().zip(key).all(|((c, _), k)| c == k);
        if !aligned {
            let got: Vec<&str> = kt.0.iter().map(|(c, _)| c.as_str()).collect();
            return Err(FaucetError::Sink(format!(
                "cleanup: a written-key tuple is keyed by {got:?} but the sink's key is {key:?} \
                 — refusing to delete, because a mismatched key makes written documents look \
                 unwritten"
            )));
        }
    }
    Ok(())
}

/// What one `insert_many` call of `n` documents did, given its rejected
/// `(index, message)` pairs: the batch positions that failed, and how many
/// leading positions are settled (inserted or failed). An unordered insert
/// settles the whole batch; an ordered one stops at its first rejection, so
/// only the documents up to and including it are settled and the caller
/// re-sends the rest.
struct InsertStep {
    failed: Vec<(usize, String)>,
    consumed: usize,
}

/// A driver error as a [`FaucetError::Sink`] prefixed with `context`.
fn sink_err(context: &'static str) -> impl FnOnce(mongodb::error::Error) -> FaucetError {
    move |e| FaucetError::Sink(format!("{context}: {e}"))
}

/// A transaction error classified by [`classify_transaction_error`].
fn txn_err(context: &'static str) -> impl FnOnce(mongodb::error::Error) -> FaucetError {
    move |e| classify_transaction_error(context, &e.to_string())
}

/// Log the failure of a best-effort step that must not fail the write.
fn ignore_error<T>(what: &str, result: mongodb::error::Result<T>) {
    if let Err(e) = result {
        tracing::debug!(error = %e, "{what}");
    }
}

/// Whether a failed commit is re-tried: only while its outcome is unknown
/// (an `UnknownTransactionCommitResult`, e.g. a primary failover mid-commit),
/// and at most [`MAX_COMMIT_RETRIES`] times — the driver-recommended retry.
fn retry_commit(error: &impl std::fmt::Display, unknown: bool, attempt: &mut usize) -> bool {
    if !unknown || *attempt >= MAX_COMMIT_RETRIES {
        return false;
    }
    *attempt += 1;
    tracing::warn!(attempt = *attempt, error = %error, "commit outcome unknown; retrying commit");
    true
}

/// The outcome of an `insert_partial` call that ended with an insert whose
/// outcome is unknown (a call the context cut short, or a batch whose
/// re-sends all failed without per-document errors): the server may have
/// applied it, so an outer `Err` — "nothing committed" under the per-row
/// contract — would be untrue. Every pending document fails per row instead.
fn outcome_unknown(
    e: impl std::fmt::Display,
    pending: &[(usize, Document)],
    mut outcomes: Vec<faucet_core::RowOutcome>,
) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
    for (i, _) in pending {
        outcomes[*i] = Err(FaucetError::Sink(format!(
            "MongoDB insert_many failed (the document may have been inserted): {e}"
        )));
    }
    Ok(outcomes)
}

/// Whether a failed `insert_many` provably never reached the server: the
/// driver refused it (an invalid or oversized document) or found no server
/// to send it to. Any other failure may follow an applied insert.
fn never_sent(e: &mongodb::error::Error) -> bool {
    matches!(
        e.kind.as_ref(),
        mongodb::error::ErrorKind::InvalidArgument { .. }
            | mongodb::error::ErrorKind::BsonSerialization(_)
            | mongodb::error::ErrorKind::ServerSelection { .. }
    )
}

/// Whether the driver refused a document of the batch before sending it (an
/// invalid or oversized document): re-sending cannot succeed, so the batch is
/// split to find the offending document instead.
fn refused_document(e: &mongodb::error::Error) -> bool {
    matches!(
        e.kind.as_ref(),
        mongodb::error::ErrorKind::InvalidArgument { .. }
            | mongodb::error::ErrorKind::BsonSerialization(_)
    )
}

/// How many times [`insert_partial`](MongoSink) re-sends a batch whose
/// `insert_many` failed without per-document write errors.
const INSERT_RESENDS: u32 = 3;

/// MongoDB's duplicate-key error code.
const DUPLICATE_KEY: i32 = 11000;

/// Rejected batch positions with the server's message.
type Rejections = Vec<(usize, String)>;

/// Split the rejections of an `insert_many` (`(index, code, message)`) into
/// `(candidates, others)`. On a re-sent batch a duplicate key on a document
/// whose `_id` this sink generated may mean the document landed in an earlier
/// attempt — or that it collided on another unique index and never landed —
/// so it is a candidate for a read-back. Every other rejection is a failure.
fn resend_duplicates(
    rejected: Vec<(usize, i32, String)>,
    resent: bool,
    generated_id: impl Fn(usize) -> bool,
) -> (Rejections, Rejections) {
    let (candidates, others): (Vec<_>, Vec<_>) = rejected
        .into_iter()
        .partition(|(pos, code, _)| resent && *code == DUPLICATE_KEY && generated_id(*pos));
    let strip = |v: Vec<(usize, i32, String)>| v.into_iter().map(|(p, _, m)| (p, m)).collect();
    (strip(candidates), strip(others))
}

/// Settle the read-back candidates of a re-sent batch: a candidate whose
/// generated `_id` was `found` in the collection landed in an earlier attempt;
/// one that was not is a real rejection (it collided on another unique index).
/// When the read-back itself failed, every candidate stays a rejection — a
/// possible DLQ duplicate, never a row counted written that is not. Returns
/// `(rejected, landed positions)`.
fn settle_candidates(
    candidates: Vec<(usize, String)>,
    mut rejected: Vec<(usize, String)>,
    found: Result<&std::collections::HashSet<usize>, &FaucetError>,
) -> (Vec<(usize, String)>, std::collections::HashSet<usize>) {
    let mut landed = std::collections::HashSet::new();
    for (pos, msg) in candidates {
        match found {
            Ok(found) if found.contains(&pos) => {
                landed.insert(pos);
            }
            Ok(_) => rejected.push((pos, msg)),
            Err(e) => rejected.push((
                pos,
                format!("MongoDB could not confirm whether the document was written after a re-send: {e}"),
            )),
        }
    }
    (rejected, landed)
}

/// What one `insert_many` of `n` documents settled, given its rejected
/// `(index, message)` pairs and the positions confirmed `landed` in an
/// earlier attempt. An ordered insert stops at its first rejected or landed
/// position: the documents after it were not tried, so only those up to it
/// are settled (a landed one as written) and the caller re-sends the rest.
fn insert_step(
    n: usize,
    ordered: bool,
    rejected: &[(usize, String)],
    landed: &std::collections::HashSet<usize>,
) -> InsertStep {
    let mut failed: Vec<(usize, String)> =
        rejected.iter().filter(|(i, _)| *i < n).cloned().collect();
    failed.sort_by_key(|(i, _)| *i);
    if ordered {
        let first_failed = failed.first().map(|(i, _)| *i);
        let first_landed = landed.iter().copied().filter(|i| *i < n).min();
        match (first_failed, first_landed) {
            (Some(f), l) if l.is_none_or(|l| f < l) => {
                failed.truncate(1);
                return InsertStep {
                    failed,
                    consumed: f + 1,
                };
            }
            (_, Some(l)) => {
                return InsertStep {
                    failed: Vec::new(),
                    consumed: l + 1,
                };
            }
            _ => {}
        }
    }
    InsertStep {
        failed,
        consumed: n,
    }
}

/// The `cursor.firstBatch` of a command reply (`listCollections`,
/// `listIndexes`). A collection has at most 64 indexes, so one batch holds
/// them all. Pure.
fn first_batch(reply: &Document) -> Vec<Document> {
    reply
        .get_document("cursor")
        .ok()
        .and_then(|c| c.get_array("firstBatch").ok())
        .map(|docs| {
            docs.iter()
                .filter_map(|d| d.as_document().cloned())
                .collect()
        })
        .unwrap_or_default()
}

/// The destination's index specs to recreate on the staging collection:
/// every index but `_id_` and a clustered index (both come with the
/// collection itself), without the legacy `ns` field `createIndexes`
/// refuses. Pure.
fn staging_index_specs(indexes: Vec<Document>) -> Vec<Document> {
    indexes
        .into_iter()
        .filter(|ix| {
            ix.get_str("name").ok() != Some("_id_") && !ix.get_bool("clustered").unwrap_or(false)
        })
        .map(|mut ix| {
            ix.remove("ns");
            ix
        })
        .collect()
}

/// Build the `delete_many` filter selecting documents in `scope` whose key was
/// **not** written by this run (#478).
///
/// Shape: `{"$and": [ <one clause per scope field>, <the "not written" clause> ]}`.
/// Each predicate is its own `$and` clause rather than a sibling field in one
/// document because a scope field may *also* be a key field (a child sync keyed
/// on `["contact_id", "assoc_id"]` and scoped by `contact_id`) — as siblings the
/// second occurrence would overwrite the first in the map and silently widen the
/// delete to the whole collection.
///
/// The "not written" clause depends on the key width, because BSON has no tuple
/// `$nin`:
///
/// - **Single-column key** → `{ <key>: { "$nin": [v, …] } }`. The operator the
///   server can answer straight from that field's index, so this is the shape
///   worth special-casing rather than folding into the general one.
/// - **Composite key** → `{ "$nor": [ {a: …, b: …}, … ] }` — "matches none of
///   the written tuples". `$nor` over per-tuple equality documents is the one
///   construction that compares a whole tuple with plain query operators. The
///   alternative — hashing the tuple into a derived `_id` and `$nin`-ing that —
///   only works when the key *is* `_id`, which this sink does not require (the
///   key is an arbitrary match filter), and it would silently mismatch every
///   document written before the derivation existed. `$expr` was likewise
///   rejected: it forces a full collection scan and cannot use an index.
///
/// Both forms also match documents in the scope that are **missing** the key
/// field(s) — deliberately: a document with no key cannot have been written by
/// this run, so within a claimed-complete scope it is stale by definition.
///
/// An empty scope (a complete-read cleanup, `CleanupPolicy::for_complete_read`)
/// drops the scope predicate, so the delete covers the whole collection.
///
/// An empty `seen` set drops the "not written" clause entirely, leaving the
/// scope predicate alone so **every** document in the scope is deleted. That is
/// not a degenerate case but the motivating one: the source claimed the scope is
/// complete and reported no records in it.
fn cleanup_filter_json(
    scope: &std::collections::BTreeMap<String, Value>,
    key: &[String],
    seen: &[faucet_core::KeyTuple],
) -> Value {
    let mut clauses: Vec<Value> = scope
        .iter()
        .map(|(field, v)| {
            let mut m = Map::with_capacity(1);
            m.insert(field.clone(), v.clone());
            Value::Object(m)
        })
        .collect();

    if !seen.is_empty() {
        let not_written = if key.len() == 1 {
            // Single column: `$nin` over the written values.
            let values: Vec<Value> = seen
                .iter()
                .map(|kt| kt.0[0].1.clone())
                .collect::<Vec<Value>>();
            let mut nin = Map::with_capacity(1);
            nin.insert("$nin".to_string(), Value::Array(values));
            let mut m = Map::with_capacity(1);
            m.insert(key[0].clone(), Value::Object(nin));
            Value::Object(m)
        } else {
            // Composite: `$nor` over one equality document per written tuple.
            let tuples: Vec<Value> = seen
                .iter()
                .map(|kt| Value::Object(faucet_core::key_to_filter(kt)))
                .collect();
            let mut m = Map::with_capacity(1);
            m.insert("$nor".to_string(), Value::Array(tuples));
            Value::Object(m)
        };
        clauses.push(not_written);
    }

    let mut root = Map::with_capacity(1);
    // `$and` refuses an empty array: no scope and no written key is the
    // whole collection.
    if !clauses.is_empty() {
        root.insert("$and".to_string(), Value::Array(clauses));
    }
    Value::Object(root)
}

/// A sink that inserts JSON records into a MongoDB collection.
///
/// Each record must be a JSON object. Non-object values produce an error.
/// Records are inserted in batches using `insert_many`.
pub struct MongoSink {
    inner: DriverSink<MongoDriver>,
}

/// The connector's I/O primitives (RFC 0014).
pub(crate) struct MongoDriver {
    config: MongoSinkConfig,
    client: Client,
    /// One-shot guard for pre-creating the data + watermark collections before
    /// the first exactly-once transaction (a failed init is retried on the
    /// next call). Collections referenced inside a multi-document transaction
    /// must exist up front on MongoDB < 4.4; pre-creating keeps the
    /// exactly-once path portable and removes a first-run failure mode.
    eo_collections_ready: tokio::sync::OnceCell<()>,
    /// The overwrite run this instance belongs to: staging is then
    /// `<collection>__faucet_ovw_<token>`, apart from any concurrent run's.
    overwrite_run: Option<String>,
    /// Whether the server takes the client-level `bulkWrite` command
    /// (MongoDB 8.0+), read once from its `hello` reply.
    bulk_write: tokio::sync::OnceCell<bool>,
    /// Set when a server refused `bulkWrite` after `hello` advertised it (a
    /// failover to an older member): keyed pages go row by row from then on.
    bulk_refused: std::sync::atomic::AtomicBool,
    /// Whether the destination collection carries a collation (read once from
    /// `listCollections`). Without one, keys compare by exact identity.
    has_collation: tokio::sync::OnceCell<bool>,
}

impl MongoSink {
    /// Create a new MongoDB sink, establishing the client connection.
    pub async fn new(config: MongoSinkConfig) -> Result<Self, FaucetError> {
        Ok(Self {
            inner: DriverSink::new(MongoDriver::new(config).await?),
        })
    }

    /// Join the overwrite run `token`
    /// ([`faucet_core::idempotency::OVERWRITE_RUN_KEY`]): every instance of
    /// one run (begin, writers, commit) stages in
    /// `<collection>__faucet_ovw_<token>`, so a concurrent overwrite run of the
    /// same collection neither drops nor shares it.
    pub fn with_overwrite_run(mut self, token: &str) -> Result<Self, FaucetError> {
        faucet_core::idempotency::check_overwrite_run_token(token)?;
        self.inner.driver_mut().overwrite_run = Some(token.to_string());
        Ok(self)
    }

    #[cfg(test)]
    fn filter_from_row(row: &Value, key: &[String]) -> Result<Document, FaucetError> {
        MongoDriver::filter_from_row(row, key)
    }

    #[cfg(test)]
    fn value_to_document(val: &Value) -> Result<Document, FaucetError> {
        MongoDriver::value_to_document(val)
    }
}

#[async_trait]
impl faucet_core::Sink for MongoSink {
    faucet_core::forward_sink!(inner);
}

impl MongoDriver {
    /// The watermark `_id` for `scope` on this destination (R321).
    fn token_key(&self, scope: &str) -> String {
        faucet_core::idempotency::token_store_scope(scope, Some(&SinkDriver::dataset_uri(self)))
    }

    async fn new(config: MongoSinkConfig) -> Result<Self, FaucetError> {
        faucet_core::validate_batch_size(config.batch_size)?;
        // Validate write-mode config up front (config-only, so before connecting
        // is fine): upsert/delete require a non-empty `key`. MongoDB is
        // schemaless, so there is no column-mapping guard to apply.
        config.write.validate()?;
        if let Some(problem) = faucet_core::resolve::mongodb_uri_problem(&config.connection_uri) {
            return Err(FaucetError::Config(problem.to_string()));
        }
        let client = Client::with_uri_str(&config.connection_uri)
            .await
            .map_err(|e| FaucetError::Config(format!("MongoDB connection failed: {e}")))?;

        Ok(Self {
            config,
            client,
            eo_collections_ready: tokio::sync::OnceCell::new(),
            overwrite_run: None,
            bulk_write: tokio::sync::OnceCell::new(),
            bulk_refused: std::sync::atomic::AtomicBool::new(false),
            has_collation: tokio::sync::OnceCell::new(),
        })
    }

    /// Create the staging collection with the destination's options and
    /// secondary indexes (an empty one when the destination does not exist).
    async fn clone_destination_shape(&self) -> Result<(), FaucetError> {
        let db = self.client.database(&self.config.database);
        let staging = self.staging_collection();
        let err = |what: &str, e: mongodb::error::Error| {
            FaucetError::Sink(format!("mongodb overwrite: {what} failed: {e}"))
        };
        let listed = db
            .run_command(bson::doc! {
                "listCollections": 1,
                "filter": { "name": &self.config.collection },
            })
            .await
            .map_err(|e| err("listCollections", e))?;
        let Some(spec) = first_batch(&listed).into_iter().next() else {
            // No destination yet: an empty staging collection, so a run that
            // writes nothing still has something to rename into place.
            return match db.run_command(bson::doc! { "create": &staging }).await {
                Err(e) if !is_namespace_exists_code(command_error_code(&e)) => {
                    Err(err("creating the staging collection", e))
                }
                _ => Ok(()),
            };
        };
        let options = spec.get_document("options").cloned().unwrap_or_default();
        let mut create = bson::doc! { "create": &staging };
        create.extend(options);
        db.run_command(create)
            .await
            .map_err(|e| err("creating the staging collection", e))?;

        let listed = db
            .run_command(bson::doc! { "listIndexes": &self.config.collection })
            .await
            .map_err(|e| err("listIndexes", e))?;
        let indexes = staging_index_specs(first_batch(&listed));
        if !indexes.is_empty() {
            db.run_command(bson::doc! { "createIndexes": &staging, "indexes": indexes })
                .await
                .map_err(|e| err("copying indexes to the staging collection", e))?;
        }
        Ok(())
    }

    /// Append/overwrite with per-row outcomes (#789 MSG-44): a document the
    /// server rejects (`insert_many`'s `write_errors`, by index) or that is
    /// not a JSON object fails alone and is DLQ'd; the rest are inserted —
    /// under `ordered: true` the batch resumes after the rejected document.
    /// A batch that fails without per-document errors (a dropped connection, a
    /// server error) is re-sent up to [`INSERT_RESENDS`] times; documents keep
    /// the `_id` they were given, so a re-send cannot insert one twice. Once a
    /// document may be in the collection — an insert confirmed, or one that
    /// failed or was cut mid-flight without saying which documents landed —
    /// a failure fails every pending document per row, never with an outer
    /// `Err`, which promises that nothing committed. An insert the driver
    /// refused before sending it leaves that promise intact.
    async fn insert_partial(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
        let collection = self
            .client
            .database(&self.config.database)
            .collection::<Document>(&self.effective_collection());
        let mut outcomes: Vec<faucet_core::RowOutcome> = records.iter().map(|_| Ok(())).collect();
        let mut docs: Vec<(usize, Document)> = Vec::with_capacity(records.len());
        // Documents given an `_id` here (instead of by the driver) keep it
        // across a re-sent batch, so a re-send cannot insert them twice.
        let mut generated = std::collections::HashSet::new();
        for (i, r) in records.iter().enumerate() {
            match Self::value_to_document(r) {
                Ok(mut d) => {
                    if !d.contains_key("_id") {
                        d.insert("_id", bson::oid::ObjectId::new());
                        generated.insert(i);
                    }
                    docs.push((i, d));
                }
                Err(e) => outcomes[i] = Err(e),
            }
        }
        let chunk = if self.config.batch_size == 0 {
            docs.len().max(1)
        } else {
            self.config.batch_size
        };
        let mut resends = 0u32;
        // Documents still to send one at a time after the driver refused a
        // document of their batch.
        let mut isolate = 0usize;
        // Whether any document may already be in the collection: confirmed
        // inserts, or an insert that failed or was cut without telling which
        // documents landed. While false, a failure is an outer `Err`.
        let mut maybe_committed = false;
        let mut pending: &[(usize, Document)] = &docs;
        while !pending.is_empty() {
            let take = if isolate > 0 {
                1
            } else {
                chunk.min(pending.len())
            };
            let batch = &pending[..take];
            // A re-send is unordered: the documents that landed before the
            // failure come back as duplicate keys, which must not stop it.
            let ordered = self.config.ordered && resends == 0;
            let opts = mongodb::options::InsertManyOptions::builder()
                .ordered(ordered)
                .build();
            let expired = calls
                .get()
                .deadline()
                .is_some_and(|d| d <= tokio::time::Instant::now());
            let called = calls
                .call_once("insert", async {
                    Ok(collection
                        .insert_many(batch.iter().map(|(_, d)| d))
                        .with_options(opts)
                        .await)
                })
                .await;
            // The run's deadline cut the call: its outcome is unknown, like a
            // transport failure without a re-send left — unless the deadline
            // had already passed, so the insert was never sent.
            let result = match called {
                Ok(result) => result,
                Err(e) if expired && !maybe_committed => return Err(e),
                Err(e) => return outcome_unknown(e, pending, outcomes),
            };
            let rejected: Vec<(usize, i32, String)> = match result {
                Ok(_) => Vec::new(),
                Err(e) => match e.kind.as_ref() {
                    // A write-concern error means the server applied the inserts
                    // but could not confirm the requested concern: the documents
                    // landed, so only the write errors (if any) are failures —
                    // an outer Err would tell the pipeline nothing committed and
                    // a DLQ replay would insert them again (#862 M-060).
                    mongodb::error::ErrorKind::InsertMany(ime)
                        if ime.write_concern_error.is_some() =>
                    {
                        tracing::warn!(
                            error = %e,
                            "MongoDB applied the inserts but could not confirm the write concern"
                        );
                        ime.write_errors
                            .iter()
                            .flatten()
                            .map(|we| (we.index, we.code, we.message.clone()))
                            .collect()
                    }
                    mongodb::error::ErrorKind::InsertMany(ime) if ime.write_errors.is_some() => ime
                        .write_errors
                        .iter()
                        .flatten()
                        .map(|we| (we.index, we.code, we.message.clone()))
                        .collect(),
                    // The driver refused a document before sending anything:
                    // send the batch one document at a time so only the
                    // offending document fails.
                    _ if refused_document(&e) => {
                        if take > 1 {
                            isolate = take;
                            continue;
                        }
                        outcomes[batch[0].0] = Err(FaucetError::Sink(format!(
                            "MongoDB refused the document: {e}"
                        )));
                        isolate = isolate.saturating_sub(1);
                        resends = 0;
                        pending = &pending[1..];
                        continue;
                    }
                    // A transport or server failure says nothing about which
                    // documents of the batch landed: re-send it a few times
                    // before giving up (#862 L-104).
                    _ if resends < INSERT_RESENDS => {
                        resends += 1;
                        maybe_committed |= !never_sent(&e);
                        tracing::warn!(error = %e, resends, "MongoDB insert_many failed; re-sending the batch");
                        let backoff = std::time::Duration::from_millis(200 << resends);
                        if let Err(e) = calls.wait(backoff).await {
                            if !maybe_committed {
                                return Err(e);
                            }
                            return outcome_unknown(e, pending, outcomes);
                        }
                        continue;
                    }
                    // Every re-send failed: any of them may have landed.
                    _ if maybe_committed || !never_sent(&e) => {
                        return outcome_unknown(e, pending, outcomes);
                    }
                    _ => {
                        return Err(FaucetError::Sink(format!(
                            "MongoDB insert_many failed: {e}"
                        )));
                    }
                },
            };
            let (candidates, rejected) = resend_duplicates(rejected, resends > 0, |pos| {
                generated.contains(&batch[pos].0)
            });
            let (rejected, landed) = if candidates.is_empty() {
                (rejected, std::collections::HashSet::new())
            } else {
                let found = self
                    .landed_positions(calls, &collection, batch, &candidates)
                    .await;
                settle_candidates(candidates, rejected, found.as_ref())
            };
            let step = insert_step(take, ordered, &rejected, &landed);
            maybe_committed |= step.consumed > step.failed.len();
            for (pos, msg) in &step.failed {
                outcomes[batch[*pos].0] = Err(FaucetError::Sink(format!(
                    "MongoDB rejected the document: {msg}"
                )));
            }
            resends = 0;
            isolate = isolate.saturating_sub(step.consumed);
            pending = &pending[step.consumed..];
        }
        Ok(outcomes)
    }

    /// The batch positions among `candidates` whose `_id` is in the
    /// collection, read from the primary so a lagging secondary cannot hide a
    /// document an earlier attempt inserted.
    async fn landed_positions(
        &self,
        calls: &CallSlot,
        collection: &mongodb::Collection<Document>,
        batch: &[(usize, Document)],
        candidates: &[(usize, String)],
    ) -> Result<std::collections::HashSet<usize>, FaucetError> {
        use futures::TryStreamExt as _;
        let ids: Vec<bson::Bson> = candidates
            .iter()
            .filter_map(|(pos, _)| batch[*pos].1.get("_id").cloned())
            .collect();
        let found: Vec<Document> = calls
            .call("read_back", || async {
                collection
                    .find(bson::doc! { "_id": { "$in": ids.clone() } })
                    .projection(bson::doc! { "_id": 1 })
                    .selection_criteria(mongodb::options::SelectionCriteria::ReadPreference(
                        mongodb::options::ReadPreference::Primary,
                    ))
                    .await
                    .map_err(sink_err("MongoDB read-back failed"))?
                    .try_collect()
                    .await
                    .map_err(sink_err("MongoDB read-back failed"))
            })
            .await?;
        let found: std::collections::HashSet<bson::oid::ObjectId> = found
            .iter()
            .filter_map(|d| d.get_object_id("_id").ok())
            .collect();
        Ok(candidates
            .iter()
            .map(|(pos, _)| *pos)
            .filter(|pos| {
                batch[*pos]
                    .1
                    .get_object_id("_id")
                    .is_ok_and(|id| found.contains(&id))
            })
            .collect())
    }

    /// Staging collection used while an overwrite run is in flight.
    fn staging_collection(&self) -> String {
        format!(
            "{}{}",
            self.config.collection,
            faucet_core::idempotency::overwrite_staging_suffix(self.overwrite_run.as_deref())
        )
    }

    /// The database's collections named like any run's tokened staging of
    /// the destination.
    async fn tokened_staging(&self) -> Result<Vec<String>, FaucetError> {
        let names = self
            .client
            .database(&self.config.database)
            .list_collection_names()
            .await
            .map_err(|e| FaucetError::Sink(format!("mongodb staging listing failed: {e}")))?;
        Ok(names
            .into_iter()
            .filter(|n| {
                faucet_core::idempotency::overwrite_staging_token(&self.config.collection, n)
                    .is_some()
            })
            .collect())
    }

    /// At a tokened begin: drop the untokened staging an earlier release (or
    /// a run without a token) left, and every tokened staging another run
    /// abandoned ([`faucet_core::idempotency::abandoned_overwrite_staging`]).
    /// A live run's staging and this run's own are never touched.
    async fn sweep_staging(&self) -> Result<(), FaucetError> {
        if self.overwrite_run.is_none() {
            return Ok(());
        }
        let db = self.client.database(&self.config.database);
        let legacy = format!(
            "{}{}",
            self.config.collection,
            faucet_core::idempotency::OVERWRITE_STAGING_SUFFIX
        );
        ignore_error(
            "mongodb overwrite: untokened staging drop before begin (ignored)",
            db.collection::<Document>(&legacy).drop().await,
        );
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        for name in self.tokened_staging().await? {
            if faucet_core::idempotency::abandoned_overwrite_staging(
                &self.config.collection,
                &name,
                self.overwrite_run.as_deref(),
                now,
            ) {
                tracing::warn!(staging = %name, "mongodb overwrite: dropping staging an earlier run abandoned");
                ignore_error(
                    "mongodb overwrite: abandoned staging drop (ignored)",
                    db.collection::<Document>(&name).drop().await,
                );
            }
        }
        Ok(())
    }

    /// The collection the append/insert path targets. For `write_mode:
    /// overwrite` every insert in this sink's lifetime lands in the staging
    /// collection (cleared by [`begin_overwrite`], atomically swapped over the
    /// real collection by [`commit_overwrite`]); otherwise the configured one.
    fn effective_collection(&self) -> String {
        if self.config.write.is_overwrite() {
            self.staging_collection()
        } else {
            self.config.collection.clone()
        }
    }

    /// Build the match-filter [`Document`] for an upsert row by pulling the
    /// configured `key` columns out of the row. The planner
    /// ([`faucet_core::plan_writes_exact`]) has already validated that every key
    /// column is present and non-null on each upsert row, so a missing column
    /// here is an internal invariant violation rather than user data error.
    fn filter_from_row(row: &Value, key: &[String]) -> Result<Document, FaucetError> {
        let obj = row
            .as_object()
            .ok_or_else(|| FaucetError::Sink("upsert row is not a JSON object".to_string()))?;
        let mut filter = Map::with_capacity(key.len());
        for col in key {
            match obj.get(col) {
                Some(v) => {
                    filter.insert(col.clone(), v.clone());
                }
                None => {
                    return Err(FaucetError::Sink(format!(
                        "upsert row missing key column '{col}' after planning"
                    )));
                }
            }
        }
        json_map_to_bson_filter(&filter)
    }

    /// Whether keyed pages go through the client-level `bulkWrite` command:
    /// the server's `hello` reply advertises MongoDB 8.0+ and no member has
    /// refused the command since. A failed `hello` reads as "no".
    /// The key comparison fold for this collection: exact identity on the
    /// default binary collation, the conservative [`mongo_fold`] when the
    /// collection has a collation (which may equate cased or accented text) or
    /// its options cannot be read.
    async fn key_fold(&self) -> fn(&str) -> String {
        let has = self
            .has_collation
            .get_or_try_init(|| async {
                let listed = self
                    .client
                    .database(&self.config.database)
                    .run_command(bson::doc! {
                        "listCollections": 1,
                        "filter": { "name": &self.config.collection },
                    })
                    .await?;
                Ok::<bool, mongodb::error::Error>(
                    first_batch(&listed)
                        .into_iter()
                        .next()
                        .and_then(|spec| spec.get_document("options").ok().cloned())
                        .is_some_and(|o| o.contains_key("collation")),
                )
            })
            .await;
        match has {
            Ok(false) => exact_fold,
            _ => mongo_fold,
        }
    }

    async fn uses_bulk_write(&self) -> bool {
        if self.bulk_refused.load(std::sync::atomic::Ordering::Relaxed) {
            return false;
        }
        *self
            .bulk_write
            .get_or_init(|| async {
                self.client
                    .database("admin")
                    .run_command(bson::doc! { "hello": 1 })
                    .await
                    .map(|reply| hello_supports_bulk_write(&reply))
                    .unwrap_or(false)
            })
            .await
    }

    /// One `bulkWrite` command for a planned page (split by the driver at the
    /// server's batch limits), inside `session` when given.
    #[allow(clippy::result_large_err)] // the driver's own error type dominates the size
    async fn bulk_apply(
        &self,
        ops: Vec<PlannedOp>,
        ordered: bool,
        session: Option<&mut mongodb::ClientSession>,
    ) -> Result<(), (BulkFailure, Vec<bool>)> {
        let namespace = self
            .client
            .database(&self.config.database)
            .collection::<Document>(&self.config.collection)
            .namespace();
        let (models, upserts) = bulk_models(&namespace, ops);
        let action = self.client.bulk_write(models).ordered(ordered);
        let result = match session {
            Some(session) => action.session(session).await,
            None => action.await,
        };
        match result {
            Ok(_) => Ok(()),
            Err(e) => {
                let failure = classify_bulk_error(e);
                if matches!(failure, BulkFailure::Unsupported(_)) {
                    self.bulk_refused
                        .store(true, std::sync::atomic::Ordering::Relaxed);
                }
                Err((failure, upserts))
            }
        }
    }

    /// Apply a planned page of upserts and deletes to the collection.
    ///
    /// On MongoDB 8.0+ the page is one unordered client-level `bulkWrite`
    /// (`replaceOne` with `upsert` / `deleteOne` per row). Older servers have
    /// no such command: each upsert row is committed with
    /// `replace_one(filter, replacement).upsert(true)` and each delete with
    /// `delete_one(filter)`, issued concurrently via `buffer_unordered`. The
    /// planner already deduped keys (last-write-wins), so the ops target
    /// distinct keys and there is no intra-batch ordering hazard.
    ///
    /// Returns the number of upserts + deletes applied.
    /// Apply a keyed page as ordered runs: keys that a case-insensitive
    /// collection collation may treat as equal never share a run, so a delete
    /// and a later upsert of one document apply in page order (R59/R60).
    async fn apply_runs(&self, records: &[Value]) -> Result<usize, FaucetError> {
        let mut applied = 0;
        let fold = self.key_fold().await;
        for plan in
            faucet_core::write_mode::plan_writes_runs_with(records, &self.config.write, fold)
        {
            applied += self.apply_plan(&plan).await?;
        }
        Ok(applied)
    }

    /// Apply a keyed page as ordered runs and report, per key (typed identity),
    /// the message of every op the server refused. An op whose key may equal
    /// (weakly) a key that already failed is not attempted: applying it would
    /// reorder it ahead of the failed write. A failure of a command as a whole
    /// fails every op not yet known to have landed (the run it hit and all
    /// later ones). The outer `Err` means nothing was sent.
    async fn apply_runs_partial(
        &self,
        records: &[Value],
    ) -> Result<std::collections::HashMap<String, String>, FaucetError> {
        use faucet_core::write_mode::{plan_writes_runs_with, record_key, weak_key_identity_with};
        let key = &self.config.write.key;
        let mut failed: std::collections::HashMap<String, String> = Default::default();
        let mut blocked: std::collections::HashSet<String> = Default::default();
        let mut sent = false;
        let fold = self.key_fold().await;
        let plans = plan_writes_runs_with(records, &self.config.write, fold);
        let mut remaining = plans.into_iter().enumerate();
        while let Some((n, mut plan)) = remaining.next() {
            let weak = |k: &faucet_core::KeyTuple| weak_key_identity_with(k, fold);
            let is_blocked =
                |k: &faucet_core::KeyTuple, blocked: &std::collections::HashSet<String>| {
                    weak(k).iter().any(|w| blocked.contains(w))
                };
            let mut keys: Vec<faucet_core::KeyTuple> = Vec::new();
            let mut upserts = Vec::new();
            for row in std::mem::take(&mut plan.upserts) {
                let k = record_key(&row, key);
                match k {
                    Some(k) if is_blocked(&k, &blocked) => {
                        failed.insert(
                            typed_key_id(&k),
                            "not attempted: an earlier operation on the same key failed".into(),
                        );
                    }
                    Some(k) => {
                        keys.push(k);
                        upserts.push(row);
                    }
                    None => upserts.push(row),
                }
            }
            plan.upserts = upserts;
            let mut deletes = Vec::new();
            for k in std::mem::take(&mut plan.deletes) {
                if is_blocked(&k, &blocked) {
                    failed.insert(
                        typed_key_id(&k),
                        "not attempted: an earlier operation on the same key failed".into(),
                    );
                } else {
                    keys.push(k.clone());
                    deletes.push(k);
                }
            }
            plan.deletes = deletes;
            let out = match self.apply_plan_outcome(&plan).await {
                Ok(out) => out,
                Err(e) if !sent && n == 0 => return Err(e),
                Err(e) => {
                    // The command's outcome is unknown: its keys fail as such.
                    let msg = format!("{e} (outcome unknown)");
                    for k in &keys {
                        failed.insert(typed_key_id(k), msg.clone());
                    }
                    // Every later run was never sent: its keys fail too, never
                    // reported as written.
                    fail_unsent(remaining.map(|(_, p)| p), key, &e.to_string(), &mut failed);
                    return Ok(failed);
                }
            };
            sent = true;
            for (i, msg) in out.refused {
                if let Some(k) = keys.get(i) {
                    for w in weak(k) {
                        blocked.insert(w);
                    }
                    failed.insert(typed_key_id(k), msg);
                }
            }
        }
        Ok(failed)
    }

    async fn apply_plan(&self, plan: &faucet_core::WritePlan) -> Result<usize, FaucetError> {
        let out = self.apply_plan_outcome(plan).await?;
        match out.refused.first() {
            None => Ok(out.applied),
            Some((_, first)) => Err(FaucetError::Sink(if out.refused.len() > 1 {
                format!("{first} ({} operations were refused)", out.refused.len())
            } else {
                first.clone()
            })),
        }
    }

    /// Apply one plan and say which of its ops the server refused. The outer
    /// `Err` is a failure of the command as a whole (what landed is unknown).
    async fn apply_plan_outcome(
        &self,
        plan: &faucet_core::WritePlan,
    ) -> Result<PlanOutcome, FaucetError> {
        let ops = self.build_plan_ops(plan)?;
        let total = ops.len();
        let mut refused: Vec<(usize, String)> = Vec::new();

        let ops = if total > 0 && self.uses_bulk_write().await {
            match self.bulk_apply(ops, false, None).await {
                Ok(()) => None,
                Err((BulkFailure::Unsupported(_), _)) => Some(self.build_plan_ops(plan)?),
                Err((BulkFailure::Op(index, e, all), upserts)) => {
                    let text = |i: usize, detail: &str| {
                        if upserts.get(i).copied().unwrap_or(true) {
                            format!("MongoDB replace_one (upsert) failed: {detail}")
                        } else {
                            format!("MongoDB delete_one failed: {detail}")
                        }
                    };
                    refused.push((index, text(index, &e.to_string())));
                    for (i, msg) in all.iter().filter(|(i, _)| *i != index) {
                        refused.push((*i, text(*i, msg)));
                    }
                    refused.sort_by_key(|(i, _)| *i);
                    None
                }
                Err((BulkFailure::Command(e), _)) => {
                    return Err(FaucetError::Sink(format!("MongoDB bulk_write failed: {e}")));
                }
            }
        } else {
            Some(ops)
        };
        if let Some(ops) = ops {
            for (i, r) in self.apply_ops_one_by_one(ops).await.into_iter().enumerate() {
                if let Err(e) = r {
                    refused.push((
                        i,
                        match e {
                            FaucetError::Sink(m) => m,
                            other => other.to_string(),
                        },
                    ));
                }
            }
        }

        tracing::info!(
            applied = total - refused.len(),
            upserts = plan.upserts.len(),
            deletes = plan.deletes.len(),
            database = %self.config.database,
            collection = %self.config.collection,
            "MongoDB upsert/delete write complete"
        );

        Ok(PlanOutcome {
            applied: total - refused.len(),
            refused,
        })
    }

    /// One `replace_one(upsert)` / `delete_one` per planned op, up to
    /// [`APPLY_CONCURRENCY`] at a time.
    async fn apply_ops_one_by_one(&self, ops: Vec<PlannedOp>) -> Vec<Result<(), FaucetError>> {
        let collection = self
            .client
            .database(&self.config.database)
            .collection::<Document>(&self.config.collection);
        use PlannedOp as Op;
        futures::stream::iter(ops.into_iter().map(|op| {
            let collection = collection.clone();
            async move {
                match op {
                    Op::Upsert(filter, replacement) => collection
                        .replace_one(filter, replacement)
                        .upsert(true)
                        .await
                        .map(|_| ())
                        .map_err(|e| {
                            FaucetError::Sink(format!("MongoDB replace_one (upsert) failed: {e}"))
                        }),
                    Op::Delete(filter) => collection
                        .delete_one(filter)
                        .await
                        .map(|_| ())
                        .map_err(|e| FaucetError::Sink(format!("MongoDB delete_one failed: {e}"))),
                }
            }
        }))
        .buffered(APPLY_CONCURRENCY)
        .collect::<Vec<Result<(), FaucetError>>>()
        .await
    }

    /// Convert a planned page ([`faucet_core::WritePlan`]) into pre-converted
    /// BSON ops, so every conversion / key-extraction error surfaces before
    /// any write (or transaction) is issued.
    fn build_plan_ops(&self, plan: &faucet_core::WritePlan) -> Result<Vec<PlannedOp>, FaucetError> {
        let key = &self.config.write.key;
        let mut ops: Vec<PlannedOp> = Vec::with_capacity(plan.upserts.len() + plan.deletes.len());
        for row in &plan.upserts {
            let filter = Self::filter_from_row(row, key)?;
            let replacement = Self::value_to_document(row)?;
            ops.push(PlannedOp::Upsert(filter, replacement));
        }
        for kt in &plan.deletes {
            let filter = json_map_to_bson_filter(&faucet_core::key_to_filter(kt))?;
            ops.push(PlannedOp::Delete(filter));
        }
        Ok(ops)
    }

    /// Delete documents in `scope` whose key was not written by this run (#478).
    ///
    /// One `delete_many` with the filter built by [`cleanup_filter_json`] — no
    /// transaction, so **no replica set is required** (unlike the exactly-once
    /// path). That is safe here even though `delete_many` is only atomic
    /// per-document: the predicate itself excludes every written key, so a
    /// delete interrupted half-way can only ever have removed stale documents,
    /// never one this run wrote. Re-running the cleanup simply finishes the job.
    /// The cost of the missing transaction is that concurrent readers can
    /// observe the scope mid-delete (partially cleaned), and a document inserted
    /// into the scope by another writer while the delete runs may or may not be
    /// removed.
    ///
    /// An empty `seen` set is **not** a no-op — it means the source reported the
    /// scope as empty, so every document in it is stale and must go. That is the
    /// case this feature exists for.
    async fn cleanup_scope_impl(
        &self,
        scope: &std::collections::BTreeMap<String, Value>,
        seen: &faucet_core::SeenKeys,
    ) -> Result<u64, FaucetError> {
        let key = &self.config.write.key;
        if key.is_empty() {
            return Err(FaucetError::Sink(
                "cleanup requires a non-empty `key`".to_string(),
            ));
        }
        check_key_alignment(key, seen.keys())?;
        for (col, v) in scope {
            check_filter_json(col, v)?;
        }
        for kt in seen.keys() {
            for (col, v) in &kt.0 {
                check_filter_json(col, v)?;
            }
        }

        let filter = Self::value_to_document(&cleanup_filter_json(scope, key, seen.keys()))?;

        // Refuse a filter the server would reject (see MAX_CLEANUP_FILTER_BYTES
        // for why it cannot be split into several deletes instead).
        let filter_bytes = bson::to_vec(&filter)
            .map_err(|e| FaucetError::Sink(format!("cleanup: filter serialization failed: {e}")))?
            .len();
        check_cleanup_filter_size(filter_bytes, seen.len())?;

        let deleted = self
            .client
            .database(&self.config.database)
            .collection::<Document>(&self.config.collection)
            .delete_many(filter)
            .await
            .map_err(|e| FaucetError::Sink(format!("cleanup: delete_many failed: {e}")))?
            .deleted_count;

        tracing::info!(
            deleted,
            written_keys = seen.len(),
            database = %self.config.database,
            collection = %self.config.collection,
            "MongoDB scoped cleanup complete"
        );
        Ok(deleted)
    }

    /// Handle to the per-database watermark collection
    /// ([`_faucet_commit_token`](faucet_core::idempotency::COMMIT_TOKEN_TABLE)).
    fn commit_token_collection(&self) -> mongodb::Collection<Document> {
        self.client
            .database(&self.config.database)
            .collection::<Document>(faucet_core::idempotency::COMMIT_TOKEN_TABLE)
    }

    /// Pre-create the data + watermark collections once per sink instance
    /// (tolerating `NamespaceExists`), so the exactly-once transaction never
    /// has to create a collection implicitly (unsupported on MongoDB < 4.4).
    async fn ensure_exactly_once_collections(&self) -> Result<(), FaucetError> {
        self.eo_collections_ready
            .get_or_try_init(|| async {
                let db = self.client.database(&self.config.database);
                for name in [
                    self.config.collection.as_str(),
                    faucet_core::idempotency::COMMIT_TOKEN_TABLE,
                ] {
                    match db.create_collection(name).await {
                        Ok(()) => {}
                        Err(e) if is_namespace_exists_code(command_error_code(&e)) => {}
                        Err(e) => {
                            return Err(FaucetError::Sink(format!(
                                "MongoDB create_collection('{name}') failed: {e}"
                            )));
                        }
                    }
                }
                Ok(())
            })
            .await
            .map(|_| ())
    }

    /// Run one page's data writes **plus** the watermark upsert inside an
    /// already-started transaction on `session`. On `Err` the caller aborts
    /// the transaction (best-effort) so nothing from the page is committed.
    ///
    /// With `use_bulk` (MongoDB 8.0+) the planned upsert/delete ops are one
    /// ordered `bulkWrite` in the session. Otherwise they run one by one: a
    /// [`mongodb::ClientSession`] must not be used concurrently, so there is
    /// no fan-out on this path.
    async fn apply_in_transaction(
        &self,
        session: &mut mongodb::ClientSession,
        prepared: PreparedWrite,
        scope: &str,
        token: &str,
        use_bulk: bool,
    ) -> Result<usize, FaucetError> {
        let collection = self
            .client
            .database(&self.config.database)
            .collection::<Document>(&self.config.collection);

        let written = match prepared {
            PreparedWrite::Append(docs) => {
                let n = docs.len();
                // One page = one transaction: the whole page goes in a single
                // `insert_many` (no `batch_size` re-chunking on this path), so
                // the data and its watermark commit as one atomic unit.
                // `ordered` is irrelevant inside a transaction — any write
                // error aborts the whole transaction — so the driver default
                // is used. (`insert_many` rejects an empty slice, and an empty
                // page still needs its watermark, hence the guard.)
                if !docs.is_empty() {
                    collection
                        .insert_many(docs)
                        .session(&mut *session)
                        .await
                        .map_err(|e| {
                            classify_transaction_error(
                                "MongoDB insert_many (exactly-once) failed",
                                &e.to_string(),
                            )
                        })?;
                }
                n
            }
            PreparedWrite::Planned(ops) if use_bulk && !ops.is_empty() => {
                let n = ops.len();
                match self.bulk_apply(ops, true, Some(&mut *session)).await {
                    Ok(()) => {}
                    Err((BulkFailure::Op(index, e, _), upserts)) => {
                        return Err(classify_transaction_error(
                            if upserts.get(index).copied().unwrap_or(true) {
                                "MongoDB replace_one (exactly-once upsert) failed"
                            } else {
                                "MongoDB delete_one (exactly-once) failed"
                            },
                            &e.to_string(),
                        ));
                    }
                    Err((BulkFailure::Command(e) | BulkFailure::Unsupported(e), _)) => {
                        return Err(classify_transaction_error(
                            "MongoDB bulk_write (exactly-once) failed",
                            &e.to_string(),
                        ));
                    }
                }
                n
            }
            PreparedWrite::Planned(ops) => {
                let n = ops.len();
                for op in ops {
                    match op {
                        PlannedOp::Upsert(filter, replacement) => {
                            collection
                                .replace_one(filter, replacement)
                                .upsert(true)
                                .session(&mut *session)
                                .await
                                .map(|_| ())
                                .map_err(|e| {
                                    classify_transaction_error(
                                        "MongoDB replace_one (exactly-once upsert) failed",
                                        &e.to_string(),
                                    )
                                })?;
                        }
                        PlannedOp::Delete(filter) => {
                            collection
                                .delete_one(filter)
                                .session(&mut *session)
                                .await
                                .map(|_| ())
                                .map_err(|e| {
                                    classify_transaction_error(
                                        "MongoDB delete_one (exactly-once) failed",
                                        &e.to_string(),
                                    )
                                })?;
                        }
                    }
                }
                n
            }
        };

        // The watermark upserts in the SAME transaction as the data, so on
        // crash either both land or neither does — that is what makes the
        // replay skip-on-resume produce zero duplicates.
        self.commit_token_collection()
            .replace_one(
                commit_token_filter(&self.token_key(scope)),
                commit_token_doc(&self.token_key(scope), token),
            )
            .upsert(true)
            .session(session)
            .await
            .map_err(|e| {
                classify_transaction_error("MongoDB commit-token upsert failed", &e.to_string())
            })?;

        Ok(written)
    }

    /// Convert a `serde_json::Value` to a `bson::Document`.
    ///
    /// Returns a `Sink` error if the value is not a JSON object.
    fn value_to_document(val: &Value) -> Result<Document, FaucetError> {
        let bson = bson::to_bson(val)
            .map_err(|e| FaucetError::Sink(format!("failed to convert JSON to BSON: {e}")))?;
        match bson {
            Bson::Document(doc) => Ok(doc),
            other => Err(FaucetError::Sink(format!(
                "expected a JSON object, got BSON type: {other:?}"
            ))),
        }
    }
}

#[async_trait]
impl SinkDriver for MongoDriver {
    /// The run's deadline and round-trip recorder (#880), no attempt timeout.
    fn call_context(&self) -> faucet_core::CallContext {
        faucet_core::CallContext::new().without_timeout()
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    fn connector_name(&self) -> &'static str {
        "mongodb"
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::to_value(faucet_core::schema_for!(MongoSinkConfig))
            .expect("schema serialization")
    }

    fn write_modes(&self) -> &'static [faucet_core::WriteMode] {
        &[
            faucet_core::WriteMode::Append,
            faucet_core::WriteMode::Upsert,
            faucet_core::WriteMode::Delete,
            faucet_core::WriteMode::Overwrite,
        ]
    }

    fn dedups_by_key(&self) -> bool {
        self.config.write.dedups_by_key()
    }

    fn dataset_uri(&self) -> String {
        collection_uri(
            &self.config.connection_uri,
            &self.config.database,
            &self.config.collection,
        )
    }

    /// Non-mutating preflight probe: run the `ping` admin command against the
    /// configured database via the existing client (probe name `"ping"`).
    async fn check(
        &self,
        _calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};

        let started = std::time::Instant::now();
        let hint = "check connection_uri / credentials / that the MongoDB server is reachable";

        let db = self.client.database(&self.config.database);
        let probe =
            match tokio::time::timeout(ctx.timeout, db.run_command(bson::doc! {"ping": 1})).await {
                Ok(Ok(_)) => Probe::pass("ping", started.elapsed()),
                Ok(Err(e)) => Probe::fail_hint("ping", started.elapsed(), e.to_string(), hint),
                Err(_) => Probe::fail_hint("ping", started.elapsed(), "timed out", hint),
            };
        Ok(CheckReport::single(probe))
    }

    async fn write(
        &self,
        calls: &CallSlot,
        records: &[Value],
        policy: RowPolicy,
    ) -> Result<PageWrite, FaucetError> {
        match policy {
            RowPolicy::PerRow => Ok(PageWrite::from_outcomes(
                self.write_rows(calls, records).await?,
            )),
            _ => {
                let n = self.write_records(calls, records).await?;
                Ok(PageWrite::reported(if self.dedups_by_key() {
                    faucet_core::WriteReport::keyed(records.len(), n)
                } else {
                    faucet_core::WriteReport::accepted(n)
                }))
            }
        }
    }

    fn staging(&self) -> Option<&dyn StagingDriver> {
        Some(self)
    }

    fn commit_tokens(&self) -> Option<&dyn CommitTokenDriver> {
        Some(self)
    }

    /// Unconditional: MongoDB is schemaless, so the scope and key predicates
    /// address document fields that need no declaration up front (there is no
    /// column-mapping mode to exclude, as on the SQL sinks). The remaining
    /// requirement — a non-empty `key` — is enforced by `WriteSpec::validate`
    /// at config-load time (cleanup implies `write_mode: upsert`) and again in
    /// `delete_absent`.
    fn cleanup(&self) -> Option<&dyn CleanupDriver> {
        Some(self)
    }
}

#[async_trait]
impl StagingDriver for MongoDriver {
    fn active(&self) -> bool {
        self.config.write.is_overwrite()
    }

    /// Drop any leftover staging collection, then recreate it with the
    /// destination's collection options (validator, collation, capped, …) and
    /// secondary indexes, so the swap in
    /// [`commit_overwrite`](faucet_core::Sink::commit_overwrite) keeps them. With
    /// no destination yet an empty staging collection is created, so a run
    /// whose source returns no rows still commits (#789 MSG-52).
    async fn stage(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        calls
            .call_once("begin_overwrite", async {
                let db = self.client.database(&self.config.database);
                // Best-effort drop; a missing namespace is not an error for our purpose.
                ignore_error(
                    "mongodb overwrite: staging drop before begin (ignored)",
                    db.collection::<Document>(&self.staging_collection())
                        .drop()
                        .await,
                );
                self.sweep_staging().await?;
                self.clone_destination_shape().await
            })
            .await
    }

    /// Atomically replace the destination via MongoDB's `renameCollection` with
    /// `dropTarget: true`: the freshly-loaded staging collection is renamed over
    /// the real one in a single server-side operation, so a reader never sees a
    /// half-replaced collection and a mid-run failure (before this point) leaves
    /// the old collection untouched.
    ///
    /// Requires the `renameCollection` privilege and that both collections live
    /// in the same database. `renameCollection` is not supported on sharded
    /// collections — a documented limitation of overwrite on MongoDB.
    async fn publish(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        calls
            .call_once("commit_overwrite", async {
                let from = format!("{}.{}", self.config.database, self.staging_collection());
                let to = format!("{}.{}", self.config.database, self.config.collection);
                self.client
                    .database("admin")
                    .run_command(bson::doc! {
                        "renameCollection": from,
                        "to": to,
                        "dropTarget": true,
                    })
                    .await
                    .map_err(sink_err("mongodb overwrite swap (renameCollection) failed"))?;
                Ok(())
            })
            .await
    }

    /// Drop the staging collection so a failed/cancelled overwrite leaves
    /// nothing behind. Best-effort — the destination was never touched.
    async fn discard(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        calls
            .call_once("abort_overwrite", async {
                ignore_error(
                    "mongodb overwrite: staging drop on abort (ignored)",
                    self.client
                        .database(&self.config.database)
                        .collection::<Document>(&self.staging_collection())
                        .drop()
                        .await,
                );
                Ok(())
            })
            .await
    }

    /// Probe for this run's staging collection (read-only); without a run
    /// token (the `faucet status` probe) the untokened staging or any run's.
    async fn staged(&self, calls: &CallSlot) -> Result<bool, FaucetError> {
        calls
            .call_once("overwrite_staging_exists", async {
                let names = self
                    .client
                    .database(&self.config.database)
                    .list_collection_names()
                    .filter(bson::doc! { "name": self.staging_collection() })
                    .await
                    .map_err(|e| FaucetError::Sink(format!("mongodb staging probe failed: {e}")))?;
                if !names.is_empty() {
                    return Ok(true);
                }
                Ok(self.overwrite_run.is_none() && !self.tokened_staging().await?.is_empty())
            })
            .await
    }
}

#[async_trait]
impl CommitTokenDriver for MongoDriver {
    /// Read the current watermark for `scope` from the
    /// [`_faucet_commit_token`](faucet_core::idempotency::COMMIT_TOKEN_TABLE)
    /// collection. Returns `Ok(None)` for an unknown scope (or a missing
    /// collection). The token is opaque and returned verbatim — never parsed.
    async fn last_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        calls
            .call_once("last_committed_token", async {
                let doc = self
                    .commit_token_collection()
                    .find_one(commit_token_filter(&self.token_key(scope)))
                    .await
                    .map_err(sink_err("MongoDB commit-token read failed"))?;
                doc.map(|d| token_from_commit_doc(&d)).transpose()
            })
            .await
    }

    /// The destination qualifies the watermark `_id` (R321).
    fn token_qualifier(&self) -> Option<String> {
        Some(SinkDriver::dataset_uri(self))
    }

    async fn legacy_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        calls
            .call_once("last_committed_token", async {
                let doc = self
                    .commit_token_collection()
                    .find_one(commit_token_filter(scope))
                    .await
                    .map_err(sink_err("MongoDB commit-token read failed"))?;
                doc.map(|d| token_from_commit_doc(&d)).transpose()
            })
            .await
    }

    /// Advance-only: insert the qualified document if absent (a duplicate-key
    /// answer means it exists), then raise a lower token with a conditional
    /// update. Tokens are fixed width, so `$lt` on text is sequence order.
    async fn adopt_token(
        &self,
        calls: &CallSlot,
        scope: &str,
        legacy_token: &str,
    ) -> Result<(), FaucetError> {
        let key = self.token_key(scope);
        calls
            .call_once("adopt_token", async {
                let coll = self.commit_token_collection();
                match coll.insert_one(commit_token_doc(&key, legacy_token)).await {
                    Ok(_) => return Ok(()),
                    Err(e) if e.to_string().contains("E11000") => {}
                    Err(e) => return Err(sink_err("MongoDB commit-token adopt failed")(e)),
                }
                coll.update_one(
                    bson::doc! {
                        "_id": &key,
                        faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL: { "$lt": legacy_token },
                    },
                    bson::doc! { "$set": {
                        faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL: legacy_token,
                    } },
                )
                .await
                .map(|_| ())
                .map_err(sink_err("MongoDB commit-token adopt failed"))
            })
            .await
    }

    async fn write_with_token(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<faucet_core::WriteReport, FaucetError> {
        let n = self.write_idempotent(calls, records, scope, token).await?;
        Ok(if self.dedups_by_key() {
            faucet_core::WriteReport::keyed(records.len(), n)
        } else {
            faucet_core::WriteReport::accepted(n)
        })
    }
}

#[async_trait]
impl CleanupDriver for MongoDriver {
    async fn delete_absent(
        &self,
        calls: &CallSlot,
        scope: &std::collections::BTreeMap<String, Value>,
        seen: &faucet_core::SeenKeys,
    ) -> Result<u64, FaucetError> {
        calls
            .call_once("cleanup_scope", async {
                self.cleanup_scope_impl(scope, seen).await
            })
            .await
    }
}

impl MongoDriver {
    /// Write records to MongoDB.
    ///
    /// When `config.batch_size > 0` and the input slice is larger than
    /// `batch_size`, the slice is split into chunks of `batch_size` documents
    /// and each chunk is sent as a separate `insert_many` call. When
    /// `config.batch_size == 0`, the entire slice is sent in a single
    /// `insert_many` request — useful when upstream `StreamPage`s are already
    /// sized for MongoDB's preferred per-request limits.
    async fn write_records(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<usize, FaucetError> {
        calls
            .call_once("write_batch", async {
                if records.is_empty() {
                    return Ok(0);
                }

                // Upsert / delete routing: plan the page (dedup last-write-wins, strip
                // the delete marker) and apply per-document `replace_one(upsert)` /
                // `delete_one` ops. Append falls through to the `insert_many` fast path.
                if matches!(
                    self.config.write.write_mode,
                    faucet_core::WriteMode::Upsert | faucet_core::WriteMode::Delete
                ) {
                    if let Some((idx, msg)) =
                        faucet_core::key_failures(records, &self.config.write).first()
                    {
                        return Err(FaucetError::Sink(format!(
                            "mongodb {}: row {idx}: {msg}",
                            self.config.write.write_mode.as_str()
                        )));
                    }
                    return self.apply_runs(records).await;
                }

                // Append and overwrite are insert-shaped; overwrite inserts land in the
                // staging collection via `effective_collection`.
                let collection = self
                    .client
                    .database(&self.config.database)
                    .collection::<Document>(&self.effective_collection());

                // `batch_size = 0` is the "no batching" sentinel: forward whatever
                // upstream handed us as a single `insert_many`, preserving
                // `StreamPage` framing. Otherwise re-chunk into `batch_size` slices.
                let effective_chunk = if self.config.batch_size == 0 {
                    records.len()
                } else {
                    self.config.batch_size
                };

                let mut total_written = 0usize;

                for chunk in records.chunks(effective_chunk) {
                    let docs: Vec<Document> = chunk
                        .iter()
                        .map(Self::value_to_document)
                        .collect::<Result<Vec<_>, _>>()?;

                    let opts = mongodb::options::InsertManyOptions::builder()
                        .ordered(self.config.ordered)
                        .build();
                    collection
                        .insert_many(&docs)
                        .with_options(opts)
                        .await
                        .map_err(|e| {
                            FaucetError::Sink(format!("MongoDB insert_many failed: {e}"))
                        })?;

                    total_written += docs.len();
                    tracing::debug!(batch_size = docs.len(), "MongoDB batch inserted");
                }

                tracing::info!(
                    records = total_written,
                    database = %self.config.database,
                    collection = %self.config.collection,
                    "MongoDB write complete"
                );

                Ok(total_written)
            })
            .await
    }

    /// Write a batch and report per-row outcomes.
    ///
    /// In append and overwrite mode each document gets its own outcome: one
    /// the server rejects, or that is not a JSON object, fails alone and the
    /// rest are inserted (see `insert_partial`).
    /// In upsert/delete mode the good rows are applied (upserts + deletes), and
    /// only the rows whose key could not be extracted (missing / null key) are
    /// reported as `Err` so the pipeline routes them to the DLQ per-row instead
    /// of sending the whole page.
    async fn write_rows(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
        if !matches!(
            self.config.write.write_mode,
            faucet_core::WriteMode::Upsert | faucet_core::WriteMode::Delete
        ) {
            return self.insert_partial(calls, records).await;
        }

        let failed = faucet_core::key_failures(records, &self.config.write);
        let refused = calls
            .call_once("write_batch_partial", self.apply_runs_partial(records))
            .await?;

        let mut outcomes: Vec<faucet_core::RowOutcome> = records.iter().map(|_| Ok(())).collect();
        // Rows whose key a refused op addressed fail with that op's message;
        // rows coalesced into the op share its outcome.
        if !refused.is_empty() {
            let key = &self.config.write.key;
            for (i, rec) in records.iter().enumerate() {
                if let Some(k) = faucet_core::write_mode::record_key(rec, key)
                    && let Some(msg) = refused.get(&typed_key_id(&k))
                {
                    outcomes[i] = Err(FaucetError::Sink(format!(
                        "mongodb {}: {msg}",
                        self.config.write.write_mode.as_str()
                    )));
                }
            }
        }
        for (idx, msg) in &failed {
            outcomes[*idx] = Err(FaucetError::Sink(format!(
                "mongodb {}: {msg}",
                self.config.write.write_mode.as_str()
            )));
        }
        Ok(outcomes)
    }

    /// Write one page and its commit-token watermark **atomically**, inside a
    /// single multi-document transaction.
    ///
    /// Requires a **replica set or sharded cluster** — MongoDB transactions
    /// are unavailable on a standalone server, and that failure is surfaced
    /// as a self-explanatory typed error.
    ///
    /// Semantics on this path (vs. the at-least-once `write_batch`):
    /// - **One page = one transaction.** Append mode inserts the whole page
    ///   in a single `insert_many` — `batch_size` re-chunking does NOT apply
    ///   here (chunking would break page↔watermark atomicity). Size pages via
    ///   the source's `batch_size` instead.
    /// - **Upsert/delete ops** are one ordered `bulkWrite` in the session on
    ///   MongoDB 8.0+, and run one by one below it (a `ClientSession` cannot
    ///   be used concurrently).
    /// - The commit is retried while the driver reports
    ///   `UnknownTransactionCommitResult` (bounded), per the driver's
    ///   recommended pattern; any other failure aborts the transaction
    ///   (best-effort) and surfaces the original error.
    async fn write_idempotent(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<usize, FaucetError> {
        calls
            .call_once("write_batch_idempotent", async {
                self.ensure_exactly_once_collections().await?;

                // Prepare (plan + convert to BSON) BEFORE the transaction so a
                // key-extraction or conversion failure aborts without ever opening a
                // transaction — mirroring the postgres sink's fail-fast on plan errors.
                let prepared =
                    if matches!(self.config.write.write_mode, faucet_core::WriteMode::Append) {
                        PreparedWrite::Append(
                            records
                                .iter()
                                .map(Self::value_to_document)
                                .collect::<Result<Vec<_>, _>>()?,
                        )
                    } else {
                        if let Some((idx, msg)) =
                            faucet_core::key_failures(records, &self.config.write).first()
                        {
                            return Err(FaucetError::Sink(format!(
                                "mongodb {}: row {idx}: {msg}",
                                self.config.write.write_mode.as_str()
                            )));
                        }
                        // Ordered runs: keys a collection collation may equate
                        // apply in page order (R59/R60).
                        let mut ops = Vec::new();
                        let fold = self.key_fold().await;
                        for plan in faucet_core::write_mode::plan_writes_runs_with(
                            records,
                            &self.config.write,
                            fold,
                        ) {
                            ops.extend(self.build_plan_ops(&plan)?);
                        }
                        PreparedWrite::Planned(ops)
                    };

                let use_bulk =
                    matches!(prepared, PreparedWrite::Planned(_)) && self.uses_bulk_write().await;
                let mut session =
                    self.client.start_session().await.map_err(|e| {
                        FaucetError::Sink(format!("MongoDB session start failed: {e}"))
                    })?;
                // `w: majority` explicitly: with the client default (`w:1` before
                // MongoDB 5.0 and on arbiter topologies) a committed page and its
                // watermark can roll back after a failover (#789 MSG-71).
                session
                    .start_transaction()
                    .write_concern(mongodb::options::WriteConcern::majority())
                    .await
                    .map_err(txn_err("MongoDB transaction start failed"))?;

                let written = match self
                    .apply_in_transaction(&mut session, prepared, scope, token, use_bulk)
                    .await
                {
                    Ok(written) => written,
                    Err(e) => {
                        // Best-effort abort so the server releases the transaction's
                        // locks promptly; the original error is what matters.
                        ignore_error(
                            "MongoDB abort_transaction failed (best-effort)",
                            session.abort_transaction().await,
                        );
                        return Err(e);
                    }
                };

                // Driver-recommended commit retry: `commit_transaction` is itself
                // retryable while the error carries the UnknownTransactionCommitResult
                // label (e.g. a primary failover mid-commit). Bounded so a persistent
                // outage surfaces instead of spinning forever.
                let mut attempt = 0usize;
                while let Err(e) = session.commit_transaction().await {
                    let unknown =
                        e.contains_label(mongodb::error::UNKNOWN_TRANSACTION_COMMIT_RESULT);
                    if !retry_commit(&e, unknown, &mut attempt) {
                        return Err(txn_err("MongoDB transaction commit failed")(e));
                    }
                }

                tracing::info!(
                    records = written,
                    scope,
                    token,
                    database = %self.config.database,
                    collection = %self.config.collection,
                    "MongoDB exactly-once page committed with watermark"
                );

                Ok(written)
            })
            .await
    }
}

/// `mongodb://hosts/<db>/<collection>` with the URI's credentials, path
/// (auth database) and query options removed, so a URI carrying options
/// still yields one well-formed, stable catalog identity (#789 MSG-92).
pub(crate) fn collection_uri(connection_uri: &str, database: &str, collection: &str) -> String {
    let base = faucet_core::redacted_uri_authority(connection_uri);
    format!("{base}/{database}/{collection}")
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_failed_command_fails_every_later_run_as_not_sent() {
        let key = vec!["id".to_string()];
        let run = |ids: &[i64], del: &[i64]| faucet_core::WritePlan {
            upserts: ids.iter().map(|i| json!({"id": i})).collect(),
            deletes: del
                .iter()
                .map(|i| faucet_core::KeyTuple(vec![("id".to_string(), json!(i))]))
                .collect(),
            failed: Vec::new(),
        };
        // Run 2 of 3 failed as a whole: run 3 (an upsert and a delete) was
        // never sent and must not be reported written.
        let mut failed = std::collections::HashMap::new();
        super::fail_unsent(
            vec![run(&[30], &[31])].into_iter(),
            &key,
            "connection reset",
            &mut failed,
        );
        assert_eq!(failed.len(), 2, "{failed:?}");
        assert!(
            failed.values().all(|m| m.starts_with("not sent")),
            "{failed:?}"
        );
        assert!(failed.contains_key("[30]") && failed.contains_key("[31]"));
    }

    #[test]
    fn the_default_collation_keeps_distinct_non_ascii_keys_in_one_run() {
        let spec = faucet_core::WriteSpec {
            write_mode: faucet_core::WriteMode::Upsert,
            key: vec!["id".to_string()],
            delete_marker: None,
            rollback: None,
        };
        let records: Vec<Value> = (0..1000)
            .map(|i| json!({"id": format!("\u{e9}clair-{i}")}))
            .collect();
        let exact =
            faucet_core::write_mode::plan_writes_runs_with(&records, &spec, super::exact_fold);
        assert_eq!(exact.len(), 1, "one bulkWrite on the default collation");
        assert_eq!(exact[0].upserts.len(), 1000);
        // A collection with a collation keeps the conservative fold, which
        // cuts these keys into runs.
        let folded =
            faucet_core::write_mode::plan_writes_runs_with(&records, &spec, super::mongo_fold);
        assert!(folded.len() > 1);
    }
    use super::*;
    use serde_json::json;

    #[test]
    fn an_unknown_outcome_fails_pending_rows_never_the_whole_call() {
        // The cut insert may have landed, so even with nothing confirmed the
        // call reports per row rather than "nothing committed".
        let pending = vec![(1usize, Document::new())];
        let rows = outcome_unknown("deadline", &pending, vec![Ok(()), Ok(())]).unwrap();
        assert!(rows[0].is_ok());
        let msg = rows[1].as_ref().unwrap_err().to_string();
        assert!(
            msg.contains("may have been inserted") && msg.contains("deadline"),
            "{msg}"
        );
    }

    #[test]
    fn a_transport_failure_may_have_been_applied() {
        // A dropped connection can follow an insert the server applied; only
        // a driver-side refusal (covered against a live server by the
        // oversized-document test) proves nothing was sent.
        let io = mongodb::error::Error::from(std::io::Error::other("connection reset"));
        assert!(!never_sent(&io));
        assert!(!never_sent(&mongodb::error::Error::custom("boom")));
    }

    #[test]
    fn driver_errors_keep_their_context() {
        let e = || mongodb::error::Error::custom("boom");
        let msg = sink_err("MongoDB commit-token read failed")(e()).to_string();
        assert!(msg.contains("MongoDB commit-token read failed: "), "{msg}");
        let msg = txn_err("MongoDB transaction start failed")(e()).to_string();
        assert!(msg.contains("MongoDB transaction start failed"), "{msg}");
        ignore_error("best-effort", Err::<(), _>(e()));
        ignore_error("best-effort", Ok(()));
    }

    #[test]
    fn commit_retries_only_an_unknown_outcome_and_only_so_often() {
        let mut attempt = 0;
        assert!(!retry_commit(&"refused", false, &mut attempt));
        for _ in 0..MAX_COMMIT_RETRIES {
            assert!(retry_commit(&"unknown", true, &mut attempt));
        }
        assert!(!retry_commit(&"unknown", true, &mut attempt));
        assert_eq!(attempt, MAX_COMMIT_RETRIES);
    }

    #[test]
    fn only_a_hello_reply_from_8_0_or_later_enables_bulk_write() {
        assert!(hello_supports_bulk_write(
            &bson::doc! {"maxWireVersion": 25}
        ));
        assert!(hello_supports_bulk_write(
            &bson::doc! {"maxWireVersion": 27_i64}
        ));
        assert!(hello_supports_bulk_write(
            &bson::doc! {"maxWireVersion": 25.0}
        ));
        assert!(!hello_supports_bulk_write(
            &bson::doc! {"maxWireVersion": 24}
        ));
        assert!(!hello_supports_bulk_write(
            &bson::doc! {"maxWireVersion": "25"}
        ));
        assert!(!hello_supports_bulk_write(&bson::doc! {"ok": 1}));
    }

    #[test]
    fn bulk_models_keep_plan_order_kind_and_namespace() {
        let namespace = mongodb::Namespace::new("db", "coll");
        let (models, upserts) = bulk_models(
            &namespace,
            vec![
                PlannedOp::Upsert(bson::doc! {"_id": 1}, bson::doc! {"_id": 1, "v": "a"}),
                PlannedOp::Delete(bson::doc! {"_id": 2}),
                PlannedOp::Upsert(bson::doc! {"_id": 3}, bson::doc! {"_id": 3}),
            ],
        );
        assert_eq!(upserts, vec![true, false, true]);
        assert_eq!(models.len(), 3);
        match &models[0] {
            mongodb::options::WriteModel::ReplaceOne(m) => {
                assert_eq!(m.namespace, namespace);
                assert_eq!(m.filter, bson::doc! {"_id": 1});
                assert_eq!(m.replacement, bson::doc! {"_id": 1, "v": "a"});
                assert_eq!(m.upsert, Some(true));
            }
            other => panic!("not a replace: {other:?}"),
        }
        match &models[1] {
            mongodb::options::WriteModel::DeleteOne(m) => {
                assert_eq!(m.namespace, namespace);
                assert_eq!(m.filter, bson::doc! {"_id": 2});
            }
            other => panic!("not a delete: {other:?}"),
        }
    }

    fn write_error(code: i32, message: &str) -> mongodb::error::WriteError {
        bson::from_document(bson::doc! {"code": code, "errmsg": message}).unwrap()
    }

    #[test]
    fn a_bulk_error_names_its_lowest_refused_op_as_a_single_write_error() {
        use mongodb::error::{BulkWriteError, ErrorKind, WriteFailure};
        let mut bulk = BulkWriteError::default();
        bulk.write_errors.insert(7, write_error(11000, "later"));
        bulk.write_errors.insert(2, write_error(11000, "dup key"));
        let single: mongodb::error::Error =
            ErrorKind::Write(WriteFailure::WriteError(write_error(11000, "dup key"))).into();
        match classify_bulk_error(ErrorKind::BulkWrite(bulk).into()) {
            BulkFailure::Op(index, e, _) => {
                assert_eq!(index, 2);
                assert_eq!(e.to_string(), single.to_string());
            }
            _ => panic!("not an op failure"),
        }
    }

    #[test]
    fn a_bulk_error_without_a_refused_op_is_the_commands_failure() {
        use mongodb::error::{BulkWriteError, ErrorKind};
        assert!(matches!(
            classify_bulk_error(ErrorKind::BulkWrite(BulkWriteError::default()).into()),
            BulkFailure::Command(_)
        ));
        assert!(matches!(
            classify_bulk_error(mongodb::error::Error::custom("transport")),
            BulkFailure::Command(_)
        ));
    }

    fn command_error(code: i32, code_name: &str) -> mongodb::error::Error {
        let c: mongodb::error::CommandError =
            bson::from_document(bson::doc! {"code": code, "codeName": code_name, "errmsg": "no"})
                .unwrap();
        mongodb::error::ErrorKind::Command(c).into()
    }

    #[test]
    fn a_server_that_refuses_the_command_reads_as_unsupported() {
        for (code, name) in [(59, "CommandNotFound"), (115, "CommandNotSupported")] {
            assert!(
                matches!(
                    classify_bulk_error(command_error(code, name)),
                    BulkFailure::Unsupported(_)
                ),
                "{name}"
            );
        }
        for (code, name) in [(13, "Unauthorized"), (11600, "InterruptedAtShutdown")] {
            assert!(
                matches!(
                    classify_bulk_error(command_error(code, name)),
                    BulkFailure::Command(_)
                ),
                "{name}"
            );
        }
    }

    #[test]
    fn collection_uris_drop_credentials_paths_and_options() {
        assert_eq!(
            collection_uri("mongodb://u:p@h1:27017,h2/admin?replicaSet=rs", "db", "c"),
            "mongodb://h1:27017,h2/db/c"
        );
        assert_eq!(
            collection_uri("mongodb+srv://cluster.example.net", "db", "c"),
            "mongodb+srv://cluster.example.net/db/c"
        );
        assert_eq!(collection_uri("localhost", "db", "c"), "localhost/db/c");
    }

    #[test]
    fn staging_index_specs_skip_id_and_clustered_and_drop_ns() {
        let specs = staging_index_specs(vec![
            bson::doc! { "v": 2, "key": { "_id": 1 }, "name": "_id_" },
            bson::doc! { "v": 2, "key": { "_id": 1 }, "name": "clus", "clustered": true },
            bson::doc! { "v": 2, "key": { "email": 1 }, "name": "email_1", "unique": true, "ns": "d.c" },
        ]);
        assert_eq!(
            specs,
            vec![bson::doc! { "v": 2, "key": { "email": 1 }, "name": "email_1", "unique": true }]
        );
    }

    #[test]
    fn insert_step_settles_unordered_batches_and_resumes_ordered_ones() {
        let rejected = vec![(3, "dup".to_string()), (1, "bad".to_string())];
        let none = std::collections::HashSet::new();
        let step = insert_step(5, false, &rejected, &none);
        assert_eq!(step.consumed, 5);
        assert_eq!(
            step.failed.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
            vec![1, 3]
        );
        let step = insert_step(5, true, &rejected, &none);
        assert_eq!(step.consumed, 2);
        assert_eq!(step.failed, vec![(1, "bad".to_string())]);
        let step = insert_step(4, true, &[], &none);
        assert_eq!((step.consumed, step.failed.len()), (4, 0));
    }

    #[test]
    fn an_ordered_step_stops_at_a_landed_document() {
        let landed: std::collections::HashSet<usize> = [2].into_iter().collect();
        let step = insert_step(5, true, &[(4, "dup".to_string())], &landed);
        assert_eq!((step.consumed, step.failed.len()), (3, 0));
        let step = insert_step(5, true, &[(1, "bad".to_string())], &landed);
        assert_eq!(step.consumed, 2);
        assert_eq!(step.failed, vec![(1, "bad".to_string())]);
        let step = insert_step(5, false, &[(4, "dup".to_string())], &landed);
        assert_eq!(step.consumed, 5);
        assert_eq!(step.failed, vec![(4, "dup".to_string())]);
    }

    #[test]
    fn read_back_candidates_settle_found_missing_and_unknown() {
        let candidates = || vec![(0, "dup _id".to_string()), (1, "dup email".to_string())];
        let found: std::collections::HashSet<usize> = [0].into_iter().collect();
        let (rejected, landed) =
            settle_candidates(candidates(), vec![(2, "invalid".to_string())], Ok(&found));
        assert_eq!(landed, found);
        assert_eq!(
            rejected,
            vec![(2, "invalid".to_string()), (1, "dup email".to_string())]
        );
        let err = FaucetError::Sink("down".into());
        let (rejected, landed) = settle_candidates(candidates(), Vec::new(), Err(&err));
        assert!(landed.is_empty());
        assert_eq!(rejected.len(), 2);
        assert!(rejected[0].1.contains("could not confirm"), "{rejected:?}");
    }

    #[test]
    fn a_resend_reads_back_duplicates_of_generated_ids() {
        let rejected = || {
            vec![
                (0, DUPLICATE_KEY, "dup".to_string()),
                (1, DUPLICATE_KEY, "dup".to_string()),
                (2, 121, "invalid".to_string()),
            ]
        };
        let generated = |pos: usize| pos == 0;
        let (candidates, others) = resend_duplicates(rejected(), true, generated);
        assert_eq!(
            candidates,
            vec![(0, "dup".to_string())],
            "only a generated id's duplicate on a re-send may have landed"
        );
        assert_eq!(
            others,
            vec![(1, "dup".to_string()), (2, "invalid".to_string())]
        );
        let (candidates, others) = resend_duplicates(rejected(), false, generated);
        assert!(candidates.is_empty());
        assert_eq!(others.len(), 3);
    }

    #[test]
    fn first_batch_reads_the_cursor_or_nothing() {
        let reply = bson::doc! { "cursor": { "firstBatch": [ { "name": "a" }, 7 ] }, "ok": 1 };
        assert_eq!(first_batch(&reply), vec![bson::doc! { "name": "a" }]);
        assert!(first_batch(&bson::doc! { "ok": 1 }).is_empty());
    }

    // dataset_uri test is skipped: MongoSink::new() requires a live MongoDB
    // connection (Client::with_uri_str connects in new()), and no offline
    // constructor exists.

    #[test]
    fn key_values_that_read_as_operators_are_refused() {
        let mut m = Map::new();
        m.insert("id".into(), serde_json::json!({"$ne": null}));
        assert!(super::json_map_to_bson_filter(&m).is_err());
        let mut nested = Map::new();
        nested.insert("id".into(), serde_json::json!({"a": [{"$gt": 1}]}));
        assert!(super::json_map_to_bson_filter(&nested).is_err());
        let mut plain = Map::new();
        plain.insert("id".into(), serde_json::json!({"a": "$not-an-operator"}));
        assert!(super::json_map_to_bson_filter(&plain).is_ok());
        let mut oid = Map::new();
        oid.insert(
            "_id".into(),
            serde_json::json!({"$oid": "507f1f77bcf86cd799439011"}),
        );
        let doc = super::json_map_to_bson_filter(&oid).expect("an ObjectId key is a plain value");
        assert!(matches!(doc.get("_id"), Some(Bson::ObjectId(_))));
        let mut date = Map::new();
        date.insert(
            "at".into(),
            serde_json::json!({"$date": "2026-01-01T00:00:00Z"}),
        );
        assert!(super::json_map_to_bson_filter(&date).is_ok());
        let mut regex = Map::new();
        regex.insert(
            "id".into(),
            serde_json::json!({"$regularExpression": {"pattern": ".*", "options": ""}}),
        );
        assert!(super::json_map_to_bson_filter(&regex).is_err());
        assert!(super::check_filter_json("id", &serde_json::json!({"$gt": 1})).is_err());
    }

    #[test]
    fn filter_doc_from_key_tuple() {
        let kt = faucet_core::KeyTuple(vec![
            ("tenant".to_string(), serde_json::json!("acme")),
            ("id".to_string(), serde_json::json!(7)),
        ]);
        let m = faucet_core::key_to_filter(&kt);
        assert_eq!(m.get("tenant"), Some(&serde_json::json!("acme")));
        assert_eq!(m.get("id"), Some(&serde_json::json!(7)));
        // and it converts to a bson filter Document via the sink's converter:
        let doc = super::json_map_to_bson_filter(&m).expect("filter converts to bson");
        assert_eq!(doc.get_str("tenant").unwrap(), "acme");
        assert_eq!(doc.get_i64("id").unwrap(), 7);
    }

    #[test]
    fn filter_from_row_pulls_only_key_columns() {
        let row = json!({"_id": 5, "name": "a", "extra": true});
        let doc = MongoSink::filter_from_row(&row, &["_id".to_string()]).expect("filter");
        assert_eq!(doc.get_i64("_id").unwrap(), 5);
        assert!(
            !doc.contains_key("name"),
            "filter must contain only key columns"
        );
        assert!(!doc.contains_key("extra"));
    }

    #[test]
    fn value_to_document_object() {
        let val = json!({"name": "Alice", "age": 30});
        let doc = MongoSink::value_to_document(&val).unwrap();
        assert_eq!(doc.get_str("name").unwrap(), "Alice");
        assert_eq!(doc.get_i64("age").unwrap(), 30);
    }

    #[test]
    fn value_to_document_non_object_fails() {
        let val = json!([1, 2, 3]);
        let result = MongoSink::value_to_document(&val);
        assert!(result.is_err());
        assert!(matches!(result, Err(FaucetError::Sink(_))));
    }

    #[test]
    fn value_to_document_string_fails() {
        let val = json!("not an object");
        let result = MongoSink::value_to_document(&val);
        assert!(result.is_err());
    }

    #[test]
    fn value_to_document_nested() {
        let val = json!({"user": {"name": "Bob"}, "tags": ["a", "b"]});
        let doc = MongoSink::value_to_document(&val).unwrap();
        let inner = doc.get_document("user").unwrap();
        assert_eq!(inner.get_str("name").unwrap(), "Bob");
    }

    #[test]
    fn value_to_document_empty_object() {
        let val = json!({});
        let doc = MongoSink::value_to_document(&val).unwrap();
        assert!(doc.is_empty());
    }

    #[test]
    fn value_to_document_null_fails() {
        let val = Value::Null;
        let result = MongoSink::value_to_document(&val);
        assert!(result.is_err());
    }

    // -- exactly-once pure helpers ------------------------------------------

    #[test]
    fn commit_token_filter_uses_scope_as_id() {
        let filter = super::commit_token_filter("pipe::row");
        assert_eq!(filter.len(), 1, "filter must match on _id only");
        assert_eq!(filter.get_str("_id").unwrap(), "pipe::row");
    }

    #[test]
    fn commit_token_doc_shape() {
        let doc = super::commit_token_doc("pipe::row", "00000000000000000042");
        assert_eq!(doc.get_str("_id").unwrap(), "pipe::row");
        assert_eq!(
            doc.get_str(faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL)
                .unwrap(),
            "00000000000000000042"
        );
        assert_eq!(doc.len(), 2, "watermark doc carries only _id + token");
    }

    #[test]
    fn commit_token_doc_token_is_opaque() {
        // Tokens may carry '#' + JSON payload; the doc must store it verbatim.
        let token = r##"00000000000000000007#{"lsn":"0/16B3748"}"##;
        let doc = super::commit_token_doc("s", token);
        assert_eq!(
            doc.get_str(faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL)
                .unwrap(),
            token
        );
    }

    #[test]
    fn token_from_commit_doc_reads_string_token() {
        let doc = super::commit_token_doc("s", "tok-1");
        assert_eq!(super::token_from_commit_doc(&doc).unwrap(), "tok-1");
    }

    #[test]
    fn token_from_commit_doc_missing_field_is_typed_error() {
        let doc = bson::doc! { "_id": "s" };
        let err = super::token_from_commit_doc(&doc).unwrap_err();
        match err {
            FaucetError::Sink(m) => assert!(m.contains("missing"), "got: {m}"),
            other => panic!("expected Sink error, got {other:?}"),
        }
    }

    #[test]
    fn token_from_commit_doc_non_string_token_is_typed_error() {
        let doc = bson::doc! { "_id": "s", "token": 42_i64 };
        let err = super::token_from_commit_doc(&doc).unwrap_err();
        match err {
            FaucetError::Sink(m) => assert!(m.contains("expected a string"), "got: {m}"),
            other => panic!("expected Sink error, got {other:?}"),
        }
    }

    #[test]
    fn transactions_unsupported_detects_standalone_message() {
        // The canonical standalone-server message (code 20, IllegalOperation).
        assert!(super::is_transactions_unsupported(
            "Command failed: Transaction numbers are only allowed on a replica set member or mongos"
        ));
        // Case-insensitive.
        assert!(super::is_transactions_unsupported(
            "TRANSACTION NUMBERS ARE ONLY ALLOWED ON A REPLICA SET MEMBER OR MONGOS"
        ));
        // The Rust driver's rewrite of the same server error (what actually
        // surfaces from a standalone `mongod` through mongodb v3).
        assert!(super::is_transactions_unsupported(
            "Kind: Command failed: Error code 20 (IllegalOperation): This MongoDB deployment \
             does not support retryable writes. Please add retryWrites=false to your \
             connection string."
        ));
        // Alternate phrasing.
        assert!(super::is_transactions_unsupported(
            "Transactions are not supported by this deployment"
        ));
    }

    #[test]
    fn transactions_unsupported_ignores_other_errors() {
        assert!(!super::is_transactions_unsupported("duplicate key error"));
        assert!(!super::is_transactions_unsupported(
            "connection refused: mongodb://localhost:27017"
        ));
        assert!(!super::is_transactions_unsupported(""));
    }

    #[test]
    fn classify_transaction_error_maps_standalone_to_replica_set_message() {
        let orig = "Transaction numbers are only allowed on a replica set member or mongos";
        let err = super::classify_transaction_error("MongoDB insert_many failed", orig);
        match err {
            FaucetError::Sink(m) => {
                assert!(
                    m.contains("requires a replica set or sharded cluster"),
                    "got: {m}"
                );
                assert!(m.contains("write_batch_idempotent"), "got: {m}");
                assert!(m.contains(orig), "original error must be preserved: {m}");
            }
            other => panic!("expected Sink error, got {other:?}"),
        }
    }

    #[test]
    fn classify_transaction_error_keeps_context_for_other_errors() {
        let err = super::classify_transaction_error("MongoDB commit failed", "network timeout");
        match err {
            FaucetError::Sink(m) => {
                assert_eq!(m, "MongoDB commit failed: network timeout");
            }
            other => panic!("expected Sink error, got {other:?}"),
        }
    }

    #[test]
    fn namespace_exists_code_predicate() {
        assert!(super::is_namespace_exists_code(Some(48)));
        assert!(!super::is_namespace_exists_code(Some(20)));
        assert!(!super::is_namespace_exists_code(None));
    }

    // -- scoped cleanup (#478) pure helpers ---------------------------------

    fn kt(pairs: &[(&str, Value)]) -> faucet_core::KeyTuple {
        faucet_core::KeyTuple(
            pairs
                .iter()
                .map(|(c, v)| (c.to_string(), v.clone()))
                .collect(),
        )
    }

    fn scope_of(pairs: &[(&str, Value)]) -> std::collections::BTreeMap<String, Value> {
        pairs
            .iter()
            .map(|(c, v)| (c.to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn cleanup_filter_single_key_uses_nin() {
        let filter = super::cleanup_filter_json(
            &scope_of(&[("contact_id", json!(7))]),
            &["id".to_string()],
            &[kt(&[("id", json!(1))]), kt(&[("id", json!("a"))])],
        );
        assert_eq!(
            filter,
            json!({"$and": [
                {"contact_id": 7},
                {"id": {"$nin": [1, "a"]}},
            ]})
        );
    }

    #[test]
    fn cleanup_filter_composite_key_uses_nor_of_tuples() {
        // No tuple `$nin` in BSON — a composite key becomes "matches none of the
        // written tuples", with each tuple compared as a whole.
        let filter = super::cleanup_filter_json(
            &scope_of(&[("contact_id", json!(7))]),
            &["tenant".to_string(), "id".to_string()],
            &[
                kt(&[("tenant", json!("acme")), ("id", json!(1))]),
                kt(&[("tenant", json!("acme")), ("id", json!(2))]),
            ],
        );
        assert_eq!(
            filter,
            json!({"$and": [
                {"contact_id": 7},
                {"$nor": [
                    {"tenant": "acme", "id": 1},
                    {"tenant": "acme", "id": 2},
                ]},
            ]})
        );
    }

    #[test]
    fn cleanup_filter_empty_seen_deletes_the_whole_scope() {
        // The motivating case: the source says "this scope is now empty", so the
        // filter must be the scope predicate alone — NOT a no-op, and not an
        // empty `$nin`/`$nor` (an empty `$nor` is rejected by the server).
        let filter = super::cleanup_filter_json(
            &scope_of(&[("contact_id", json!(7))]),
            &["id".to_string()],
            &[],
        );
        assert_eq!(filter, json!({"$and": [{"contact_id": 7}]}));
    }

    #[test]
    fn cleanup_filter_over_an_empty_scope_covers_the_whole_collection() {
        let filter = super::cleanup_filter_json(
            &scope_of(&[]),
            &["id".to_string()],
            &[kt(&[("id", json!(1))])],
        );
        assert_eq!(filter, json!({"$and": [{"id": {"$nin": [1]}}]}));
        let all = super::cleanup_filter_json(&scope_of(&[]), &["id".to_string()], &[]);
        assert_eq!(all, json!({}), "an empty `$and` is refused by the server");
    }

    #[test]
    fn cleanup_filter_keeps_scope_when_it_overlaps_the_key() {
        // Regression guard: as sibling fields in one document, the second
        // `contact_id` would overwrite the first and the delete would widen to
        // the whole collection. Separate `$and` clauses keep both predicates.
        let filter = super::cleanup_filter_json(
            &scope_of(&[("contact_id", json!(7))]),
            &["contact_id".to_string(), "assoc_id".to_string()],
            &[kt(&[("contact_id", json!(7)), ("assoc_id", json!(1))])],
        );
        let clauses = filter["$and"].as_array().expect("$and array");
        assert_eq!(clauses.len(), 2, "{filter}");
        assert_eq!(clauses[0], json!({"contact_id": 7}), "scope survives");
        assert_eq!(
            clauses[1],
            json!({"$nor": [{"contact_id": 7, "assoc_id": 1}]})
        );
    }

    #[test]
    fn cleanup_filter_and_clause_per_scope_column() {
        let filter = super::cleanup_filter_json(
            &scope_of(&[("a", json!(1)), ("b", json!("x"))]),
            &["id".to_string()],
            &[kt(&[("id", json!(5))])],
        );
        let clauses = filter["$and"].as_array().unwrap();
        assert_eq!(
            clauses.len(),
            3,
            "two scope clauses + the not-written clause"
        );
        // BTreeMap ordering makes the scope clauses deterministic.
        assert_eq!(clauses[0], json!({"a": 1}));
        assert_eq!(clauses[1], json!({"b": "x"}));
    }

    #[test]
    fn cleanup_filter_converts_to_bson() {
        let filter = super::cleanup_filter_json(
            &scope_of(&[("contact_id", json!(7))]),
            &["id".to_string()],
            &[kt(&[("id", json!(1))])],
        );
        let doc = MongoSink::value_to_document(&filter).expect("filter converts to bson");
        assert_eq!(doc.get_array("$and").unwrap().len(), 2);
    }

    #[test]
    fn key_alignment_accepts_matching_tuples() {
        let key = vec!["tenant".to_string(), "id".to_string()];
        let seen = vec![kt(&[("tenant", json!("acme")), ("id", json!(1))])];
        assert!(super::check_key_alignment(&key, &seen).is_ok());
    }

    #[test]
    fn key_alignment_rejects_a_differently_keyed_tuple() {
        // A tuple keyed on another field would make written documents look
        // unwritten — i.e. delete them.
        let key = vec!["id".to_string()];
        let seen = vec![kt(&[("other", json!(1))])];
        let err = super::check_key_alignment(&key, &seen).expect_err("must refuse");
        assert!(err.to_string().contains("refusing to delete"), "{err}");
    }

    #[test]
    fn key_alignment_rejects_a_wrong_width_tuple() {
        let key = vec!["tenant".to_string(), "id".to_string()];
        let seen = vec![kt(&[("tenant", json!("acme"))])];
        assert!(super::check_key_alignment(&key, &seen).is_err());
    }

    #[test]
    fn filter_size_within_the_ceiling_is_accepted() {
        assert!(super::check_cleanup_filter_size(super::MAX_CLEANUP_FILTER_BYTES, 10).is_ok());
    }

    #[test]
    fn oversized_filter_is_refused_with_the_ceiling_named() {
        // The written-key clause cannot be chunked, so an outsized key set must
        // be refused outright rather than half-issued.
        let err = super::check_cleanup_filter_size(super::MAX_CLEANUP_FILTER_BYTES + 1, 250_000)
            .expect_err("must refuse");
        let msg = err.to_string();
        assert!(
            msg.contains(&super::MAX_CLEANUP_FILTER_BYTES.to_string()),
            "{msg}"
        );
        assert!(msg.contains("250000"), "{msg}");
        assert!(msg.contains("Nothing was deleted"), "{msg}");
    }

    #[test]
    fn a_realistic_key_set_stays_well_under_the_ceiling() {
        // Sanity check on the ceiling's sizing: the core cleanup default tracks
        // up to 100k keys, and a filter that wide must still fit in one command.
        let seen: Vec<faucet_core::KeyTuple> =
            (0..100_000).map(|i| kt(&[("id", json!(i))])).collect();
        let filter = super::cleanup_filter_json(
            &scope_of(&[("contact_id", json!(7))]),
            &["id".to_string()],
            &seen,
        );
        let doc = MongoSink::value_to_document(&filter).unwrap();
        let bytes = bson::to_vec(&doc).unwrap().len();
        assert!(
            super::check_cleanup_filter_size(bytes, seen.len()).is_ok(),
            "100k scalar keys serialized to {bytes} bytes"
        );
    }

    #[tokio::test]
    async fn new_rejects_out_of_range_batch_size() {
        let mut config = MongoSinkConfig::new("mongodb://localhost:27017", "db", "c");
        config.batch_size = faucet_core::MAX_BATCH_SIZE + 1;
        match MongoSink::new(config).await {
            Err(faucet_core::FaucetError::Config(m)) => {
                assert!(m.contains("batch_size"), "got: {m}")
            }
            _ => panic!("expected a batch_size Config error"),
        }
    }
}
