//! BigQuery streaming insert sink.

use crate::config::BigQuerySinkConfig;
use crate::idempotent;
use crate::merge;
use async_trait::async_trait;
use faucet_common_bigquery::build_client;
use faucet_core::driver::{
    CleanupDriver, CommitTokenDriver, DriverSink, PageWrite, RowPolicy, SchemaDriver, SinkDriver,
    StagingDriver,
};
use faucet_core::idempotency::COMMIT_TOKEN_TOKEN_COL;
use faucet_core::io::{CallContext, CallSlot};
use faucet_core::{FaucetError, WriteReport};
use gcp_bigquery_client::Client;
use gcp_bigquery_client::error::BQError;
use gcp_bigquery_client::model::get_query_results_parameters::GetQueryResultsParameters;
use gcp_bigquery_client::model::job::Job;
use gcp_bigquery_client::model::query_parameter::QueryParameter;
use gcp_bigquery_client::model::query_parameter_type::QueryParameterType;
use gcp_bigquery_client::model::query_parameter_value::QueryParameterValue;
use gcp_bigquery_client::model::query_request::QueryRequest;
use gcp_bigquery_client::model::query_response::{QueryResponse, ResultSet};
use gcp_bigquery_client::model::table_data_insert_all_request::TableDataInsertAllRequest;
use gcp_bigquery_client::model::table_data_insert_all_response::TableDataInsertAllResponse;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::RwLock;

/// Server-side long-poll window per `getQueryResults` completion check —
/// BigQuery holds the connection open up to this long, so we don't busy-wait.
const JOB_POLL_LONG_POLL_MS: i32 = 10_000;

/// Attempts (including the first) for a transaction BigQuery aborted for a
/// concurrent update (SQL-95).
const TXN_CONFLICT_ATTEMPTS: u32 = 6;

/// Whether a failed job is a transaction BigQuery aborted because another
/// transaction or DML statement changed the same table. BigQuery reports this
/// only through the message (its `reason` is the generic `invalidQuery`).
fn is_concurrent_txn_abort(err: &gcp_bigquery_client::model::error_proto::ErrorProto) -> bool {
    is_concurrent_txn_abort_text(err.message.as_deref().unwrap_or(""))
}

/// [`is_concurrent_txn_abort`] over error text — the form a `jobs.query`
/// call that fails synchronously (HTTP 400) reaches the sink in (#862 M-055).
fn is_concurrent_txn_abort_text(message: &str) -> bool {
    let msg = message.to_ascii_lowercase();
    msg.contains("aborted due to concurrent update")
        || msg.contains("could not serialize access to table")
}

/// Up to half of `delay`, so concurrent writers that collided do not retry in
/// lockstep.
fn txn_jitter(delay: Duration) -> Duration {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos());
    let half = (delay.as_millis() as u64 / 2).max(1);
    Duration::from_millis(u64::from(nanos) % half)
}

/// Whether a job polled since `started` has outlived `limit` (`0` = never).
pub(crate) fn job_timed_out(limit: Duration, started: std::time::Instant) -> bool {
    !limit.is_zero() && started.elapsed() >= limit
}

/// How long [`cancel_timed_out_job`] waits for a cancelled job to stop.
const CANCEL_CONFIRM: Duration = Duration::from_secs(30);

/// What became of a job that outlived `job_timeout` once cancellation was
/// requested.
pub(crate) enum CancelOutcome {
    /// It finished successfully before the cancel took effect: its changes
    /// committed, so the caller carries on as if it had completed in time.
    Succeeded,
    /// The write fails. `terminal` says whether the job is known to have
    /// stopped; while it may still run, it may still read its inputs.
    Failed {
        error: FaucetError,
        #[cfg_attr(not(feature = "arrow"), allow(dead_code))]
        terminal: bool,
    },
}

/// `fut` sent once as the backend call `op` through `calls` (#880): bounded by
/// the context's attempt timeout and deadline, stopped by its cancel token.
pub(crate) async fn call_once<T, Fut>(
    calls: &CallContext,
    op: &'static str,
    fut: Fut,
) -> Result<T, FaucetError>
where
    Fut: std::future::Future<Output = Result<T, FaucetError>>,
{
    Box::pin(calls.call_once(op, Box::pin(fut))).await
}

/// [`call_once`] for a client call that keeps its typed `BQError`; the context
/// running out (deadline, cancel) comes back as a non-transient `BQError`.
pub(crate) async fn call_once_bq<T, Fut>(
    calls: &CallContext,
    op: &'static str,
    fut: Fut,
) -> Result<T, BQError>
where
    Fut: std::future::Future<Output = Result<T, BQError>>,
{
    match call_once(calls, op, async { Ok(fut.await) }).await {
        Ok(result) => result,
        Err(spent) => Err(BQError::ConnectionPoolError(spent.to_string())),
    }
}

/// The sink's own call settings: the default attempt timeout, one attempt,
/// and no round-trip metering (the `roundtrips` slot counts them).
fn local_call_context() -> CallContext {
    CallContext::new()
        .without_retry()
        .with_roundtrip_metering(false)
}

/// Request `jobs.cancel` for a job that outlived `job_timeout`, then poll it
/// (up to [`CANCEL_CONFIRM`]) until it stops (SQL-96). A job that won the race
/// and succeeded is reported as such instead of as a failure.
pub(crate) async fn cancel_timed_out_job(
    calls: &CallContext,
    client: &Client,
    config: &BigQuerySinkConfig,
    kind: &str,
    job_id: &str,
    location: Option<&str>,
) -> CancelOutcome {
    let secs = config.job_timeout.as_secs();
    let failed = |what: String, terminal: bool| CancelOutcome::Failed {
        error: FaucetError::Sink(format!(
            "BigQuery {kind} job '{job_id}' did not complete within job_timeout ({secs}s); \
             {what}. Raise `job_timeout` (0 = no limit) for long-running jobs"
        )),
        terminal,
    };
    if let Err(e) = call_once_bq(
        calls,
        "job",
        client
            .job()
            .cancel_job(&config.project_id, job_id, location),
    )
    .await
    {
        tracing::warn!(job_id, error = %e, "BigQuery jobs.cancel failed after job_timeout");
        return failed(
            format!("cancel failed ({e}), so the job may still commit"),
            false,
        );
    }
    let deadline = std::time::Instant::now() + CANCEL_CONFIRM;
    loop {
        let target = faucet_common_bigquery::raw::RawTarget {
            creds: &config.auth,
            host: config.upload_base_url.as_deref(),
        };
        let job = match call_once_bq(
            calls,
            "job",
            faucet_common_bigquery::raw::tolerant_get_job(
                client,
                target,
                &config.project_id,
                job_id,
                location,
            ),
        )
        .await
        {
            Ok(job) => job,
            Err(e) => {
                return failed(
                    format!(
                        "cancel requested but not confirmed cancelled ({e}), so the job may \
                         still commit"
                    ),
                    false,
                );
            }
        };
        if let Some(status) = job.status
            && status.state.as_deref() == Some("DONE")
        {
            return match status.error_result {
                None => CancelOutcome::Succeeded,
                Some(_) => failed("cancelled".to_string(), true),
            };
        }
        if std::time::Instant::now() >= deadline {
            return failed(
                "cancel requested but the job has not stopped yet, so it may still commit"
                    .to_string(),
                false,
            );
        }
        if let Err(spent) = calls.wait(Duration::from_millis(500)).await {
            return failed(
                format!(
                    "cancel requested but not confirmed ({spent}), so the job may still commit"
                ),
                false,
            );
        }
    }
}

/// `true` when a `tables.get` error is a 404 (table does not exist) — used by
/// `current_schema` to report a not-yet-created target as `Ok(None)` rather
/// than a hard error.
fn is_table_not_found(err: &BQError) -> bool {
    matches!(err, BQError::ResponseError { error } if error.error.code == 404)
}

/// A 404 that names the *table* (`Not found: Table p:d.t`), as opposed to a
/// missing dataset or project, which creating the table cannot fix.
fn is_missing_table(err: &BQError) -> bool {
    matches!(err, BQError::ResponseError { error }
        if error.error.code == 404
            && error.error.message.to_ascii_lowercase().contains("not found: table"))
}

/// Max attempts (including the first) for a transient BigQuery control-plane call.
const BQ_CP_ATTEMPTS: u32 = 4;

/// A transient BigQuery control-plane failure worth retrying, classified
/// **typed-only** (never by matching error-message text — messages are not API
/// and change under dependency bumps): a 429/5xx response status, or a
/// transport-level `reqwest` failure (connect / timeout / mid-body drop).
/// `tables.get` and the DDL/`jobs.query` calls are idempotent, so a blind retry
/// is safe.
fn is_transient_bq_error(err: &BQError) -> bool {
    match err {
        BQError::ResponseError { error } => {
            matches!(error.error.code, 429 | 500 | 502 | 503 | 504)
        }
        BQError::RequestError(e) => match e.status() {
            // A status error that leaked through as a reqwest error.
            Some(s) => s.is_server_error() || s.as_u16() == 429,
            // No status ⇒ transport-level: connection, timeout, send/receive,
            // or a response body cut off mid-decode.
            None => {
                e.is_connect() || e.is_timeout() || e.is_request() || e.is_body() || e.is_decode()
            }
        },
        _ => false,
    }
}

/// Retry a BigQuery control-plane call on [`is_transient_bq_error`], with
/// exponential backoff (500ms → 8s cap). Without this a transient connection
/// blip fails the whole object — or, for the pre-write overwrite DDL, aborts the
/// entire run.
///
/// Deliberately a local runner rather than `faucet_core::retry`: the core runner
/// is typed over `FaucetError`, and these call sites need the **typed
/// `BQError`** after retrying (e.g. `tables.get` 404 → "table absent", a
/// legitimate `Ok(None)` outcome, not a failure).
async fn retry_control_plane<F, Fut, T>(
    calls: &CallContext,
    what: &str,
    mut call: F,
) -> Result<T, BQError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, BQError>>,
{
    let mut delay = Duration::from_millis(500);
    for attempt in 1..=BQ_CP_ATTEMPTS {
        match call_once_bq(calls, "control", call()).await {
            Ok(v) => return Ok(v),
            Err(e) if attempt < BQ_CP_ATTEMPTS && is_transient_bq_error(&e) => {
                tracing::warn!(
                    what, attempt, error = %e,
                    "BigQuery control-plane transient error; retrying"
                );
                calls
                    .wait(delay)
                    .await
                    .map_err(|e| BQError::ConnectionPoolError(e.to_string()))?;
                delay = (delay * 2).min(Duration::from_secs(8));
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!("loop returns on the final attempt")
}

/// Rows a completed DML job reported as affected
/// (`statistics.query.numDmlAffectedRows`, which BigQuery sends as a string).
///
/// Reported as `0` when the field is absent or unparseable: the delete has
/// already been verified to have committed by then, so this is a metric, never
/// a correctness signal — an unreadable count must not fail a successful
/// cleanup.
fn dml_affected_rows(job: &Job) -> u64 {
    job.statistics
        .as_ref()
        .and_then(|s| s.query.as_ref())
        .and_then(|q| q.num_dml_affected_rows.as_deref())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0)
}

/// Rows a **load job** ingested, from `statistics.load.outputRows` (a string).
/// `0` when absent/unparseable — a metric, never a correctness signal (the load
/// is already verified committed by the caller).
fn load_output_rows(job: &Job) -> u64 {
    job.statistics
        .as_ref()
        .and_then(|s| s.load.as_ref())
        .and_then(|l| l.output_rows.as_deref())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0)
}

/// Serialize the cleanup scope — a map of destination column → value — into the
/// single JSON object bound as `@scope`.
fn scope_to_payload(scope: &std::collections::BTreeMap<String, Value>) -> String {
    let obj: serde_json::Map<String, Value> =
        scope.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    Value::Object(obj).to_string()
}

/// Serialize planned delete key tuples into a JSON array of `{key_col: value}`
/// objects for the `@deletes` parameter consumed by the semi-join `DELETE`.
fn deletes_to_payload(deletes: &[faucet_core::KeyTuple]) -> String {
    let arr: Vec<Value> = deletes
        .iter()
        .map(|kt| {
            let mut obj = serde_json::Map::new();
            for (k, v) in &kt.0 {
                obj.insert(k.clone(), v.clone());
            }
            Value::Object(obj)
        })
        .collect();
    Value::Array(arr).to_string()
}

/// Serialize a page of records to newline-delimited JSON (one compact object
/// per line) for a `NEWLINE_DELIMITED_JSON` load job. Each record must be a
/// JSON object; a non-object surfaces as a `FaucetError::Sink`.
fn records_to_ndjson(records: &[Value]) -> Result<String, FaucetError> {
    let mut out = Vec::new();
    for (i, rec) in records.iter().enumerate() {
        if !rec.is_object() {
            return Err(FaucetError::Sink(format!(
                "BigQuery media load: record {i} is not a JSON object"
            )));
        }
        serde_json::to_writer(&mut out, rec).map_err(|e| {
            FaucetError::Sink(format!("BigQuery media load: serialize record: {e}"))
        })?;
        out.push(b'\n');
    }
    String::from_utf8(out)
        .map_err(|e| FaucetError::Sink(format!("BigQuery media load: serialize record: {e}")))
}

/// Build the BigQuery load-job resource JSON for a `NEWLINE_DELIMITED_JSON`
/// media upload into `project.dataset.table`. `ignoreUnknownValues` is off, so a
/// field the table has no column for fails the load instead of being dropped.
fn build_load_job_json(
    project: &str,
    dataset: &str,
    table: &str,
    write_disposition: &str,
    location: Option<&str>,
) -> Value {
    build_load_job_json_fmt(
        project,
        dataset,
        table,
        write_disposition,
        location,
        "NEWLINE_DELIMITED_JSON",
        None,
        false,
    )
}

/// Generalized load-job JSON: `source_format` selects NDJSON vs CSV, `skip_rows`
/// sets `skipLeadingRows` (CSV headers), and `schema`/`autodetect` control typing.
///
/// **`schema` (an explicit `{fields:[…]}`) takes precedence over `autodetect`.**
/// The native byte-passthrough path (#633) always passes an all-`STRING` schema
/// derived from the payload's own columns, because BigQuery `autodetect` on
/// all-string JSON *infers* DATE/NUMERIC/etc. from the first rows and then a later
/// row that doesn't match that inferred type fails the whole load ("JSON table
/// encountered too many errors"). An explicit all-`STRING` schema matches the
/// `Value` write path exactly (CSV fields are all strings) and never mis-types.
/// `autodetect` is the fallback only when no schema can be derived.
#[allow(clippy::too_many_arguments)]
fn build_load_job_json_fmt(
    project: &str,
    dataset: &str,
    table: &str,
    write_disposition: &str,
    location: Option<&str>,
    source_format: &str,
    skip_rows: Option<u64>,
    autodetect: bool,
) -> Value {
    build_load_job_json_full(
        project,
        dataset,
        table,
        write_disposition,
        location,
        source_format,
        skip_rows,
        None,
        autodetect,
    )
}

#[allow(clippy::too_many_arguments)]
fn build_load_job_json_full(
    project: &str,
    dataset: &str,
    table: &str,
    write_disposition: &str,
    location: Option<&str>,
    source_format: &str,
    skip_rows: Option<u64>,
    schema: Option<Value>,
    autodetect: bool,
) -> Value {
    let mut load = serde_json::json!({
        "destinationTable": {
            "projectId": project,
            "datasetId": dataset,
            "tableId": table,
        },
        "sourceFormat": source_format,
        "writeDisposition": write_disposition,
        // A field the table has no column for fails the load rather than
        // vanishing (SQL-35 for truncate, SQL-94 for append).
        "ignoreUnknownValues": false,
    });
    match schema {
        // Explicit schema wins; autodetect must be off or BigQuery ignores the schema.
        Some(s) => {
            load["schema"] = s;
            load["autodetect"] = serde_json::json!(false);
        }
        None => {
            load["autodetect"] = serde_json::json!(autodetect);
        }
    }
    if let Some(n) = skip_rows {
        load["skipLeadingRows"] = serde_json::json!(n);
    }
    let mut job = serde_json::json!({ "configuration": { "load": load } });
    if let Some(loc) = location {
        job["jobReference"] = serde_json::json!({
            "projectId": project,
            "location": loc,
        });
    }
    job
}

/// Parse newline-delimited JSON (blank lines skipped) into records.
fn parse_ndjson(bytes: &[u8]) -> Result<Vec<Value>, FaucetError> {
    bytes
        .split(|&b| b == b'\n')
        .filter(|line| !line.iter().all(u8::is_ascii_whitespace))
        .map(|line| {
            serde_json::from_slice(line)
                .map_err(|e| FaucetError::Sink(format!("BigQuery: invalid NDJSON line: {e}")))
        })
        .collect()
}

/// A table's own schema as a load-job `schema`, or `None` when it has no fields.
fn existing_load_schema(
    schema: &gcp_bigquery_client::model::table_schema::TableSchema,
) -> Result<Option<Value>, FaucetError> {
    if schema.fields.as_ref().is_none_or(Vec::is_empty) {
        return Ok(None);
    }
    serde_json::to_value(schema)
        .map(Some)
        .map_err(|e| FaucetError::Sink(format!("BigQuery: serialize table schema: {e}")))
}

/// Build an all-`STRING` BigQuery load schema (`{fields:[{name,type:STRING,mode:NULLABLE}]}`)
/// from a column-name iterator. Used by the native path so the load never relies
/// on `autodetect` — every column is `STRING`, matching the `Value` write path
/// (CSV fields are all strings). Returns `None` for an empty column set.
fn all_string_schema<I: IntoIterator<Item = String>>(columns: I) -> Option<Value> {
    let fields: Vec<Value> = columns
        .into_iter()
        .map(|name| serde_json::json!({"name": name, "type": "STRING", "mode": "NULLABLE"}))
        .collect();
    if fields.is_empty() {
        None
    } else {
        Some(serde_json::json!({ "fields": fields }))
    }
}

/// `schema`'s fields re-ordered to a CSV header's `columns` (a CSV load maps
/// columns by position): a header column the schema lacks becomes a nullable
/// `STRING`, so the load fails on it rather than shifting every later column.
fn schema_in_column_order(schema: &Value, columns: &[String]) -> Value {
    let fields = schema
        .get("fields")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let ordered: Vec<Value> = columns
        .iter()
        .map(|c| {
            fields
                .iter()
                .find(|f| f.get("name").and_then(Value::as_str) == Some(c.as_str()))
                .cloned()
                .unwrap_or_else(
                    || serde_json::json!({"name": c, "type": "STRING", "mode": "NULLABLE"}),
                )
        })
        .collect();
    serde_json::json!({ "fields": ordered })
}

/// Convert an `infer_schema`-shaped JSON Schema (`{"type":"object","properties":
/// {"col":{"type":…}}}`) into a BigQuery load-job schema
/// (`{"fields":[{"name","type","mode":"NULLABLE"}]}`). Field types map via the
/// same rules as [`idempotent::bq_column_type`] but rendered with the load-API
/// type keywords. All columns are `NULLABLE` (a page need not carry every field).
/// Returns `None` when no columns can be derived, so the caller falls back to
/// the prior autodetect/inference behaviour.
fn json_schema_to_load_schema(schema: &Value) -> Option<Value> {
    let props = schema.get("properties")?.as_object()?;
    if props.is_empty() {
        return None;
    }
    let mut names: Vec<&String> = props.keys().collect();
    names.sort();
    let fields: Vec<Value> = names
        .iter()
        .map(|n| {
            // `bq_column_type` returns GoogleSQL names (INT64/FLOAT64/BOOL); the
            // load API's `type` field wants the legacy keywords.
            let ty = match crate::idempotent::bq_column_type(&props[*n]) {
                "INT64" => "INTEGER",
                "FLOAT64" => "FLOAT",
                "BOOL" => "BOOLEAN",
                "JSON" => "JSON",
                "TIMESTAMP" => "TIMESTAMP",
                "DATE" => "DATE",
                "BIGNUMERIC" => "BIGNUMERIC",
                _ => "STRING",
            };
            serde_json::json!({ "name": n, "type": ty, "mode": "NULLABLE" })
        })
        .collect();
    Some(serde_json::json!({ "fields": fields }))
}

/// The load-job schema of a table created from `records` and the source's
/// declared columns (#955), in the load API's type keywords.
fn declared_load_schema(
    records: &[Value],
    declared: &faucet_core::DeclaredColumns,
) -> Option<Value> {
    let fields: Vec<Value> = crate::idempotent::declared_table_columns(records, declared)?
        .into_iter()
        .map(|(name, ty)| {
            let ty = match ty.as_str() {
                "INT64" => "INTEGER",
                "FLOAT64" => "FLOAT",
                "BOOL" => "BOOLEAN",
                other => other,
            };
            serde_json::json!({ "name": name, "type": ty, "mode": "NULLABLE" })
        })
        .collect();
    (!fields.is_empty()).then(|| serde_json::json!({ "fields": fields }))
}

/// Column names in first-appearance order from the first record of a native batch:
/// the keys of the first NDJSON object, or the header cells of the first CSV line.
/// Cheap — reads only up to the first newline. Returns `None` if none can be read.
fn native_batch_columns(
    raw: &[u8],
    format: faucet_core::NativeFormat,
    delimiter: u8,
) -> Option<Vec<String>> {
    let end = raw.iter().position(|&b| b == b'\n').unwrap_or(raw.len());
    let first = &raw[..end];
    if first.is_empty() {
        return None;
    }
    match format {
        faucet_core::NativeFormat::NdJson => {
            let v: Value = serde_json::from_slice(first).ok()?;
            let obj = v.as_object()?;
            Some(obj.keys().cloned().collect())
        }
        faucet_core::NativeFormat::Csv => csv_header(raw, delimiter),
        _ => None,
    }
}

/// Whether NDJSON ends in a record with no closing newline, after `chunk`
/// follows a stream whose last line was `open` (non-blank, unterminated).
fn ends_with_open_line(chunk: &[u8], open: bool) -> bool {
    match chunk.iter().rposition(|&b| b == b'\n') {
        Some(i) => chunk[i + 1..].iter().any(|b| !b.is_ascii_whitespace()),
        None => open || chunk.iter().any(|b| !b.is_ascii_whitespace()),
    }
}

/// The header cells of a CSV payload (RFC 4180): a quoted cell may hold the
/// delimiter, a newline, or `""` for one quote. `None` when the header is not
/// UTF-8 or a quote never closes.
fn csv_header(raw: &[u8], delimiter: u8) -> Option<Vec<String>> {
    let mut cells = Vec::new();
    let mut cell = Vec::new();
    let mut quoted = false;
    let mut i = 0;
    while i < raw.len() {
        let b = raw[i];
        if quoted {
            if b == b'"' {
                if raw.get(i + 1) == Some(&b'"') {
                    cell.push(b'"');
                    i += 1;
                } else {
                    quoted = false;
                }
            } else {
                cell.push(b);
            }
        } else if b == b'"' && cell.is_empty() {
            quoted = true;
        } else if b == delimiter {
            cells.push(String::from_utf8(std::mem::take(&mut cell)).ok()?);
        } else if b == b'\n' {
            break;
        } else {
            cell.push(b);
        }
        i += 1;
    }
    if quoted {
        return None;
    }
    if cell.last() == Some(&b'\r') {
        cell.pop();
    }
    cells.push(String::from_utf8(cell).ok()?);
    Some(cells)
}

/// `record` reduced to its `key` fields: what a keyed delete reads of it.
fn key_fields(record: &Value, key: &[String]) -> Value {
    let mut out = serde_json::Map::new();
    if let Some(obj) = record.as_object() {
        for k in key {
            if let Some(v) = obj.get(k) {
                out.insert(k.clone(), v.clone());
            }
        }
    }
    Value::Object(out)
}

/// A `multipart/related` boundary that is guaranteed absent from the payload:
/// derived from a hash of the NDJSON so it is deterministic (testable) yet
/// effectively never a substring of the data.
#[cfg(test)]
fn multipart_boundary(ndjson: &str) -> String {
    media_boundary(ndjson.as_bytes())
}

/// Byte-oriented boundary derivation, shared by the `Value` and native load
/// paths: a hash of the (already gzipped, effectively random) media bytes, so it
/// is deterministic yet never a substring of the payload.
pub(crate) fn media_boundary(media: &[u8]) -> String {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    media.hash(&mut h);
    format!("faucetbq{:016x}boundary", h.finish())
}

/// Assemble the `multipart/related` request body: part 1 is the load-job JSON
/// (text), part 2 is the media (gzipped NDJSON — arbitrary bytes). Uses CRLF
/// line endings as the multipart spec requires. The media part is binary, so
/// the body is assembled byte-wise rather than via `format!`.
pub(crate) fn build_multipart_related(boundary: &str, job_json: &str, media: &[u8]) -> Vec<u8> {
    let head = format!(
        "--{boundary}\r\n\
         Content-Type: application/json; charset=UTF-8\r\n\r\n\
         {job_json}\r\n\
         --{boundary}\r\n\
         Content-Type: application/octet-stream\r\n\r\n"
    );
    let tail = format!("\r\n--{boundary}--\r\n");
    let mut body = Vec::with_capacity(head.len() + media.len() + tail.len());
    body.extend_from_slice(head.as_bytes());
    body.extend_from_slice(media);
    body.extend_from_slice(tail.as_bytes());
    body
}

/// Whether an overwrite run loads directly into the target (no staging table).
///
/// True for a **solo** whole-table overwrite via media load: one writer, no
/// scope. A `WRITE_TRUNCATE` load job is atomic on its own, so staging buys
/// nothing there — the first page truncates the target, the rest append. The
/// executor sets `_overwrite_staging` for a *grouped* fan-out (several
/// independent writer instances → one table), where a shared staging table is
/// the only safe swap; a scoped/windowed overwrite (`scope`) likewise needs
/// staging (it replaces only matching rows). The non-media `jobs.query`
/// overwrite path always stages (`media_load` is false there).
fn is_direct_overwrite(config: &BigQuerySinkConfig) -> bool {
    config.media_load && !config.overwrite_staging && config.scope.is_none()
}

/// Refuse to open a new resumable session over one whose load job was
/// never confirmed: replacing it would forget a load that may have failed.
fn unconfirmed_load(sess: Option<&UploadSession>) -> Result<(), FaucetError> {
    match sess {
        Some(s) if s.finalized && !s.confirmed => {
            Err(FaucetError::Sink(s.poisoned.clone().unwrap_or_else(|| {
                "BigQuery: the previous load job was never confirmed; flush again to \
                 confirm it before writing more rows"
                    .to_string()
            })))
        }
        _ => Ok(()),
    }
}

/// The load job a resumable finalize response names.
fn finalize_job_ref(text: &str) -> Result<(String, Option<String>), FaucetError> {
    let job: Job = serde_json::from_str(text)
        .map_err(|e| FaucetError::Sink(format!("resumable finalize: parse job response: {e}")))?;
    let job_ref = job.job_reference.as_ref().ok_or_else(|| {
        FaucetError::Sink("resumable finalize response missing jobReference".to_string())
    })?;
    let job_id = job_ref.job_id.clone().ok_or_else(|| {
        FaucetError::Sink("resumable finalize jobReference missing jobId".to_string())
    })?;
    Ok((job_id, job_ref.location.clone()))
}

/// The disposition a resumable session opens with. A `WRITE_TRUNCATE` session
/// that re-opens after an earlier one on this writer was finalized appends
/// instead: truncating again would discard the rows the first load committed.
fn session_disposition(requested: &str, reopening: bool) -> &str {
    if reopening && requested == "WRITE_TRUNCATE" {
        "WRITE_APPEND"
    } else {
        requested
    }
}

/// Whether an **append** page is written by a bulk load job rather than the
/// per-row `tabledata.insertAll` path.
///
/// `insert_id_field` is the carve-out: it is an explicit request for
/// BigQuery's streaming best-effort dedup, which only `insertAll` implements.
/// A load job would accept the rows and silently drop the dedup, so an
/// explicit `insert_id_field` keeps the streaming path even though
/// `media_load` now defaults on (#612).
fn appends_via_media_load(config: &BigQuerySinkConfig) -> bool {
    config.media_load && config.insert_id_field.is_none()
}

/// Gzip-compress bytes for the BigQuery load media part. BigQuery auto-detects
/// gzip for `NEWLINE_DELIMITED_JSON` loads, so no source-format flag is needed —
/// the wire payload just shrinks (often 5–10× for JSON).
fn gzip(data: &[u8]) -> Result<Vec<u8>, FaucetError> {
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;
    let mut enc = GzEncoder::new(
        Vec::with_capacity(data.len() / 4 + 64),
        Compression::default(),
    );
    enc.write_all(data)
        .map_err(|e| FaucetError::Sink(format!("gzip NDJSON media: {e}")))?;
    enc.finish()
        .map_err(|e| FaucetError::Sink(format!("gzip NDJSON media: {e}")))
}

/// Input size from which a gzip step runs on a blocking thread instead of the
/// async worker.
const BLOCKING_GZIP_BYTES: usize = 32 * 1024;

/// [`gzip`] that keeps a large input off the async worker.
async fn gzip_off_worker(data: Vec<u8>) -> Result<Vec<u8>, FaucetError> {
    if data.len() < BLOCKING_GZIP_BYTES {
        return gzip(&data);
    }
    tokio::task::spawn_blocking(move || gzip(&data))
        .await
        .map_err(|e| FaucetError::Sink(format!("gzip NDJSON media: {e}")))?
}

/// The error of a resumable session whose gzip stream was lost: a write was
/// dropped (or panicked) while compressing, so the stream cannot continue.
fn interrupted_session() -> FaucetError {
    FaucetError::Sink(
        "resumable upload: an earlier write was interrupted while compressing its page, so \
         the upload stream is incomplete; this load cannot continue"
            .to_string(),
    )
}

/// Upload one intermediate/final chunk to a resumable session and PUT its bytes.
/// Chunk size the streaming resumable upload flushes at (8 MiB, a multiple of
/// the 256 KiB alignment the resumable protocol requires for non-final chunks).
const RESUMABLE_CHUNK: usize = 8 * 1024 * 1024;
/// Resumable-upload chunk alignment: every non-final `Content-Range` upper bound
/// must be a multiple of 256 KiB.
const RESUMABLE_ALIGN: usize = 256 * 1024;
/// Consecutive 308s without progress tolerated before a chunk PUT gives up.
const RESUMABLE_MAX_STALLS: u32 = 3;

/// Bytes a resumable session has persisted, from a 308's `Range` header
/// (`bytes=0-N` → `N + 1`); an absent header means none (SQL-180).
fn persisted_bytes(range: Option<&str>) -> Result<u64, FaucetError> {
    let Some(range) = range else {
        return Ok(0);
    };
    range
        .trim()
        .strip_prefix("bytes=0-")
        .and_then(|n| n.trim().parse::<u64>().ok())
        .map(|last| last + 1)
        .ok_or_else(|| {
            FaucetError::Sink(format!(
                "resumable upload: unreadable Range header `{range}` on 308"
            ))
        })
}

/// An in-flight BigQuery **resumable upload** session for a single load job fed
/// incrementally across many source pages (so peak memory is O(chunk + one
/// page), not O(table)). NDJSON is streamed into one gzip member; compressed
/// bytes are PUT to the session URI in 256-KiB-aligned chunks as they accumulate
/// past [`RESUMABLE_CHUNK`], and the tail + gzip trailer are PUT on finalize.
struct UploadSession {
    /// The `Location` returned by the resumable-initiate POST — the capability
    /// URI subsequent chunk PUTs address (no re-auth needed).
    session_uri: String,
    /// Bytes already committed to the session (next `Content-Range` start).
    offset: u64,
    /// Incremental gzip encoder; its inner `Vec<u8>` buffers compressed bytes
    /// not yet PUT. `None` after [`finish`](Self::finish) consumes it.
    encoder: Option<flate2::write::GzEncoder<Vec<u8>>>,
    /// HTTP client with redirects disabled (a 308 "Resume Incomplete" must not
    /// be auto-followed).
    http: reqwest::Client,
    /// The sink's call context (#880): every chunk PUT runs through it.
    calls: CallContext,
    /// Set once the terminating chunk has been accepted. The load job it
    /// started is confirmed separately ([`Self::confirmed`]).
    finalized: bool,
    /// The compressed tail not yet accepted by the terminating PUT, kept so
    /// a retried finalize re-sends the same final range.
    tail: Option<bytes::Bytes>,
    /// The load job the terminating PUT started, until it is confirmed: a
    /// finalize re-entered after a failed wait polls this job again rather
    /// than reporting success.
    job: Option<(String, Option<String>)>,
    /// Set only once the load job reached `DONE` without an error.
    confirmed: bool,
    /// A terminal failure after the data was handed over (an unreadable job
    /// response): every later finalize reports it.
    poisoned: Option<String>,
    /// Whether this session is a `WRITE_APPEND` load.
    appending: bool,
    /// Compressed-buffer size at which a mid-stream chunk is PUT. Production uses
    /// [`RESUMABLE_CHUNK`] (8 MiB); tests lower it via `config.resumable_chunk`
    /// so the multi-chunk path is reachable without an 8 MiB payload.
    chunk_threshold: usize,
}

impl UploadSession {
    /// Feed one page: compress its NDJSON into the gzip stream, then PUT every
    /// fully-accumulated 256-KiB-aligned chunk (keeps the buffer bounded).
    async fn feed(&mut self, records: &[Value]) -> Result<(), FaucetError> {
        let ndjson = records_to_ndjson(records)?;
        self.feed_owned(ndjson.into_bytes()).await
    }

    /// Compress `ndjson` into the gzip stream; a large input is compressed on
    /// a blocking thread. A write dropped while the encoder is there leaves
    /// the session without one, and every later use fails.
    async fn compress(&mut self, ndjson: Vec<u8>) -> Result<(), FaucetError> {
        use std::io::Write;
        let mut encoder = self.encoder.take().ok_or_else(interrupted_session)?;
        let written = if ndjson.len() < BLOCKING_GZIP_BYTES {
            encoder.write_all(&ndjson)
        } else {
            let (back, written) = tokio::task::spawn_blocking(move || {
                let written = encoder.write_all(&ndjson);
                (encoder, written)
            })
            .await
            .map_err(|_| interrupted_session())?;
            encoder = back;
            written
        };
        self.encoder = Some(encoder);
        written.map_err(|e| FaucetError::Sink(format!("resumable gzip write: {e}")))
    }

    /// Feed raw NDJSON bytes: compress into the gzip stream, then PUT every
    /// fully-accumulated 256-KiB-aligned chunk. The shared core of [`feed`](Self::feed)
    /// (which serializes `Value` rows first) and the native byte path (#633).
    async fn feed_bytes(&mut self, ndjson: &[u8]) -> Result<(), FaucetError> {
        self.feed_owned(ndjson.to_vec()).await
    }

    async fn feed_owned(&mut self, ndjson: Vec<u8>) -> Result<(), FaucetError> {
        self.compress(ndjson).await?;
        // Alignment is capped at the (possibly test-lowered) threshold so a
        // small threshold still makes forward progress; production keeps the
        // 256-KiB protocol alignment (threshold 8 MiB ≫ 256 KiB).
        let align = RESUMABLE_ALIGN.min(self.chunk_threshold).max(1);
        loop {
            let buffered = self
                .encoder
                .as_mut()
                .ok_or_else(interrupted_session)?
                .get_mut();
            let avail = buffered.len();
            if avail < self.chunk_threshold {
                break;
            }
            let n = (avail / align) * align;
            let rest = buffered.split_off(n);
            let chunk = bytes::Bytes::from(std::mem::replace(buffered, rest));
            let resp = self.put_range(self.offset, &chunk, None).await?;
            if resp.status().as_u16() != 308 {
                let s = resp.status();
                let t = resp.text().await.unwrap_or_default();
                return Err(FaucetError::Sink(format!(
                    "resumable chunk PUT expected 308 Resume Incomplete, got {s}: {t}"
                )));
            }
            self.offset += chunk.len() as u64;
        }
        Ok(())
    }

    /// PUT `data` (which starts at stream offset `start`) to the session. A 308
    /// whose `Range` header reports fewer bytes than were sent is resumed from
    /// the persisted offset (SQL-180) until the server holds all of `data`.
    /// Returns the last response; `total` is the stream length on the final PUT.
    async fn put_range(
        &self,
        start: u64,
        data: &bytes::Bytes,
        total: Option<u64>,
    ) -> Result<reqwest::Response, FaucetError> {
        let end = start + data.len() as u64;
        let mut pos = start;
        let mut stalls = 0;
        loop {
            let body = data.slice((pos - start) as usize..);
            let size = total.map_or_else(|| "*".to_string(), |t| t.to_string());
            let range = if body.is_empty() {
                format!("bytes */{size}")
            } else {
                format!("bytes {pos}-{}/{size}", end - 1)
            };
            let resp = call_once(&self.calls, "load", async {
                self.http
                    .put(&self.session_uri)
                    .header(reqwest::header::CONTENT_RANGE, range)
                    .body(body)
                    .send()
                    .await
                    .map_err(|e| FaucetError::Sink(format!("resumable chunk PUT failed: {e}")))
            })
            .await?;
            if resp.status().as_u16() != 308 {
                return Ok(resp);
            }
            let persisted = persisted_bytes(
                resp.headers()
                    .get(reqwest::header::RANGE)
                    .and_then(|v| v.to_str().ok()),
            )?;
            if persisted >= end {
                return Ok(resp);
            }
            if persisted < start {
                return Err(FaucetError::Sink(format!(
                    "resumable upload: server reports {persisted} bytes persisted, below the \
                     {start} it had already confirmed"
                )));
            }
            if persisted <= pos {
                stalls += 1;
                if stalls > RESUMABLE_MAX_STALLS {
                    return Err(FaucetError::Sink(format!(
                        "resumable upload made no progress past byte {pos} after \
                         {RESUMABLE_MAX_STALLS} retries"
                    )));
                }
            } else {
                stalls = 0;
            }
            pos = persisted;
        }
    }

    /// Finish the gzip stream, returning the final bytes (remaining buffered
    /// output + trailer) to PUT as the terminating chunk.
    fn finish(&mut self) -> Result<bytes::Bytes, FaucetError> {
        self.encoder
            .take()
            .ok_or_else(interrupted_session)?
            .finish()
            .map(bytes::Bytes::from)
            .map_err(|e| FaucetError::Sink(format!("resumable gzip finish: {e}")))
    }
}

/// A sink that writes JSON records to a BigQuery table using the streaming
/// insert API (`tabledata.insertAll`).
///
/// Built on the family-neutral sink driver (RFC 0014): `BigQueryDriver`
/// holds the load, `insertAll`, `MERGE` and transaction paths, and
/// [`DriverSink`] drives the row writes, exactly-once, overwrite, cleanup and
/// schema evolution from them. Native byte loading stays on this type.
pub struct BigQuerySink {
    inner: DriverSink<BigQueryDriver>,
}

/// The BigQuery I/O primitives the sink runs on.
pub(crate) struct BigQueryDriver {
    config: BigQuerySinkConfig,
    client: Client,
    /// Target table schema, fetched lazily on the first exactly-once / upsert
    /// call and reused for every page in the run. `None` until first read, and
    /// reset to `None` by [`evolve_schema`](faucet_core::Sink::evolve_schema) so
    /// the next page diffs against the evolved table. Unused on the plain
    /// streaming path.
    schema_cache: RwLock<Option<Vec<idempotent::FieldSpec>>>,
    /// Set once the target table has been confirmed to exist (or been created)
    /// this run, so the existence probe / create runs at most once.
    table_ready: AtomicBool,
    /// The columnar path confirmed the target exists (`create_table: false`), once.
    columnar_table_checked: AtomicBool,
    /// The source's declared columns (#955).
    declared: faucet_core::DeclaredSlot,
    /// Overwrite-only once-gate: has *this* sink instance ensured the target +
    /// staging clone exist? Set on the first overwrite page. It is per-instance
    /// on purpose — the executor runs `begin_overwrite`, the page writes, and
    /// `commit_overwrite` on three *different* sink instances, so the write path
    /// self-heals (creating a missing target from the first page's sample)
    /// rather than trusting a flag another instance set. See
    /// [`insert_overwrite_page`](Self::insert_overwrite_page).
    overwrite_setup: AtomicBool,
    /// Set when the pipeline flushed an append load mid-run (a source that
    /// bookmarks every page, SQL-36): later appends stream via `insertAll`
    /// instead of opening one load job per page.
    stream_appends: AtomicBool,
    /// Whether this (writer) instance wrote any row of a direct overwrite run,
    /// by any path. A direct overwrite that wrote nothing truncates the
    /// target at its terminal flush, so an empty source empties the table as
    /// the staged path does.
    overwrite_rows: AtomicBool,
    /// The overwrite run this instance belongs to: staging is then
    /// `<table>__faucet_ovw_<token>`, apart from any concurrent run's.
    overwrite_run: Option<String>,
    /// Set once this instance has created (or found) the commit-token table,
    /// so the exactly-once path issues its `CREATE TABLE IF NOT EXISTS` job
    /// once per instance rather than once per page.
    commit_table_ready: AtomicBool,
    /// Whether a columnar batch has already been loaded with its own job.
    #[cfg(feature = "arrow")]
    columnar_loaded: AtomicBool,
    /// In-flight streaming resumable-upload load session (`media_load` append and
    /// solo-direct overwrite). Opened lazily on the first page, fed per page, and
    /// finalized in [`flush`](faucet_core::Sink::flush) — which runs on the same
    /// (writer) sink instance that holds it, so it works even though the executor
    /// drives `begin_overwrite`/`commit_overwrite` on *other* instances. `None`
    /// on every non-streaming path (staging overwrite, `insertAll`, upsert, EO).
    upload_session: tokio::sync::Mutex<Option<UploadSession>>,
    /// Lazily-built GCS client for the Arrow columnar load-job staging upload
    /// (#380). Built once from `config.bulk_load.gcs_auth` on the first
    /// columnar write and reused for every staged file.
    #[cfg(feature = "arrow")]
    gcs_store: tokio::sync::OnceCell<google_cloud_storage::client::Storage>,
    /// Round-trip recorder installed by the pipeline (#638 / #704). Ops:
    /// `insert` (`tabledata.insertAll`), `query` (`jobs.query`), `job`
    /// (`jobs.get`), `load` (a load job or media upload). Cost signals:
    /// `bytes_streamed` (estimated insertAll payload), `bytes_loaded` (media
    /// upload size), `bytes_billed` (a query job's `totalBytesBilled`).
    roundtrips: faucet_core::observability::RecorderSlot,
}

/// Connect timeout of the upload clients.
pub(crate) const HTTP_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
/// Idle-read timeout of the upload clients: a response that sends nothing for
/// this long fails instead of hanging on a half-open connection.
pub(crate) const HTTP_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

/// A `faucet_core::http` builder with the upload clients' timeouts.
pub(crate) fn upload_builder() -> faucet_core::http::ClientBuilder {
    faucet_core::http::Client::builder()
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .read_timeout(HTTP_READ_TIMEOUT)
}

/// The client media and multipart load uploads use, built once per process
/// so every load reuses its connection pool.
pub(crate) fn upload_client() -> Result<reqwest::Client, FaucetError> {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    shared_client(&CLIENT, || {
        upload_builder()
            .build_reqwest()
            .map_err(|e| FaucetError::Sink(format!("BigQuery: cannot build upload client: {e}")))
    })
}

/// The resumable-session client: redirects disabled, so a 308 "Resume
/// Incomplete" is not auto-followed. Built once per process.
pub(crate) fn resumable_client() -> Result<reqwest::Client, FaucetError> {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    shared_client(&CLIENT, || {
        upload_builder()
            .max_redirects(0)
            .build_reqwest()
            .map_err(|e| FaucetError::Sink(format!("resumable HTTP client: {e}")))
    })
}

fn shared_client(
    cell: &std::sync::OnceLock<reqwest::Client>,
    build: impl FnOnce() -> Result<reqwest::Client, FaucetError>,
) -> Result<reqwest::Client, FaucetError> {
    if let Some(client) = cell.get() {
        return Ok(client.clone());
    }
    let client = build()?;
    Ok(cell.get_or_init(|| client).clone())
}

/// BigQuery rejects an `insertAll` request over 10 MB; a chunk is cut at 8 MiB
/// of estimated payload so the real request (insert ids and the JSON envelope
/// included) stays under it.
pub(crate) const MAX_INSERT_REQUEST_BYTES: usize = 8 * 1024 * 1024;

/// Per-row envelope the estimate adds (`insertId`, `json` wrapper, separators).
const INSERT_ROW_ENVELOPE_BYTES: usize = 64;

/// Estimated bytes one row adds to an `insertAll` request.
pub(crate) fn estimate_row_bytes(row: &Value) -> usize {
    faucet_core::usage::estimate_json_bytes(row) as usize + INSERT_ROW_ENVELOPE_BYTES
}

/// `records` as `insertAll` chunks: at most `batch_size` rows (`0` = no row
/// limit) and [`MAX_INSERT_REQUEST_BYTES`] of estimated payload each. Pure.
pub(crate) fn insert_chunks(
    records: &[Value],
    batch_size: usize,
) -> Vec<faucet_core::batching::BoundedChunk<'_, Value>> {
    faucet_core::batching::chunks_bounded(
        records,
        batch_size,
        MAX_INSERT_REQUEST_BYTES,
        estimate_row_bytes,
    )
}

/// The per-row text for the rows of an `insertAll` request that failed after
/// earlier requests settled: a definitive client-side rejection (4xx other than
/// 408/429) did not insert them; any other failure may have. Pure.
pub(crate) fn unsettled_chunk_text(e: &FaucetError) -> String {
    let rejected = matches!(
        e,
        FaucetError::HttpStatus { status, .. } if (400..500).contains(status) && !matches!(status, 408 | 429)
    );
    if rejected {
        format!("BigQuery insertAll request was rejected: {e}")
    } else {
        format!(
            "BigQuery insertAll request failed ({e}); these rows may or may not have been inserted"
        )
    }
}

impl BigQuerySink {
    /// Create a new BigQuery sink from the given configuration.
    ///
    /// This initialises the BigQuery client and authenticates with GCP.
    /// Returns a [`FaucetError::Auth`] if authentication fails.
    pub async fn new(config: BigQuerySinkConfig) -> Result<Self, FaucetError> {
        Ok(Self {
            inner: DriverSink::new(BigQueryDriver::new(config).await?),
        })
    }

    /// Join the overwrite run `token`
    /// ([`faucet_core::idempotency::OVERWRITE_RUN_KEY`]): every instance of
    /// one run (begin, writers, commit) stages in `<table>__faucet_ovw_<token>`,
    /// so a concurrent overwrite run of the same table neither drops nor
    /// shares it.
    pub fn with_overwrite_run(mut self, token: &str) -> Result<Self, FaucetError> {
        faucet_core::idempotency::check_overwrite_run_token(token)?;
        self.inner.driver_mut().overwrite_run = Some(token.to_string());
        Ok(self)
    }

    /// Construct a sink from a pre-built BigQuery client.
    ///
    /// This is a low-level escape hatch for callers that build their own
    /// [`gcp_bigquery_client::Client`] — for example to target the
    /// [`bigquery-emulator`](https://github.com/goccy/bigquery-emulator) via
    /// [`ClientBuilder::with_v2_base_url`](gcp_bigquery_client::client_builder::ClientBuilder::with_v2_base_url),
    /// or to drive a wiremock-backed test fixture. Production code should
    /// prefer [`BigQuerySink::new`], which handles credential loading.
    #[doc(hidden)]
    pub fn from_parts(config: BigQuerySinkConfig, client: Client) -> Self {
        Self {
            inner: DriverSink::new(BigQueryDriver::from_parts(config, client)),
        }
    }
}

#[async_trait]
impl faucet_core::Sink for BigQuerySink {
    #[cfg(feature = "arrow")]
    faucet_core::forward_sink!(
        inner;
        except capabilities,
        native_load_capabilities,
        load_native,
        write_batch_columnar
    );
    #[cfg(not(feature = "arrow"))]
    faucet_core::forward_sink!(
        inner;
        except capabilities,
        native_load_capabilities,
        load_native
    );

    /// The driver's capabilities, with native loading (which stays on this
    /// type) included.
    fn capabilities(&self) -> faucet_core::Capabilities {
        self.inner
            .driver()
            .capabilities(faucet_core::Capabilities::of_sink(self))
    }

    fn native_load_capabilities(&self) -> Vec<faucet_core::NativeLoadCapability> {
        self.inner.driver().native_load_capabilities()
    }

    async fn load_native(
        &self,
        batch: faucet_core::NativeBatch,
        scope: &str,
        ctx: faucet_core::NativeLoadContext,
    ) -> Result<usize, FaucetError> {
        self.inner
            .driver()
            .load_native(self.inner.calls(), batch, scope, ctx)
            .await
    }

    /// A Parquet load job for `append`; an `overwrite` batch takes the
    /// overwrite row path (the pipeline itself never sends one, #883).
    #[cfg(feature = "arrow")]
    async fn write_batch_columnar(
        &self,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        use faucet_core::driver::ColumnarDriver as _;
        self.inner
            .driver()
            .write_columnar(self.inner.calls(), batch)
            .await
    }
}

impl BigQueryDriver {
    async fn new(config: BigQuerySinkConfig) -> Result<Self, FaucetError> {
        faucet_core::validate_batch_size(config.batch_size)?;
        idempotent::validate_table_path(&config.project_id, &config.dataset_id, &config.table_id)?;
        config.write.validate()?;
        #[cfg(feature = "arrow")]
        if let Some(load) = &config.bulk_load {
            load.validate()?;
        }
        if config.media_load && config.insert_id_field.is_some() {
            tracing::warn!(
                insert_id_field = config.insert_id_field.as_deref(),
                "insert_id_field is set, so appends use streaming inserts rather than \
                 the default bulk load path (a load job cannot honour insertId dedup)"
            );
        }
        let client = build_client(&config.auth).await?;
        Ok(Self {
            config,
            client,
            schema_cache: RwLock::new(None),
            roundtrips: faucet_core::observability::RecorderSlot::new(),
            table_ready: AtomicBool::new(false),
            columnar_table_checked: AtomicBool::new(false),
            declared: faucet_core::DeclaredSlot::new(),
            overwrite_setup: AtomicBool::new(false),
            stream_appends: AtomicBool::new(false),
            overwrite_rows: AtomicBool::new(false),
            overwrite_run: None,
            commit_table_ready: AtomicBool::new(false),
            #[cfg(feature = "arrow")]
            columnar_loaded: AtomicBool::new(false),
            upload_session: tokio::sync::Mutex::new(None),
            #[cfg(feature = "arrow")]
            gcs_store: tokio::sync::OnceCell::new(),
        })
    }

    fn from_parts(config: BigQuerySinkConfig, client: Client) -> Self {
        Self {
            config,
            client,
            schema_cache: RwLock::new(None),
            roundtrips: faucet_core::observability::RecorderSlot::new(),
            table_ready: AtomicBool::new(false),
            columnar_table_checked: AtomicBool::new(false),
            declared: faucet_core::DeclaredSlot::new(),
            overwrite_setup: AtomicBool::new(false),
            stream_appends: AtomicBool::new(false),
            overwrite_rows: AtomicBool::new(false),
            overwrite_run: None,
            commit_table_ready: AtomicBool::new(false),
            #[cfg(feature = "arrow")]
            columnar_loaded: AtomicBool::new(false),
            upload_session: tokio::sync::Mutex::new(None),
            #[cfg(feature = "arrow")]
            gcs_store: tokio::sync::OnceCell::new(),
        }
    }

    /// Issue a single `tabledata.insertAll` call and return the raw response.
    ///
    /// Returns `Err` only on transport-level or HTTP-level failures. Per-row
    /// `insertErrors` in the response body are surfaced to the caller as-is;
    /// it is the caller's responsibility to inspect them.
    ///
    /// `skip_invalid_rows` maps to BigQuery's `skipInvalidRows` flag. When
    /// `false` (the all-or-nothing [`write_batch`](Self::write_batch) path) a
    /// single invalid row makes BigQuery commit *nothing* and return per-row
    /// errors. When `true` (the [`write_batch_partial`] DLQ path) BigQuery
    /// commits every valid row and reports `insertErrors` only for the rejected
    /// ones — which is what makes the per-row `Ok`/`Err` mapping in
    /// `write_batch_partial` truthful (without it, the "good" siblings are
    /// reported `Ok` but were never actually committed → silent data loss).
    ///
    /// [`write_batch_partial`]: faucet_core::Sink::write_batch_partial
    async fn insert_chunk_raw(
        &self,
        calls: &CallSlot,
        rows: &[Value],
        skip_invalid_rows: bool,
    ) -> Result<TableDataInsertAllResponse, FaucetError> {
        let mut insert_request = TableDataInsertAllRequest::new();
        if skip_invalid_rows {
            insert_request.skip_invalid_rows();
        }
        for row in rows {
            // When `insert_id_field` is configured, send that field's value as
            // the streaming `insertId` so BigQuery can de-duplicate retries
            // (#78/#31). A row lacking the field is inserted without one.
            let insert_id = self.config.insert_id_field.as_ref().and_then(|field| {
                row.get(field).map(|v| match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                })
            });
            insert_request.add_row(insert_id, row).map_err(|e| {
                FaucetError::Sink(format!("failed to serialize row for BigQuery: {e}"))
            })?;
        }
        self.roundtrips.record("insert");
        self.roundtrips.signal(
            "bytes_streamed",
            "bytes",
            faucet_core::usage::estimate_page_bytes(rows) as f64,
        );
        call_once(&calls.get(), "insert", async {
            self.client
                .tabledata()
                .insert_all(
                    &self.config.project_id,
                    &self.config.dataset_id,
                    &self.config.table_id,
                    insert_request,
                )
                .await
                .map_err(|e| FaucetError::Sink(format!("BigQuery insertAll failed: {e}")))
        })
        .await
    }

    /// Insert a single chunk of rows in one `tabledata.insertAll` call,
    /// collapsing any per-row errors into a single [`FaucetError::Sink`].
    ///
    /// Used by [`write_batch`](Self::write_batch). Callers that need per-row
    /// error granularity should use
    /// [`write_batch_partial`](faucet_core::Sink::write_batch_partial) instead,
    /// which calls [`insert_chunk_raw`](Self::insert_chunk_raw) directly.
    async fn insert_batch(&self, calls: &CallSlot, rows: &[Value]) -> Result<usize, FaucetError> {
        if rows.is_empty() {
            return Ok(0);
        }

        // All-or-nothing path: `skipInvalidRows=false` so BigQuery commits the
        // whole chunk or nothing. Any `insertErrors` below becomes an outer
        // `Err`, so the pipeline aborts before the bookmark advances — no
        // partial commit to resume past.
        let response = self.insert_chunk_raw(calls, rows, false).await?;

        // Check for per-row errors.
        if let Some(errors) = response.insert_errors
            && !errors.is_empty()
        {
            let count = errors.len();
            let first = &errors[0];
            return Err(FaucetError::Sink(format!(
                "BigQuery insertAll: {count} row(s) failed; first error on row {:?}: {:?}",
                first.index,
                first
                    .errors
                    .as_ref()
                    .and_then(|errs| errs.first())
                    .map(|e| &e.message),
            )));
        }

        Ok(rows.len())
    }

    // -----------------------------------------------------------------------
    // Exactly-once helpers
    // -----------------------------------------------------------------------

    /// Build a NAMED STRING query parameter.
    fn string_param(name: &str, value: &str) -> QueryParameter {
        QueryParameter {
            name: Some(name.to_string()),
            parameter_type: Some(QueryParameterType {
                r#type: "STRING".to_string(),
                array_type: None,
                struct_types: None,
            }),
            parameter_value: Some(QueryParameterValue {
                value: Some(value.to_string()),
                array_values: None,
                struct_values: None,
            }),
        }
    }

    /// Fetch the target table's schema fields directly via `tables.get`, with no
    /// caching. Returns the raw [`idempotent::FieldSpec`]s (possibly empty for a
    /// schemaless table); a missing table surfaces as the client's `BQError`.
    async fn fetch_schema_fields(
        &self,
        calls: &CallSlot,
    ) -> Result<Vec<idempotent::FieldSpec>, BQError> {
        let table = retry_control_plane(&calls.get(), "tables.get (schema)", || {
            faucet_common_bigquery::raw::tolerant_get_table(
                &self.client,
                self.raw_target(),
                &self.config.project_id,
                &self.config.dataset_id,
                &self.config.table_id,
            )
        })
        .await?;
        // Table.schema is TableSchema (not Option); TableSchema.fields is Option<Vec<...>>.
        Ok(table
            .schema
            .fields
            .as_ref()
            .map(|fs| {
                fs.iter()
                    .map(idempotent::FieldSpec::from_table_field)
                    .collect()
            })
            .unwrap_or_default())
    }

    /// The schema a `WRITE_TRUNCATE` load into `table_id` runs with when the
    /// config names none. A truncating load replaces the table's schema with the
    /// load's, so an existing table is loaded with its **own** schema — types,
    /// modes, descriptions and policy tags survive the refresh (SQL-35). Only a
    /// missing or schemaless table falls back to `infer` (the first page).
    async fn truncate_schema(
        &self,
        calls: &CallSlot,
        table_id: &str,
        infer: impl FnOnce() -> Option<Value>,
    ) -> Result<Option<Value>, FaucetError> {
        let existing = retry_control_plane(&calls.get(), "tables.get (truncate schema)", || {
            faucet_common_bigquery::raw::tolerant_get_table(
                &self.client,
                self.raw_target(),
                &self.config.project_id,
                &self.config.dataset_id,
                table_id,
            )
        })
        .await;
        match existing {
            Ok(table) => Ok(existing_load_schema(&table.schema)?.or_else(infer)),
            Err(e) if is_table_not_found(&e) => Ok(infer()),
            Err(e) => Err(FaucetError::Sink(format!(
                "BigQuery tables.get (truncate schema) failed: {e}"
            ))),
        }
    }

    /// The load schema for a native byte load (SQL-126, SQL-134): the sink's
    /// explicit `schema`, else the existing table's own schema (so a typed
    /// table is neither retyped to `STRING` nor refused for a mismatched
    /// schema), else `infer` (the payload's columns, all `STRING`).
    async fn native_load_schema(
        &self,
        calls: &CallSlot,
        table_id: &str,
        infer: impl FnOnce() -> Option<Value>,
    ) -> Result<Option<Value>, FaucetError> {
        if let Some(explicit) = self
            .config
            .schema
            .as_ref()
            .and_then(json_schema_to_load_schema)
        {
            return Ok(Some(explicit));
        }
        self.truncate_schema(calls, table_id, infer).await
    }

    /// `CREATE_NEVER` on a load job when `create_table` is off, so a load
    /// never creates the table the config says must already exist (SQL-126).
    fn apply_create_disposition(&self, mut job: Value) -> Value {
        if !self.config.create_table {
            job["configuration"]["load"]["createDisposition"] = Value::from("CREATE_NEVER");
        }
        job
    }

    /// Fetch (once) and cache the target table's schema as
    /// [`idempotent::FieldSpec`]s, returning an owned clone. Used by the
    /// exactly-once / upsert write paths, which require a table with a defined
    /// schema — a missing table or empty schema is a hard error here.
    ///
    /// The cache is reset by [`evolve_schema`](faucet_core::Sink::evolve_schema)
    /// so a later page re-fetches the evolved schema.
    async fn target_schema(
        &self,
        calls: &CallSlot,
    ) -> Result<Vec<idempotent::FieldSpec>, FaucetError> {
        if let Some(fields) = self.schema_cache.read().await.as_ref() {
            return Ok(fields.clone());
        }
        // Miss: fetch under the write lock so concurrent callers don't each
        // issue a redundant tables.get. Re-check after acquiring in case a
        // racing writer already filled it.
        let mut guard = self.schema_cache.write().await;
        if let Some(fields) = guard.as_ref() {
            return Ok(fields.clone());
        }
        let fields = self
            .fetch_schema_fields(calls)
            .await
            .map_err(|e| FaucetError::Sink(format!("BigQuery tables.get (schema) failed: {e}")))?;
        if fields.is_empty() {
            return Err(FaucetError::Sink(format!(
                "BigQuery target table {}.{}.{} has no schema fields; exactly-once \
                 delivery requires a table with a defined schema",
                self.config.project_id, self.config.dataset_id, self.config.table_id
            )));
        }
        *guard = Some(fields.clone());
        Ok(fields)
    }

    /// Backtick-quoted fully-qualified `` `project.dataset.table` `` reference.
    fn table_ref(&self) -> String {
        idempotent::table_ref(
            &self.config.project_id,
            &self.config.dataset_id,
            &self.config.table_id,
        )
    }

    /// Temp table id used while an overwrite run is in flight.
    fn overwrite_temp_id(&self) -> String {
        format!(
            "{}{}",
            self.config.table_id,
            faucet_core::idempotency::overwrite_staging_suffix(self.overwrite_run.as_deref())
        )
    }

    /// At a tokened begin: drop the untokened staging an earlier release (or
    /// a run without a token) left, and every tokened staging another run
    /// abandoned ([`faucet_core::idempotency::abandoned_overwrite_staging`]).
    /// A live run's staging and this run's own are never touched.
    async fn sweep_staging(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        if self.overwrite_run.is_none() {
            return Ok(());
        }
        let table =
            |id: &str| idempotent::table_ref(&self.config.project_id, &self.config.dataset_id, id);
        let legacy = format!(
            "{}{}",
            self.config.table_id,
            faucet_core::idempotency::OVERWRITE_STAGING_SUFFIX
        );
        self.run_ddl(calls, format!("DROP TABLE IF EXISTS {}", table(&legacy)))
            .await?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        for name in self.tokened_staging(calls).await? {
            if faucet_core::idempotency::abandoned_overwrite_staging(
                &self.config.table_id,
                &name,
                self.overwrite_run.as_deref(),
                now,
            ) {
                tracing::warn!(staging = %name, "BigQuery overwrite: dropping staging an earlier run abandoned");
                self.run_ddl(calls, format!("DROP TABLE IF EXISTS {}", table(&name)))
                    .await?;
            }
        }
        Ok(())
    }

    /// The dataset's tables named like any run's tokened staging of the
    /// target (`INFORMATION_SCHEMA.TABLES`). A listing BigQuery does not
    /// finish inline is skipped with a warning: the sweep is housekeeping.
    async fn tokened_staging(&self, calls: &CallSlot) -> Result<Vec<String>, FaucetError> {
        let mut req = QueryRequest::new(format!(
            "SELECT table_name FROM `{}.{}`.INFORMATION_SCHEMA.TABLES \
             WHERE STARTS_WITH(table_name, @prefix)",
            self.config.project_id, self.config.dataset_id
        ));
        req.use_legacy_sql = false;
        req.location = self.config.location.clone();
        req.parameter_mode = Some("NAMED".to_string());
        req.query_parameters = Some(vec![Self::string_param(
            "prefix",
            &faucet_core::idempotency::overwrite_staging_prefix(&self.config.table_id),
        )]);
        self.roundtrips.record("query");
        let resp = call_once(&calls.get(), "query", async {
            self.client
                .job()
                .query(&self.config.project_id, req)
                .await
                .map_err(|e| FaucetError::Sink(format!("BigQuery staging listing failed: {e}")))
        })
        .await?;
        if !resp.job_complete.unwrap_or(false) || resp.schema.is_none() {
            tracing::warn!("BigQuery overwrite: staging listing did not complete inline; skipped");
            return Ok(Vec::new());
        }
        let mut rs = ResultSet::new_from_query_response(resp);
        let mut out = Vec::new();
        while rs.next_row() {
            if let Some(name) = rs.get_string(0).map_err(|e| {
                FaucetError::Sink(format!("BigQuery staging listing decode failed: {e}"))
            })? && faucet_core::idempotency::overwrite_staging_token(
                &self.config.table_id,
                &name,
            )
            .is_some()
            {
                out.push(name);
            }
        }
        Ok(out)
    }

    /// Backtick-quoted reference to the overwrite staging table.
    fn overwrite_temp_ref(&self) -> String {
        idempotent::table_ref(
            &self.config.project_id,
            &self.config.dataset_id,
            &self.overwrite_temp_id(),
        )
    }

    /// Whether an overwrite run loads directly into the target (no staging).
    /// See [`is_direct_overwrite`] for the rule.
    fn direct_overwrite(&self) -> bool {
        is_direct_overwrite(&self.config)
    }

    /// Record that a page of `n` rows reached this instance.
    fn note_rows(&self, n: usize) {
        if n > 0 {
            self.overwrite_rows.store(true, Ordering::Release);
        }
    }

    /// The terminal flush of a direct overwrite that wrote no row: replace the
    /// existing target's rows with nothing (`TRUNCATE TABLE`), the result the
    /// staged path's swap gives an empty source. A missing target stays
    /// missing. Runs once per instance.
    async fn truncate_if_empty_direct_overwrite(
        &self,
        calls: &CallSlot,
    ) -> Result<(), FaucetError> {
        if !self.config.write.is_overwrite()
            || !self.direct_overwrite()
            || self.overwrite_rows.load(Ordering::Acquire)
            || self.upload_session.lock().await.is_some()
        {
            return Ok(());
        }
        if self.table_exists(calls, &self.config.table_id).await? {
            let table = format!(
                "{}.{}.{}",
                self.config.project_id, self.config.dataset_id, self.config.table_id
            );
            tracing::info!(
                table = %table,
                "BigQuery overwrite: the source produced no rows; truncating the target"
            );
            self.run_ddl(calls, format!("TRUNCATE TABLE {}", self.table_ref()))
                .await?;
        }
        self.overwrite_rows.store(true, Ordering::Release);
        Ok(())
    }

    /// Load one page into the overwrite staging table via the typed, buffer-free
    /// `INSERT … SELECT FROM UNNEST(JSON_QUERY_ARRAY(@payload))` query path (the
    /// same generator the exactly-once write uses). Streaming `insertAll` is
    /// avoided deliberately: its rows sit in a streaming buffer that the commit
    /// swap's `SELECT` might not see yet.
    async fn insert_overwrite_page(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<usize, FaucetError> {
        let first_page = !self.overwrite_setup.swap(true, Ordering::AcqRel);

        // Direct mode (solo whole-table overwrite via media load): load straight
        // into the target — no staging table, no swap, no second data-write. A
        // BigQuery `WRITE_TRUNCATE` load job is atomic on its own (the target's
        // prior data survives a failed load), so a single-load refresh is fully
        // atomic: the first page truncates the target, the rest append. This is
        // the iPaaS `load_table_from_dataframe(WRITE_TRUNCATE)` shape. Grouped
        // fan-outs (several writers → one table) set `_overwrite_staging` and
        // take the staging path below; a scoped/windowed overwrite also stages.
        if self.direct_overwrite() {
            if first_page && !self.target_has_schema(calls).await? {
                if !self.config.create_table {
                    return Err(FaucetError::Sink(format!(
                        "BigQuery overwrite target {}.{}.{} does not exist (or has no \
                         schema) and `create_table` is disabled",
                        self.config.project_id, self.config.dataset_id, self.config.table_id
                    )));
                }
                self.create_target_from_sample(calls, records).await?;
                self.table_ready.store(true, Ordering::Release);
            }
            // Stream the whole overwrite as ONE `WRITE_TRUNCATE` resumable load
            // fed across every page; it is finalized in `flush()` (which runs on
            // this same writer instance — see `finalize_session`). One atomic
            // load replaces the target at end-of-stream, so a mid-run failure
            // leaves the prior data intact, and peak memory is O(chunk + page)
            // rather than O(table). (Overwrite sources are full-refresh with an
            // end-of-run bookmark, so `flush` finalizes exactly once.)
            self.feed_session(calls, &self.config.table_id, "WRITE_TRUNCATE", records)
                .await?;
            return Ok(records.len());
        }

        // Staging mode. Self-heal once, on this instance's first page.
        // `begin_overwrite` may have run on a *different* sink instance (the
        // executor drives it on a throwaway sink for group-level overwrite), so
        // this instance can't trust an in-memory flag — it verifies the real
        // target table instead. A missing/schemaless target is created here
        // from this page's sample (the schema `CREATE … LIKE` needs).
        if first_page {
            if !self.target_has_schema(calls).await? {
                if !self.config.create_table {
                    return Err(FaucetError::Sink(format!(
                        "BigQuery overwrite target {}.{}.{} does not exist (or has no \
                         schema) and `create_table` is disabled",
                        self.config.project_id, self.config.dataset_id, self.config.table_id
                    )));
                }
                self.create_target_from_sample(calls, records).await?;
                self.table_ready.store(true, Ordering::Release);
            }
            // Every writer makes sure staging exists, not only the one that
            // created the target: another writer of a grouped first run may
            // see the target its sibling just created before that sibling's
            // staging create lands. `IF NOT EXISTS`, never `OR REPLACE`: the
            // writers share this staging table, and one must not drop the
            // pages another already staged. A stale staging table from a
            // crashed run was dropped by `stage`.
            self.run_ddl(
                calls,
                format!(
                    "CREATE TABLE IF NOT EXISTS {} LIKE {}",
                    self.overwrite_temp_ref(),
                    self.table_ref()
                ),
            )
            .await?;
        }
        // Fast path: stream the page straight into staging with one bucket-free
        // load job (NDJSON media upload) instead of a per-page `jobs.query`
        // INSERT. The staging table already exists (created above or by
        // `begin_overwrite`); WRITE_APPEND accumulates pages, and the atomic
        // swap still runs in `commit_overwrite`.
        if self.config.media_load {
            self.load_ndjson(calls, &self.overwrite_temp_id(), records, "WRITE_APPEND")
                .await?;
            return Ok(records.len());
        }
        let columns = self.target_schema(calls).await?;
        let records = idempotent::canonical_checked(&columns, records)?;
        self.reject_unknown_fields(&columns, &records)?;
        let payload = serde_json::to_string(&*records).map_err(|e| {
            FaucetError::Sink(format!("BigQuery overwrite: serialize page payload: {e}"))
        })?;
        let sql = idempotent::build_insert_select(
            &columns,
            &self.config.project_id,
            &self.config.dataset_id,
            &self.overwrite_temp_id(),
        );
        let mut req = QueryRequest::new(sql);
        req.use_legacy_sql = false;
        req.parameter_mode = Some("NAMED".to_string());
        req.query_parameters = Some(vec![Self::string_param("payload", &payload)]);
        self.roundtrips.record("query");
        let resp = call_once(&calls.get(), "query", async {
            self.client
                .job()
                .query(&self.config.project_id, req)
                .await
                .map_err(|e| {
                    FaucetError::Sink(format!("BigQuery overwrite page insert failed: {e}"))
                })
        })
        .await?;
        self.await_query_complete(calls, resp).await?;
        Ok(records.len())
    }

    /// Mint an OAuth2 access token for the BigQuery scope from the configured
    /// credentials, reusing `gcp_bigquery_client`'s re-exported `yup-oauth2` (no
    /// direct dependency). Used only by the `media_load` upload path — the
    /// `gcp_bigquery_client::Client` handles auth for every other call itself.
    /// The token value is never logged. Minted under the run's call context,
    /// so the run's deadline and cancellation end a hung token exchange (it is
    /// otherwise bounded only by `TOKEN_MINT_TIMEOUT`); not counted as a round
    /// trip and not retried here.
    async fn access_token(&self, calls: &CallSlot) -> Result<String, FaucetError> {
        let ctx = calls.get().with_roundtrip_metering(false).without_retry();
        ctx.call_once(
            "token",
            faucet_common_bigquery::access_token(&self.config.auth),
        )
        .await
    }

    /// Load one page into `table_id` via a bucket-free BigQuery **load job**:
    /// a single `multipart/related` media upload of newline-delimited JSON to
    /// the upload endpoint, then poll the returned job to completion. This is
    /// the fast path the `media_load` config selects for overwrite — one load
    /// job per page instead of one `jobs.query` `INSERT … SELECT` per page.
    async fn load_ndjson(
        &self,
        calls: &CallSlot,
        table_id: &str,
        records: &[Value],
        write_disposition: &str,
    ) -> Result<(), FaucetError> {
        if records.is_empty() {
            return Ok(());
        }
        let ndjson = records_to_ndjson(records)?;
        let job_json = self
            .apply_create_disposition(build_load_job_json(
                &self.config.project_id,
                &self.config.dataset_id,
                table_id,
                write_disposition,
                self.config.location.as_deref(),
            ))
            .to_string();
        let media = gzip_off_worker(ndjson.into_bytes()).await?;
        self.load_media(calls, &job_json, &media).await.map(|_| ())
    }

    /// Shared media-upload core: POST a `multipart/related` load-job request
    /// (part 1 = the load-job JSON, part 2 = the gzipped media bytes) and poll the
    /// job to completion. Reused by [`load_ndjson`](Self::load_ndjson) (which
    /// serializes `Value` rows) and by [`load_native`](faucet_core::Sink::load_native)
    /// (which forwards the source's raw wire bytes, #633).
    async fn load_media(
        &self,
        calls: &CallSlot,
        job_json: &str,
        media_gzipped: &[u8],
    ) -> Result<u64, FaucetError> {
        self.roundtrips.record("load");
        self.roundtrips
            .signal("bytes_loaded", "bytes", media_gzipped.len() as f64);
        let boundary = media_boundary(media_gzipped);
        let body = build_multipart_related(&boundary, job_json, media_gzipped);

        let token = self.access_token(calls).await?;
        let url = format!(
            "{}/upload/bigquery/v2/projects/{}/jobs?uploadType=multipart",
            self.upload_base(),
            self.config.project_id
        );
        let client = upload_client()?;
        let (status, text) = call_once(&calls.get(), "load", async {
            let resp = client
                .post(&url)
                .bearer_auth(&token)
                .header(
                    reqwest::header::CONTENT_TYPE,
                    format!("multipart/related; boundary={boundary}"),
                )
                .body(body)
                .send()
                .await
                .map_err(|e| {
                    FaucetError::Sink(format!("BigQuery media load upload failed: {e}"))
                })?;
            let status = resp.status();
            let text = resp.text().await.map_err(|e| {
                FaucetError::Sink(format!("BigQuery media load: read response: {e}"))
            })?;
            Ok((status, text))
        })
        .await?;
        if !status.is_success() {
            return Err(FaucetError::Sink(format!(
                "BigQuery media load upload returned HTTP {status}: {text}"
            )));
        }
        let job: Job = serde_json::from_str(&text).map_err(|e| {
            FaucetError::Sink(format!("BigQuery media load: parse job response: {e}"))
        })?;
        let job_ref = job.job_reference.as_ref().ok_or_else(|| {
            FaucetError::Sink("BigQuery media load response missing jobReference".to_string())
        })?;
        let job_id = job_ref.job_id.clone().ok_or_else(|| {
            FaucetError::Sink("BigQuery media load jobReference missing jobId".to_string())
        })?;
        let location = job_ref.location.clone();
        self.await_load_job(calls, &job_id, location.as_deref())
            .await
    }

    /// Poll a load job by id until it reaches a terminal `DONE` state, then
    /// verify it committed (no `errorResult`) — the same fail-safe check the
    /// query path uses. A non-`DONE` terminal state or a present `errorResult`
    /// is an error, so the overwrite never swaps in a partially-loaded staging
    /// table.
    async fn await_load_job(
        &self,
        calls: &CallSlot,
        job_id: &str,
        location: Option<&str>,
    ) -> Result<u64, FaucetError> {
        let started = std::time::Instant::now();
        loop {
            self.roundtrips.record("job");
            let job = call_once(&calls.get(), "job", async {
                faucet_common_bigquery::raw::tolerant_get_job(
                    &self.client,
                    self.raw_target(),
                    &self.config.project_id,
                    job_id,
                    location,
                )
                .await
                .map_err(|e| FaucetError::Sink(format!("BigQuery load jobs.get failed: {e}")))
            })
            .await?;
            let (state, error_result) = {
                let status = job.status.as_ref().ok_or_else(|| {
                    FaucetError::Sink(format!(
                        "BigQuery load job '{job_id}' returned no status; cannot confirm commit"
                    ))
                })?;
                (
                    status.state.clone(),
                    status.error_result.as_ref().map(|e| e.to_string()),
                )
            };
            if state.as_deref() == Some("DONE") {
                if let Some(err) = error_result {
                    return Err(FaucetError::Sink(format!(
                        "BigQuery load job '{job_id}' failed: {err}"
                    )));
                }
                return Ok(load_output_rows(&job));
            }
            if self.job_timed_out(started) {
                match self
                    .cancel_timed_out_job(calls, "load", job_id, location)
                    .await
                {
                    CancelOutcome::Succeeded => continue,
                    CancelOutcome::Failed { error, .. } => return Err(error),
                }
            }
            calls.wait(Duration::from_millis(500)).await?;
        }
    }

    /// Fail a typed `INSERT … SELECT` / `MERGE` page carrying fields the table
    /// has no column for: the statement projects only the table's columns, so
    /// they would be dropped without a trace (SQL-94).
    fn reject_unknown_fields(
        &self,
        columns: &[idempotent::FieldSpec],
        records: &[Value],
    ) -> Result<(), FaucetError> {
        let mismatched = idempotent::shape_mismatches(columns, records, 10);
        if !mismatched.is_empty() {
            return Err(FaucetError::Sink(format!(
                "BigQuery: value(s) at {} do not fit the column type of {}.{}.{}; the typed \
                 insert would store NULL in their place",
                mismatched.join(", "),
                self.config.project_id,
                self.config.dataset_id,
                self.config.table_id
            )));
        }
        let unknown = idempotent::unknown_fields(columns, records);
        if unknown.is_empty() {
            return Ok(());
        }
        Err(FaucetError::Sink(format!(
            "BigQuery: field(s) {} are not columns of {}.{}.{} and would be dropped. Add \
             them to the table (`schema: {{on_drift: evolve}}`), or drop them explicitly \
             (`schema: {{on_drift: ignore}}` or a `drop` transform)",
            unknown
                .iter()
                .map(|f| format!("`{f}`"))
                .collect::<Vec<_>>()
                .join(", "),
            self.config.project_id,
            self.config.dataset_id,
            self.config.table_id
        )))
    }

    /// Where schema-tolerant fallback requests go (SQL-172).
    fn raw_target(&self) -> faucet_common_bigquery::raw::RawTarget<'_> {
        faucet_common_bigquery::raw::RawTarget {
            creds: &self.config.auth,
            host: Some(self.upload_base()),
        }
    }

    /// Whether a job started at `started` has outlived `job_timeout` (SQL-96).
    fn job_timed_out(&self, started: std::time::Instant) -> bool {
        job_timed_out(self.config.job_timeout, started)
    }

    /// Request cancellation of a job that outlived `job_timeout` and wait for
    /// it to stop (SQL-96).
    async fn cancel_timed_out_job(
        &self,
        calls: &CallSlot,
        kind: &str,
        job_id: &str,
        location: Option<&str>,
    ) -> CancelOutcome {
        cancel_timed_out_job(
            &calls.get(),
            &self.client,
            &self.config,
            kind,
            job_id,
            location,
        )
        .await
    }

    /// Base URL for the media/resumable **upload** endpoint. Fixed Google host in
    /// production; overridable via `config.upload_base_url` so tests can point the
    /// streaming load at a wiremock server.
    fn upload_base(&self) -> &str {
        self.config
            .upload_base_url
            .as_deref()
            .unwrap_or("https://bigquery.googleapis.com")
    }

    /// Initiate a BigQuery **resumable upload** for one load job into `table_id`
    /// with `write_disposition`. Returns the open [`UploadSession`] (its
    /// `Location` header is the session URI). Authenticated once here; the
    /// per-chunk PUTs address the returned URI without re-auth.
    async fn initiate_session(
        &self,
        calls: &CallSlot,
        table_id: &str,
        write_disposition: &str,
        schema: Option<Value>,
    ) -> Result<UploadSession, FaucetError> {
        let job_json = self
            .apply_create_disposition(build_load_job_json_full(
                &self.config.project_id,
                &self.config.dataset_id,
                table_id,
                write_disposition,
                self.config.location.as_deref(),
                "NEWLINE_DELIMITED_JSON",
                None,
                schema,
                false,
            ))
            .to_string();
        let token = self.access_token(calls).await?;
        let url = format!(
            "{}/upload/bigquery/v2/projects/{}/jobs?uploadType=resumable",
            self.upload_base(),
            self.config.project_id
        );
        let http = resumable_client()?;
        let calls = calls.get();
        let resp = call_once(&calls, "load", async {
            http.post(&url)
                .bearer_auth(&token)
                .header(
                    reqwest::header::CONTENT_TYPE,
                    "application/json; charset=UTF-8",
                )
                .header("X-Upload-Content-Type", "application/octet-stream")
                .body(job_json)
                .send()
                .await
                .map_err(|e| FaucetError::Sink(format!("resumable init failed: {e}")))
        })
        .await?;
        let status = resp.status();
        if !status.is_success() {
            let t = resp.text().await.unwrap_or_default();
            return Err(FaucetError::Sink(format!(
                "resumable init returned HTTP {status}: {t}"
            )));
        }
        let session_uri = resp
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .ok_or_else(|| {
                FaucetError::Sink("resumable init response had no Location header".to_string())
            })?;
        Ok(UploadSession {
            session_uri,
            offset: 0,
            encoder: Some(flate2::write::GzEncoder::new(
                Vec::new(),
                flate2::Compression::default(),
            )),
            http,
            calls,
            finalized: false,
            tail: None,
            job: None,
            confirmed: false,
            poisoned: None,
            appending: write_disposition == "WRITE_APPEND",
            chunk_threshold: self.config.resumable_chunk.unwrap_or(RESUMABLE_CHUNK),
        })
    }

    /// Feed one page into the streaming resumable session, opening (or
    /// re-opening, after a prior finalize) the session on demand. Empty pages
    /// are a no-op (never open a session for zero rows); a direct overwrite
    /// whose source was empty truncates the target at its terminal flush
    /// instead (`truncate_if_empty_direct_overwrite`).
    async fn feed_session(
        &self,
        calls: &CallSlot,
        table_id: &str,
        write_disposition: &str,
        records: &[Value],
    ) -> Result<(), FaucetError> {
        if records.is_empty() {
            return Ok(());
        }
        let (need_open, reopening) = {
            let guard = self.upload_session.lock().await;
            unconfirmed_load(guard.as_ref())?;
            (
                guard.as_ref().is_none_or(|s| s.finalized),
                guard.as_ref().is_some_and(|s| s.finalized),
            )
        };
        let write_disposition = session_disposition(write_disposition, reopening);
        if need_open {
            let schema = match self
                .config
                .schema
                .as_ref()
                .and_then(json_schema_to_load_schema)
            {
                Some(explicit) => Some(explicit),
                None if write_disposition == "WRITE_TRUNCATE" => {
                    let declared = self.declared.get();
                    self.truncate_schema(calls, table_id, || match declared {
                        Some(d) => declared_load_schema(records, &d),
                        None => {
                            json_schema_to_load_schema(&faucet_core::schema::infer_schema(records))
                        }
                    })
                    .await?
                }
                None => None,
            };
            let sess = self
                .initiate_session(calls, table_id, write_disposition, schema)
                .await?;
            let mut guard = self.upload_session.lock().await;
            *guard = Some(sess);
        }
        let mut guard = self.upload_session.lock().await;
        guard
            .as_mut()
            .expect("resumable session opened")
            .feed(records)
            .await
    }

    /// Feed raw NDJSON **bytes** into the streaming resumable session — the native
    /// byte-passthrough path (#633). Identical lifecycle to [`feed_session`](Self::feed_session)
    /// (one load job per object, ~8 MiB bounded memory, finalized in `flush`), but
    /// the bytes come straight from the source (no `Value` round-trip). `schema` is
    /// the all-STRING schema applied when the session opens (first batch); on later
    /// batches it is ignored (the session is already open with its disposition +
    /// schema). Empty input is a no-op.
    async fn feed_session_bytes(
        &self,
        calls: &CallSlot,
        table_id: &str,
        write_disposition: &str,
        schema: Option<Value>,
        ndjson: &[u8],
    ) -> Result<(), FaucetError> {
        if ndjson.is_empty() {
            return Ok(());
        }
        let need_open = {
            let guard = self.upload_session.lock().await;
            unconfirmed_load(guard.as_ref())?;
            guard.as_ref().is_none_or(|s| s.finalized)
        };
        if need_open {
            let sess = self
                .initiate_session(calls, table_id, write_disposition, schema)
                .await?;
            let mut guard = self.upload_session.lock().await;
            *guard = Some(sess);
        }
        let mut guard = self.upload_session.lock().await;
        guard
            .as_mut()
            .expect("resumable session opened")
            .feed_bytes(ndjson)
            .await
    }

    /// Finalize the open resumable session (if any): flush the gzip trailer,
    /// PUT the terminating chunk, then poll the resulting load job to `DONE`.
    /// A no-op when no session is open or it is already finalized, so it is safe
    /// to call from `flush` on every path. Runs on the writer sink instance,
    /// which is the one that holds the session.
    async fn finalize_session(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        let (job_id, location) = {
            let mut guard = self.upload_session.lock().await;
            let Some(sess) = guard.as_mut() else {
                return Ok(());
            };
            if let Some(err) = &sess.poisoned {
                return Err(FaucetError::Sink(err.clone()));
            }
            if sess.confirmed {
                return Ok(());
            }
            match sess.job.clone() {
                // The terminating PUT was accepted but its load job was never
                // confirmed: poll that job again.
                Some(job) => job,
                None => {
                    if sess.tail.is_none() {
                        sess.tail = Some(sess.finish()?);
                    }
                    let remaining = sess.tail.clone().unwrap_or_default();
                    let total = sess.offset + remaining.len() as u64;
                    let resp = sess
                        .put_range(sess.offset, &remaining, Some(total))
                        .await
                        .map_err(|e| {
                            FaucetError::Sink(format!("resumable finalize PUT failed: {e}"))
                        })?;
                    let status = resp.status();
                    let text = resp.text().await.map_err(|e| {
                        FaucetError::Sink(format!("resumable finalize: read response: {e}"))
                    })?;
                    if !status.is_success() {
                        return Err(FaucetError::Sink(format!(
                            "resumable finalize returned HTTP {status}: {text}"
                        )));
                    }
                    sess.finalized = true;
                    sess.tail = None;
                    if sess.appending && !self.stream_appends.swap(true, Ordering::AcqRel) {
                        tracing::info!(
                            table = %self.config.table_id,
                            "BigQuery: the pipeline flushed an append load mid-run (the source \
                             bookmarks every page); later appends stream via insertAll so the \
                             run does not spend one load job per page"
                        );
                    }
                    match finalize_job_ref(&text) {
                        Ok(job) => {
                            sess.job = Some(job.clone());
                            job
                        }
                        Err(e) => {
                            // The data was handed over but its load job cannot be
                            // identified, so it can never be confirmed.
                            sess.poisoned = Some(match &e {
                                FaucetError::Sink(m) => m.clone(),
                                other => other.to_string(),
                            });
                            return Err(e);
                        }
                    }
                }
            }
        };
        self.await_load_job(calls, &job_id, location.as_deref())
            .await?;
        let mut guard = self.upload_session.lock().await;
        if let Some(sess) = guard.as_mut()
            && sess.job.as_ref().is_some_and(|(id, _)| *id == job_id)
        {
            sess.confirmed = true;
        }
        Ok(())
    }

    /// Append `records` to the target. Via a bucket-free load job when
    /// `media_load` is on: the page streams into one `WRITE_APPEND` resumable
    /// load job (finalized in `flush`) — no streaming buffer, no per-row
    /// insertAll quota, gzip-compressed, peak memory O(chunk + page). Once a
    /// mid-run flush has committed such a load, the source bookmarks every page
    /// and a load job per page would collapse throughput and exhaust the
    /// per-table load-job quota (SQL-36), so later appends use `insertAll`.
    async fn append_rows(&self, calls: &CallSlot, records: &[Value]) -> Result<usize, FaucetError> {
        if records.is_empty() {
            return Ok(0);
        }
        if appends_via_media_load(&self.config) && !self.stream_appends.load(Ordering::Acquire) {
            self.feed_session(calls, &self.config.table_id, "WRITE_APPEND", records)
                .await?;
            return Ok(records.len());
        }

        // `batch_size: 0` means no row-count limit, but a request is still
        // split by size so it stays under BigQuery's 10 MB insertAll limit
        // (a request that fails after earlier chunks were accepted is a
        // partial write).
        let chunks = insert_chunks(records, self.config.batch_size);
        if let Some(big) = chunks.iter().find(|c| c.oversized) {
            return Err(FaucetError::Sink(format!(
                "BigQuery insertAll: row {} is ~{} bytes, above the {MAX_INSERT_REQUEST_BYTES}-byte \
                 request limit; nothing was sent",
                big.start,
                estimate_row_bytes(&big.items[0])
            )));
        }

        let mut total = 0;
        for chunk in chunks {
            total += self.insert_batch(calls, chunk.items).await?;
        }

        let table = format!(
            "{}.{}.{}",
            self.config.project_id, self.config.dataset_id, self.config.table_id
        );
        tracing::info!(table = %table, rows = total, "BigQuery write complete");
        Ok(total)
    }

    /// Whether a native NDJSON append streams through `insertAll` because a
    /// mid-run flush already committed a load job (SQL-36).
    fn streams_native_appends(&self, write_disposition: &str) -> bool {
        write_disposition == "WRITE_APPEND" && self.stream_appends.load(Ordering::Acquire)
    }

    /// Best-effort cancel of an un-finalized resumable session (DELETE the
    /// session URI) so an aborted run doesn't leave a dangling upload. BigQuery
    /// also garbage-collects incomplete resumable sessions, so a failure here is
    /// only logged.
    async fn cancel_session(&self) {
        let sess = { self.upload_session.lock().await.take() };
        if let Some(sess) = sess
            && !sess.finalized
        {
            let _ = call_once(&sess.calls, "load", async {
                sess.http
                    .delete(&sess.session_uri)
                    .header(reqwest::header::CONTENT_LENGTH, "0")
                    .send()
                    .await
                    .map_err(FaucetError::from)
            })
            .await;
        }
    }

    /// Run one schema-evolution / DDL statement through the same `jobs.query` +
    /// authoritative job-status-verify path the data writes use, mapping any
    /// failure to [`FaucetError::Sink`]. The configured `location` (if any) is
    /// applied so dataset/table creation lands in the intended region.
    async fn run_ddl(&self, calls: &CallSlot, sql: String) -> Result<(), FaucetError> {
        let resp = retry_control_plane(&calls.get(), "jobs.query (DDL)", || {
            let mut req = QueryRequest::new(sql.clone());
            req.use_legacy_sql = false;
            req.location = self.config.location.clone();
            self.roundtrips.record("query");
            self.client.job().query(&self.config.project_id, req)
        })
        .await
        .map_err(|e| FaucetError::Sink(format!("BigQuery schema-evolution DDL failed: {e}")))?;
        self.await_query_complete(calls, resp).await
    }

    /// Is the target table present **with a usable schema** (≥1 field)? A
    /// `tables.get` 404 → `Ok(false)` (missing); a table with an empty schema
    /// → `Ok(false)` (schemaless, e.g. created by a bare `bq mk` — `CREATE …
    /// LIKE` / typed inserts fail against it, so it must be (re)created); any
    /// other error is surfaced.
    async fn target_has_schema(&self, calls: &CallSlot) -> Result<bool, FaucetError> {
        match self.fetch_schema_fields(calls).await {
            Ok(fields) => Ok(!fields.is_empty()),
            Err(e) if is_table_not_found(&e) => Ok(false),
            Err(e) => Err(FaucetError::Sink(format!(
                "BigQuery tables.get (schema probe) failed: {e}"
            ))),
        }
    }

    /// Whether `table_id` exists in the configured project/dataset. A `tables.get`
    /// 404 → `Ok(false)`; any other error is surfaced. Used by
    /// [`commit_overwrite`](faucet_core::Sink::commit_overwrite) to decide whether
    /// there is anything staged to swap — keyed off the real table, not an
    /// in-memory flag, since begin/write/commit run on different sink instances.
    async fn table_exists(&self, calls: &CallSlot, table_id: &str) -> Result<bool, FaucetError> {
        // Request the `schema` field (as `fetch_schema_fields` does): the client's
        // `Table` type has a non-optional `schema`, so a narrower field mask would
        // yield a response it can't deserialize.
        match retry_control_plane(&calls.get(), "tables.get (exists)", || {
            faucet_common_bigquery::raw::tolerant_get_table(
                &self.client,
                self.raw_target(),
                &self.config.project_id,
                &self.config.dataset_id,
                table_id,
            )
        })
        .await
        {
            Ok(_) => Ok(true),
            Err(e) if is_table_not_found(&e) => Ok(false),
            Err(e) => Err(FaucetError::Sink(format!(
                "BigQuery tables.get on {table_id} failed: {e}"
            ))),
        }
    }

    /// Best-effort `CREATE SCHEMA IF NOT EXISTS` so `create_table` can target a
    /// dataset that does not exist yet. Idempotent; runs in `config.location`.
    async fn ensure_dataset(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        let sql =
            idempotent::build_ensure_dataset_ddl(&self.config.project_id, &self.config.dataset_id);
        self.run_ddl(calls, sql).await
    }

    /// Create the target dataset (if missing) and table, inferring the table's
    /// schema from `sample`. Invalidates the schema cache so the freshly-created
    /// schema is fetched on the next read.
    async fn create_target_from_sample(
        &self,
        calls: &CallSlot,
        sample: &[Value],
    ) -> Result<(), FaucetError> {
        // Prefer an explicit configured schema (authoritative column types, e.g.
        // from OData `$metadata`) over inferring from the first page.
        let declared = self.declared.get();
        let ddl = match (&self.config.schema, declared) {
            (Some(schema), _) => idempotent::build_create_table_ddl_from_schema(
                &self.config.project_id,
                &self.config.dataset_id,
                &self.config.table_id,
                schema,
            ),
            (None, Some(declared)) => idempotent::build_create_table_ddl_declared(
                &self.config.project_id,
                &self.config.dataset_id,
                &self.config.table_id,
                sample,
                &declared,
            ),
            (None, None) => idempotent::build_create_table_ddl(
                &self.config.project_id,
                &self.config.dataset_id,
                &self.config.table_id,
                sample,
            ),
        }
        .ok_or_else(|| {
            FaucetError::Sink(format!(
                "BigQuery create_table: cannot infer a schema for {}.{}.{} from the first page \
                 (no object fields); pre-create the table or ensure records carry fields",
                self.config.project_id, self.config.dataset_id, self.config.table_id
            ))
        })?;
        self.ensure_dataset(calls).await?;
        // Re-probe right before the DDL (the dataset job above takes seconds):
        // a concurrent first writer may have created the table — with a schema
        // — and started streaming into it. Such a table is used as-is; only a
        // table still without a schema is replaced, and a missing one is
        // created IF NOT EXISTS (#862 M-053).
        let ddl = match self.fetch_schema_fields(calls).await {
            Ok(fields) if !fields.is_empty() => {
                *self.schema_cache.write().await = None;
                return Ok(());
            }
            Ok(_) => ddl,
            Err(e) if is_table_not_found(&e) => idempotent::create_if_missing(&ddl),
            Err(e) => {
                return Err(FaucetError::Sink(format!(
                    "BigQuery tables.get (schema probe) failed: {e}"
                )));
            }
        };
        self.run_ddl(calls, ddl).await?;
        *self.schema_cache.write().await = None;
        Ok(())
    }

    /// Ensure the target table exists before a (non-overwrite) write. When
    /// `create_table` is on and the table is missing, create it (and its
    /// dataset) from `sample`; when off, surface a clear error. The probe /
    /// create runs at most once per run.
    async fn ensure_table_ready(
        &self,
        calls: &CallSlot,
        sample: &[Value],
    ) -> Result<(), FaucetError> {
        if self.table_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        if self.target_has_schema(calls).await? {
            self.table_ready.store(true, Ordering::Release);
            return Ok(());
        }
        if !self.config.create_table {
            return Err(FaucetError::Sink(format!(
                "BigQuery table {}.{}.{} does not exist (or has no schema) and \
                 `create_table` is disabled",
                self.config.project_id, self.config.dataset_id, self.config.table_id
            )));
        }
        self.create_target_from_sample(calls, sample).await?;
        self.table_ready.store(true, Ordering::Release);
        Ok(())
    }

    /// Create the commit-token watermark table if it does not exist.
    async fn ensure_commit_table(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        if self.commit_table_ready.load(Ordering::Acquire) {
            return Ok(());
        }
        let sql =
            idempotent::build_create_commit_table(&self.config.project_id, &self.config.dataset_id);
        let mut req = QueryRequest::new(sql);
        req.use_legacy_sql = false;
        self.roundtrips.record("query");
        let resp = call_once(&calls.get(), "query", async {
            self.client
                .job()
                .query(&self.config.project_id, req)
                .await
                .map_err(|e| FaucetError::Sink(format!("BigQuery commit-table create failed: {e}")))
        })
        .await?;
        self.await_query_complete(calls, resp).await?;
        self.commit_table_ready.store(true, Ordering::Release);
        Ok(())
    }

    /// [`await_query_job`](Self::await_query_job), discarding the job body —
    /// the shape every caller that only needs "did it commit?" wants.
    async fn await_query_complete(
        &self,
        calls: &CallSlot,
        initial: QueryResponse,
    ) -> Result<(), FaucetError> {
        self.await_query_job(calls, initial).await.map(|_| ())
    }

    /// Wait for a query/script job to finish, then authoritatively verify it
    /// succeeded. Returns the terminal `Job` only once it reached a terminal
    /// state with no `errorResult` — callers that need DML statistics (the
    /// scoped-cleanup delete count) read them off the returned body.
    ///
    /// Why `get_job` rather than the response `errors` field: the client maps
    /// only non-2xx HTTP to `Err`, so a job that fails at *runtime* (a CAST
    /// failure, a NULL into a REQUIRED column, …) comes back as `Ok` with the
    /// failure recorded in the job body. `Job.status.error_result` is the
    /// authoritative terminal-failure signal; the `errors` array can also carry
    /// non-fatal warnings, so it must not be treated as failure on its own.
    async fn await_query_job(
        &self,
        calls: &CallSlot,
        initial: QueryResponse,
    ) -> Result<Job, FaucetError> {
        self.await_query_job_classified(calls, initial)
            .await
            .map_err(|(e, _)| e)
    }

    /// [`await_query_job`](Self::await_query_job) that also says whether a
    /// failed job was a transaction BigQuery aborted for a concurrent update.
    async fn await_query_job_classified(
        &self,
        calls: &CallSlot,
        initial: QueryResponse,
    ) -> Result<Job, (FaucetError, bool)> {
        let (job_id, location) = Self::job_reference(&initial).map_err(|e| (e, false))?;

        // Phase 1 — wait for completion via server-side long-poll (not a busy wait).
        if !initial.job_complete.unwrap_or(false) {
            let started = std::time::Instant::now();
            loop {
                let params = GetQueryResultsParameters {
                    location: location.clone(),
                    timeout_ms: Some(JOB_POLL_LONG_POLL_MS),
                    max_results: Some(0),
                    ..Default::default()
                };
                let resp = call_once(&calls.get(), "poll", async {
                    self.client
                        .job()
                        .get_query_results(&self.config.project_id, &job_id, params)
                        .await
                        .map_err(|e| {
                            FaucetError::Sink(format!("BigQuery jobs.getQueryResults failed: {e}"))
                        })
                })
                .await
                .map_err(|e| (e, false))?;
                if resp.job_complete.unwrap_or(false) {
                    break;
                }
                if self.job_timed_out(started) {
                    match self
                        .cancel_timed_out_job(calls, "query", &job_id, location.as_deref())
                        .await
                    {
                        CancelOutcome::Succeeded => break,
                        CancelOutcome::Failed { error, .. } => return Err((error, false)),
                    }
                }
                // The server long-poll normally blocks until completion, but if
                // it returns early, back off so a still-running job can't turn
                // this into a tight request-hammering loop.
                calls
                    .wait(Duration::from_millis(250))
                    .await
                    .map_err(|e| (e, false))?;
            }
        }

        // Phase 2 — authoritative success check via the job's errorResult.
        //
        // We require an explicit terminal `DONE` state with no `errorResult`.
        // A missing `status`, a non-`DONE` state, or a present `errorResult` all
        // mean we cannot confirm the transaction durably committed — fail safe
        // (returning `Ok` here would advance the bookmark over data that may
        // never have landed, the silent-data-loss failure mode).
        self.roundtrips.record("job");
        let job = call_once(&calls.get(), "job", async {
            faucet_common_bigquery::raw::tolerant_get_job(
                &self.client,
                self.raw_target(),
                &self.config.project_id,
                &job_id,
                location.as_deref(),
            )
            .await
            .map_err(|e| FaucetError::Sink(format!("BigQuery jobs.get failed: {e}")))
        })
        .await
        .map_err(|e| (e, false))?;
        if let Some(b) = job
            .statistics
            .as_ref()
            .and_then(|s| s.query.as_ref())
            .and_then(|q| q.total_bytes_billed.as_deref())
            .and_then(|n| n.parse::<f64>().ok())
        {
            self.roundtrips.signal("bytes_billed", "bytes", b);
        }
        // Read the two fields we judge on, then drop the borrow so the job body
        // itself can be handed back to the caller.
        let (state, error_result) = {
            let status = job.status.as_ref().ok_or_else(|| {
                (
                    FaucetError::Sink(format!(
                        "BigQuery job '{job_id}' returned no status; cannot confirm durable commit"
                    )),
                    false,
                )
            })?;
            (status.state.clone(), status.error_result.clone())
        };
        if let Some(err) = error_result {
            return Err((
                FaucetError::Sink(format!("BigQuery query job '{job_id}' failed: {err}")),
                is_concurrent_txn_abort(&err),
            ));
        }
        match state.as_deref() {
            Some("DONE") => Ok(job),
            other => Err((
                FaucetError::Sink(format!(
                    "BigQuery job '{job_id}' is in state {other:?}, not DONE; cannot confirm durable commit"
                )),
                false,
            )),
        }
    }

    /// Submit a transactional query and wait for it, re-submitting it when
    /// BigQuery aborts the transaction for a concurrent update on the same
    /// table (SQL-95): an aborted transaction committed nothing, so running it
    /// again is safe. A retry gets a fresh `requestId`, or BigQuery would hand
    /// back the aborted job.
    async fn run_transaction(
        &self,
        calls: &CallSlot,
        mut req: QueryRequest,
        what: &str,
    ) -> Result<Job, FaucetError> {
        let base_id = req.request_id.clone();
        let mut delay = Duration::from_millis(200);
        for attempt in 1..=TXN_CONFLICT_ATTEMPTS {
            self.roundtrips.record("query");
            // A transaction that aborts inside `jobs.query`'s wait window comes
            // back as an HTTP error rather than a failed job; it committed
            // nothing either, so it is retried the same way.
            let sent = call_once_bq(
                &calls.get(),
                "query",
                self.client
                    .job()
                    .query(&self.config.project_id, req.clone()),
            )
            .await;
            let outcome = match sent {
                Ok(resp) => self.await_query_job_classified(calls, resp).await,
                Err(e) => {
                    let text = e.to_string();
                    Err((
                        FaucetError::Sink(format!("{what} failed: {text}")),
                        is_concurrent_txn_abort_text(&text),
                    ))
                }
            };
            match outcome {
                Ok(job) => return Ok(job),
                Err((e, true)) if attempt < TXN_CONFLICT_ATTEMPTS => {
                    tracing::warn!(
                        what, attempt, error = %e,
                        "BigQuery aborted the transaction for a concurrent update; retrying"
                    );
                    calls.wait(delay + txn_jitter(delay)).await?;
                    delay = (delay * 2).min(Duration::from_secs(10));
                    req.request_id = base_id.as_ref().map(|id| format!("{id}-r{attempt}"));
                }
                Err((e, _)) => return Err(e),
            }
        }
        unreachable!("the final attempt returns")
    }

    /// Extract `(job_id, location)` from a query response's job reference.
    fn job_reference(qr: &QueryResponse) -> Result<(String, Option<String>), FaucetError> {
        let r = qr.job_reference.as_ref().ok_or_else(|| {
            FaucetError::Sink("BigQuery query response missing jobReference".to_string())
        })?;
        let job_id = r
            .job_id
            .clone()
            .ok_or_else(|| FaucetError::Sink("BigQuery jobReference missing jobId".to_string()))?;
        Ok((job_id, r.location.clone()))
    }

    /// Run a planned upsert/delete page as one BigQuery multi-statement
    /// transaction. When `token` is `Some((scope, tok))` the watermark `MERGE`
    /// is appended inside the same transaction (exactly-once + upsert).
    ///
    /// The caller must have already validated `plan.failed` is empty (and, for
    /// the exactly-once path, ensured the commit table exists). Returns the
    /// number of rows applied (upserts + deletes).
    /// Run a keyed page as ordered runs (R59/R60) in ONE multi-statement
    /// transaction: each run is a MERGE-then-DELETE that never holds two keys the
    /// database may treat as equal, so a delete and a later upsert of one row
    /// apply in page order, and for exactly-once the watermark guard and token
    /// commit with every run (no partial page is ever visible or tokenless).
    async fn run_upsert_runs(
        &self,
        calls: &CallSlot,
        records: &[Value],
        token: Option<(&str, &str)>,
    ) -> Result<usize, FaucetError> {
        let plans = faucet_core::write_mode::plan_writes_runs_with(
            records,
            &self.config.write,
            faucet_core::write_mode::text_fold_exact,
        );
        let columns = self.target_schema(calls).await?;
        merge::validate_keys_present(&columns, &self.config.write.key)?;
        let mut runs = Vec::with_capacity(plans.len());
        let mut params = Vec::new();
        let mut total = 0;
        for (i, plan) in plans.iter().enumerate() {
            let upserts = idempotent::canonical_checked(&columns, &plan.upserts)?;
            self.reject_unknown_fields(&columns, &upserts)?;
            let (payload_name, deletes_name) = merge::run_param_names(i);
            if !plan.upserts.is_empty() {
                let with_p = merge::with_presence(&columns, &self.config.write.key, &upserts)?;
                let payload = serde_json::to_string(&with_p).map_err(|e| {
                    FaucetError::Sink(format!("bigquery upsert: serialize payload: {e}"))
                })?;
                params.push(Self::string_param(&payload_name, &payload));
            }
            if !plan.deletes.is_empty() {
                params.push(Self::string_param(
                    &deletes_name,
                    &deletes_to_payload(&plan.deletes),
                ));
            }
            runs.push((!plan.upserts.is_empty(), !plan.deletes.is_empty()));
            total += plan.upserts.len() + plan.deletes.len();
        }
        if total == 0 && token.is_none() {
            return Ok(0);
        }
        let sql = merge::build_upsert_runs_sql(
            &columns,
            &self.config.write.key,
            &runs,
            token.is_some(),
            &self.config.project_id,
            &self.config.dataset_id,
            &self.config.table_id,
        );
        if let Some((scope, tok)) = token {
            params.push(Self::string_param("scope", &self.token_key(scope)));
            params.push(Self::string_param("token", tok));
        }
        let mut req = QueryRequest::new(sql);
        req.use_legacy_sql = false;
        req.parameter_mode = Some("NAMED".to_string());
        // MERGE-by-key is idempotent, so a retried request is harmless; for the
        // exactly-once path a deterministic request_id additionally suppresses
        // duplicate jobs from a retried HTTP request within BigQuery's window.
        if let Some((scope, tok)) = token {
            req.request_id = Some(idempotent::build_request_id(&self.token_key(scope), tok));
        }
        req.query_parameters = Some(params);
        self.run_transaction(calls, req, "bigquery upsert write")
            .await?;
        Ok(total)
    }

    /// Delete rows in `scope` whose key was not written by this run (#478).
    ///
    /// One `DELETE` statement, which BigQuery applies atomically — so the
    /// cleanup is all-or-nothing, as it must be: a partial delete would remove
    /// rows the run actually wrote. Both the scope predicate and the written-key
    /// set travel as a single bound JSON STRING parameter each (`@scope` /
    /// `@keys`), the same shape the typed `INSERT … SELECT FROM
    /// UNNEST(JSON_QUERY_ARRAY(@payload))` write path uses; one parameter per
    /// key would exceed BigQuery's parameter limits well before the scope did.
    ///
    /// An empty `seen` set is meaningful, not a no-op — it means the source
    /// reported the scope as empty, so every row in it is stale and must go.
    /// That is the case this feature exists for, and `NOT EXISTS` over an empty
    /// `UNNEST` expresses it directly.
    async fn cleanup_scope_impl(
        &self,
        calls: &CallSlot,
        scope: &std::collections::BTreeMap<String, Value>,
        seen: &faucet_core::SeenKeys,
    ) -> Result<u64, FaucetError> {
        let key = &self.config.write.key;
        if key.is_empty() {
            return Err(FaucetError::Sink(
                "bigquery cleanup requires a non-empty `key`".to_string(),
            ));
        }
        let columns = self.target_schema(calls).await?;
        let scope_cols: Vec<String> = scope.keys().cloned().collect();
        merge::validate_cleanup_columns(&columns, &scope_cols, key)?;

        let keys_payload = deletes_to_payload(seen.keys());
        merge::check_cleanup_payload_size(keys_payload.len(), seen.len())?;

        let sql = merge::build_cleanup_delete(
            &columns,
            &scope_cols,
            key,
            &self.config.project_id,
            &self.config.dataset_id,
            &self.config.table_id,
        );
        let mut req = QueryRequest::new(sql);
        req.use_legacy_sql = false;
        req.parameter_mode = Some("NAMED".to_string());
        let mut params = vec![Self::string_param("keys", &keys_payload)];
        if !scope.is_empty() {
            params.insert(0, Self::string_param("scope", &scope_to_payload(scope)));
        }
        req.query_parameters = Some(params);

        let job = self
            .run_transaction(calls, req, "bigquery cleanup delete")
            .await?;
        let deleted = dml_affected_rows(&job);

        tracing::info!(
            table = %format!(
                "{}.{}.{}",
                self.config.project_id, self.config.dataset_id, self.config.table_id
            ),
            deleted,
            written_keys = seen.len(),
            "BigQuery scoped cleanup complete"
        );
        Ok(deleted)
    }
}

impl BigQueryDriver {
    /// Write records to BigQuery.
    ///
    /// When `config.batch_size > 0` and the input slice is larger than
    /// `batch_size`, the slice is split into chunks of `batch_size` rows and
    /// each chunk is sent as a separate `tabledata.insertAll` call. When
    /// `config.batch_size == 0`, the entire slice is sent in a single
    /// `insertAll` request — useful when upstream `StreamPage`s are already
    /// sized for BigQuery's per-request limits.
    async fn write_page(&self, calls: &CallSlot, records: &[Value]) -> Result<usize, FaucetError> {
        if records.is_empty() {
            return Ok(0);
        }

        if matches!(
            self.config.write.write_mode,
            faucet_core::WriteMode::Upsert | faucet_core::WriteMode::Delete
        ) {
            self.ensure_table_ready(calls, records).await?;
            if let Some((idx, msg)) = faucet_core::key_failures(records, &self.config.write).first()
            {
                return Err(FaucetError::Sink(format!(
                    "bigquery {}: row {idx}: {msg}",
                    self.config.write.write_mode.as_str()
                )));
            }
            return self.run_upsert_runs(calls, records, None).await;
        }

        // Overwrite: load the page into the staging table via the buffer-free
        // query path (not streaming `insertAll`); the atomic swap runs in
        // `commit_overwrite`. Table/staging creation is handled by
        // `begin_overwrite` + the deferred create in `insert_overwrite_page`.
        if self.config.write.is_overwrite() {
            return self.insert_overwrite_page(calls, records).await;
        }

        self.ensure_table_ready(calls, records).await?;
        self.append_rows(calls, records).await
    }

    /// Write records to BigQuery, returning a per-row outcome vector.
    ///
    /// Unlike [`write_batch`](faucet_core::Sink::write_batch), which collapses all
    /// `insertErrors` into a single `FaucetError`, this method maps each row
    /// to `Ok(())` if BigQuery accepted it or `Err(FaucetError::Sink(...))` if
    /// BigQuery reported a per-row error for it. This allows the pipeline's DLQ
    /// router to quarantine only the rows that BigQuery actually rejected while
    /// keeping already-committed siblings out of the dead-letter queue.
    ///
    /// Transport-level or HTTP-level failures (e.g. network errors, 4xx/5xx
    /// responses) are still returned as an outer `Err` because no rows can be
    /// considered committed in that case.
    ///
    /// Chunking follows the same `batch_size` semantics as `write_batch`:
    /// `batch_size == 0` sends the entire slice in one call; `batch_size > 0`
    /// splits the slice into chunks and concatenates the per-row outcomes in
    /// input order.
    async fn write_partial(
        &self,
        calls: &CallSlot,
        records: &[Value],
    ) -> Result<Vec<faucet_core::RowOutcome>, FaucetError> {
        use std::collections::HashMap;

        if records.is_empty() {
            return Ok(Vec::new());
        }

        if self.config.write.is_overwrite() {
            // Overwrite is insert-shaped with no per-row key failures.
            self.insert_overwrite_page(calls, records).await?;
            return Ok(records.iter().map(|_| Ok(())).collect());
        }

        if !matches!(self.config.write.write_mode, faucet_core::WriteMode::Append) {
            self.ensure_table_ready(calls, records).await?;
            let mode = self.config.write.write_mode.as_str();
            let mut outcomes: Vec<faucet_core::RowOutcome> =
                records.iter().map(|_| Ok(())).collect();
            // A row whose value does not fit its column, or that carries a
            // field the table lacks, fails on its own (DLQ-routable) rather
            // than failing the whole page. Each row is checked as it is
            // written: an upsert without its `delete_marker` field, a delete
            // by its key alone. A row without a usable key is left to the
            // planner, which reports it.
            let columns = self.target_schema(calls).await?;
            let mut kept_at = Vec::with_capacity(records.len());
            let mut kept = Vec::with_capacity(records.len());
            for (i, r) in records.iter().enumerate() {
                let single = faucet_core::plan_writes(std::slice::from_ref(r), &self.config.write);
                let written = if let Some(upsert) = single.upserts.into_iter().next() {
                    upsert
                } else if !single.deletes.is_empty() {
                    key_fields(r, &self.config.write.key)
                } else {
                    kept_at.push(i);
                    kept.push(r.clone());
                    continue;
                };
                let one = std::slice::from_ref(&written);
                let bad = idempotent::shape_mismatches(&columns, one, 10);
                let unknown = idempotent::unknown_fields(&columns, one);
                if !bad.is_empty() {
                    outcomes[i] = Err(FaucetError::Sink(format!(
                        "bigquery {mode}: value(s) at {} do not fit the column type",
                        bad.join(", ").replace("(record 0: ", "(")
                    )));
                } else if !unknown.is_empty() {
                    outcomes[i] = Err(FaucetError::Sink(format!(
                        "bigquery {mode}: field(s) {} are not columns of the table",
                        unknown
                            .iter()
                            .map(|f| format!("`{f}`"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )));
                } else {
                    kept_at.push(i);
                    kept.push(r.clone());
                }
            }
            let failed = faucet_core::key_failures(&kept, &self.config.write);
            self.run_upsert_runs(calls, &kept, None).await?;
            for (idx, msg) in &failed {
                outcomes[kept_at[*idx]] = Err(FaucetError::Sink(format!("bigquery {mode}: {msg}")));
            }
            return Ok(outcomes);
        }

        self.ensure_table_ready(calls, records).await?;

        // NOTE: no `media_load` branch here, deliberately. This method is only
        // called when a **DLQ is configured**, and a BigQuery load job is
        // all-or-nothing: it cannot say *which* rows were rejected. Taking it
        // here would silently convert "three bad rows quarantined, the rest
        // written" into "the whole page failed" (or, worse, "all rows reported
        // OK") — the operator asked for row isolation by configuring a DLQ, so
        // the per-row `insertAll` path is what they get, whatever `media_load`
        // says. Runs without a DLQ go through `write_batch`, which does take
        // the load path (#612).

        let chunks = insert_chunks(records, self.config.batch_size);

        let mut outcomes: Vec<faucet_core::RowOutcome> = Vec::with_capacity(records.len());

        // Whether any insertAll request has been answered: an oversized row's
        // failure outcome is not a sent request.
        let mut sent_any = false;
        for bounded in chunks {
            let chunk = bounded.items;
            if bounded.oversized {
                // One row alone is above the request limit: it can never be
                // sent, and fails on its own (DLQ-routable).
                outcomes.push(Err(FaucetError::Sink(format!(
                    "BigQuery insertAll: row is ~{} bytes, above the {MAX_INSERT_REQUEST_BYTES}-byte \
                     request limit",
                    estimate_row_bytes(&chunk[0])
                ))));
                continue;
            }
            // `skipInvalidRows=true`: BigQuery commits every valid row and
            // returns `insertErrors` only for the rejected ones. This is what
            // makes mapping the flagged indices to `Err` and the rest to
            // `Ok(())` correct — the unflagged rows really were committed, so
            // the DLQ router quarantines only the bad rows and the bookmark
            // advances over genuinely-persisted data.
            let response = match self.insert_chunk_raw(calls, chunk, true).await {
                Ok(response) => response,
                // Nothing has settled yet: the page failed as a whole and the
                // run's batch policy decides, as before.
                Err(e) if !sent_any => return Err(e),
                // Earlier chunks were accepted (some rows with their own
                // `insertErrors`): their outcomes are real and must survive.
                // This chunk's rows may or may not have been inserted, and the
                // later chunks were never sent; reporting the whole page failed
                // would quarantine rows BigQuery already took.
                Err(e) => {
                    let remaining = records.len() - outcomes.len();
                    let first = chunk.len();
                    for k in 0..remaining {
                        outcomes.push(Err(FaucetError::Sink(if k < first {
                            unsettled_chunk_text(&e)
                        } else {
                            "BigQuery insertAll: not sent: an earlier insertAll request failed"
                                .to_string()
                        })));
                    }
                    return Ok(outcomes);
                }
            };

            sent_any = true;

            // Build a set of failed row indices → first error message.
            let failed: HashMap<usize, String> = response
                .insert_errors
                .unwrap_or_default()
                .into_iter()
                .filter_map(|e| {
                    let idx = e.index? as usize;
                    let msg = e
                        .errors
                        .as_ref()
                        .and_then(|v| v.first())
                        .map(|er| er.message.clone().unwrap_or_default())
                        .unwrap_or_default();
                    Some((idx, msg))
                })
                .collect();

            for i in 0..chunk.len() {
                match failed.get(&i) {
                    Some(msg) => outcomes.push(Err(FaucetError::Sink(format!(
                        "BigQuery row rejected: {msg}"
                    )))),
                    None => outcomes.push(Ok(())),
                }
            }
        }

        Ok(outcomes)
    }

    /// Atomically write `records` and record `token` for `scope` in one BigQuery
    /// multi-statement transaction: a typed `INSERT … SELECT FROM
    /// UNNEST(JSON_QUERY_ARRAY(@payload))` plus a watermark `MERGE`. Either both
    /// the rows and the token commit, or neither does — so a crash/resume skips
    /// the already-committed page (zero duplicates) and a failed page replays
    /// cleanly.
    ///
    /// The entire page is one atomic unit (no `batch_size` re-chunking — core
    /// issues exactly one token per page), so the page must serialize within
    /// BigQuery's ~10 MB `jobs.query` request limit.
    async fn write_idempotent(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<usize, FaucetError> {
        self.ensure_commit_table(calls).await?;
        self.ensure_table_ready(calls, records).await?;

        if !matches!(self.config.write.write_mode, faucet_core::WriteMode::Append) {
            if let Some((idx, msg)) = faucet_core::key_failures(records, &self.config.write).first()
            {
                return Err(FaucetError::Sink(format!(
                    "bigquery {}: row {idx}: {msg}",
                    self.config.write.write_mode.as_str()
                )));
            }
            return self
                .run_upsert_runs(calls, records, Some((scope, token)))
                .await;
        }

        let columns = self.target_schema(calls).await?;
        let records = idempotent::canonical_checked(&columns, records)?;
        self.reject_unknown_fields(&columns, &records)?;

        let payload = serde_json::to_string(&*records).map_err(|e| {
            FaucetError::Sink(format!(
                "BigQuery exactly-once: serialize page payload: {e}"
            ))
        })?;

        let sql = idempotent::build_transaction_sql(
            &columns,
            &self.config.project_id,
            &self.config.dataset_id,
            &self.config.table_id,
        );
        let mut req = QueryRequest::new(sql);
        req.use_legacy_sql = false;
        req.parameter_mode = Some("NAMED".to_string());
        req.request_id = Some(idempotent::build_request_id(&self.token_key(scope), token));
        req.query_parameters = Some(vec![
            Self::string_param("payload", &payload),
            Self::string_param("scope", &self.token_key(scope)),
            Self::string_param("token", token),
        ]);

        self.run_transaction(calls, req, "BigQuery idempotent write")
            .await?;

        tracing::info!(
            table = %format!(
                "{}.{}.{}",
                self.config.project_id, self.config.dataset_id, self.config.table_id
            ),
            rows = records.len(),
            token = %token,
            "BigQuery exactly-once page committed"
        );
        Ok(records.len())
    }

    /// Native byte-passthrough load (#633): BigQuery can bulk-load NDJSON or CSV
    /// bytes directly via a load job, so a source that emits either format
    /// streams straight in without ever building `Value` rows. The pipeline's
    /// own gates already exclude transforms/governance/DLQ/exactly-once and
    /// upsert/delete write modes (defense in depth: the upsert check below
    /// stays so this sink never advertises a path it can't honor even if
    /// called outside the pipeline).
    pub(crate) fn native_load_capabilities(&self) -> Vec<faucet_core::NativeLoadCapability> {
        // Upsert/delete need per-row keys, so they are not passthrough-eligible.
        if matches!(
            self.config.write.write_mode,
            faucet_core::WriteMode::Upsert | faucet_core::WriteMode::Delete
        ) {
            return Vec::new();
        }
        // A byte load truncates the whole table and never runs the staged
        // commit, so a scoped overwrite (replace only the rows in `scope`) or
        // a grouped one (several writers into one staging table) must take the
        // row path, whose commit honours them.
        let ndjson_modes: &'static [faucet_core::WriteMode] = if self.direct_overwrite() {
            &[
                faucet_core::WriteMode::Append,
                faucet_core::WriteMode::Overwrite,
            ]
        } else {
            &[faucet_core::WriteMode::Append]
        };
        vec![
            // NDJSON feeds one resumable session finalized only by the terminal
            // `flush`, so it satisfies the all-or-nothing overwrite contract:
            // nothing is visible until the single WRITE_TRUNCATE load commits.
            faucet_core::NativeLoadCapability {
                format: faucet_core::NativeFormat::NdJson,
                mechanism: "bigquery-load-job",
                write_modes: ndjson_modes,
            },
            // CSV runs a discrete load job per batch, each committing on its
            // own — a multi-batch overwrite would be truncate + partial appends
            // rather than one atomic replace, so CSV is append-only here.
            // (CSV + overwrite falls through to the Value path's staging swap.)
            faucet_core::NativeLoadCapability {
                format: faucet_core::NativeFormat::Csv,
                mechanism: "bigquery-load-job",
                write_modes: &[faucet_core::WriteMode::Append],
            },
        ]
    }

    pub(crate) async fn load_native(
        &self,
        calls: &CallSlot,
        batch: faucet_core::NativeBatch,
        scope: &str,
        ctx: faucet_core::NativeLoadContext,
    ) -> Result<usize, FaucetError> {
        let _ = scope; // v1: no per-scope isolation on the native load path.
        if ctx.write_mode == faucet_core::WriteMode::Overwrite
            && (self.config.scope.is_some() || self.config.overwrite_staging)
        {
            return Err(FaucetError::Sink(
                "BigQuery: a scoped or grouped `write_mode: overwrite` cannot take the \
                 native byte path (it would truncate the whole table)"
                    .into(),
            ));
        }
        // Overwrite truncates on the first batch (which opens the session), appends
        // thereafter. Because every page of an object feeds ONE resumable session
        // finalized in `flush`, this is one atomic WRITE_TRUNCATE load per object —
        // not a truncate-then-append across pages.
        let write_disposition =
            if ctx.write_mode == faucet_core::WriteMode::Overwrite && ctx.first_batch {
                "WRITE_TRUNCATE"
            } else {
                "WRITE_APPEND"
            };
        let table = self.config.table_id.clone();
        let csv = batch.csv;

        match (batch.format, batch.payload) {
            // NDJSON **streaming** — the memory-optimal path (#633). Feed each
            // ~256 KiB chunk into the per-object resumable session as it arrives;
            // the full page is never buffered on either side. Schema is derived
            // from the first chunk; the row count is the NDJSON line count.
            (faucet_core::NativeFormat::NdJson, faucet_core::NativePayload::Stream(mut s)) => {
                use futures::StreamExt;
                if self.streams_native_appends(write_disposition) {
                    let mut rows = 0usize;
                    let mut carry: Vec<u8> = Vec::new();
                    while let Some(chunk) = s.next().await {
                        carry.extend_from_slice(&chunk?);
                        let complete = carry.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
                        let values = parse_ndjson(&carry[..complete])?;
                        carry.drain(..complete);
                        rows += self.append_rows(calls, &values).await?;
                    }
                    rows += self.append_rows(calls, &parse_ndjson(&carry)?).await?;
                    return Ok(rows);
                }
                let mut rows = 0usize;
                let mut first = true;
                let mut open_line = false;
                while let Some(chunk) = s.next().await {
                    let chunk = chunk?;
                    if chunk.is_empty() {
                        continue;
                    }
                    open_line = ends_with_open_line(&chunk, open_line);
                    // The explicit all-STRING schema (from the first chunk) opens the
                    // session; later chunks pass `None` (session already open).
                    let schema = if first {
                        self.native_load_schema(calls, &table, || {
                            native_batch_columns(&chunk, faucet_core::NativeFormat::NdJson, b',')
                                .and_then(all_string_schema)
                        })
                        .await?
                    } else {
                        None
                    };
                    rows += chunk.iter().filter(|&&b| b == b'\n').count();
                    self.feed_session_bytes(calls, &table, write_disposition, schema, &chunk)
                        .await?;
                    first = false;
                }
                Ok(rows + usize::from(open_line))
            }
            // NDJSON already buffered — feed the whole batch into the same resumable
            // session (used by tests / any source that emits `Bytes`).
            (faucet_core::NativeFormat::NdJson, faucet_core::NativePayload::Bytes(raw)) => {
                if raw.is_empty() {
                    return Ok(0);
                }
                if self.streams_native_appends(write_disposition) {
                    return self.append_rows(calls, &parse_ndjson(&raw)?).await;
                }
                let rows = batch.records.map(|r| r as usize).unwrap_or_else(|| {
                    raw.iter().filter(|&&b| b == b'\n').count()
                        + usize::from(ends_with_open_line(&raw, false))
                });
                let inferred = || {
                    native_batch_columns(&raw, faucet_core::NativeFormat::NdJson, b',')
                        .and_then(all_string_schema)
                };
                let schema = self.native_load_schema(calls, &table, inferred).await?;
                self.feed_session_bytes(calls, &table, write_disposition, schema, &raw)
                    .await?;
                Ok(rows)
            }
            // CSV isn't NDJSON-shaped for the resumable session, so it takes a
            // discrete CSV load job per batch (no built-in source emits this today).
            (faucet_core::NativeFormat::Csv, faucet_core::NativePayload::Bytes(raw)) => {
                if raw.is_empty() {
                    return Ok(0);
                }
                let skip_rows = if csv.has_header { Some(1) } else { None };
                let header =
                    native_batch_columns(&raw, faucet_core::NativeFormat::Csv, csv.delimiter);
                let inferred = || header.clone().and_then(all_string_schema);
                let schema = self.native_load_schema(calls, &table, inferred).await?;
                let schema = match (schema, csv.has_header, &header) {
                    (Some(s), true, Some(cols)) => Some(schema_in_column_order(&s, cols)),
                    (s, _, _) => s,
                };
                let autodetect_fallback = schema.is_none();
                let media = gzip(&raw)?;
                let job_json = self
                    .apply_create_disposition(build_load_job_json_full(
                        &self.config.project_id,
                        &self.config.dataset_id,
                        &table,
                        write_disposition,
                        self.config.location.as_deref(),
                        "CSV",
                        skip_rows,
                        schema,
                        autodetect_fallback,
                    ))
                    .to_string();
                let loaded = self.load_media(calls, &job_json, &media).await?;
                self.note_rows(1);
                Ok(match batch.records {
                    Some(r) if loaded == 0 => r as usize,
                    _ => loaded as usize,
                })
            }
            (other, _) => Err(FaucetError::Sink(format!(
                "bigquery load_native: unsupported format {other:?} for this payload"
            ))),
        }
    }

    /// The report for `n` rows written out of `offered`, as the row paths
    /// account for a keyed write.
    fn report(&self, offered: usize, n: usize) -> WriteReport {
        if self.config.write.dedups_by_key() {
            WriteReport::keyed(offered, n)
        } else {
            WriteReport::accepted(n)
        }
    }
}

#[async_trait]
impl SinkDriver for BigQueryDriver {
    fn call_context(&self) -> CallContext {
        local_call_context()
    }

    fn batch_atomicity(&self) -> faucet_core::BatchAtomicity {
        self.config.batch_atomicity()
    }

    fn set_roundtrip_recorder(
        &self,
        recorder: std::sync::Arc<faucet_core::observability::RoundtripRecorder>,
    ) {
        self.roundtrips.install(recorder);
    }

    fn connector_name(&self) -> &'static str {
        "bigquery"
    }

    /// BigQuery bulk-loads via a GCS-staged Parquet load job under `bulk_load`
    /// (#528). Advertise the `staging` capability.
    fn staged_load(&self) -> bool {
        true
    }

    /// Adds what no trait method expresses: a windowed `overwrite.scope`
    /// (#518) and a staging-free overwrite driven by `_overwrite_staging`.
    fn capabilities(&self, derived: faucet_core::Capabilities) -> faucet_core::Capabilities {
        derived
            .to_builder()
            .scoped_overwrite(true)
            .direct_overwrite(true)
            .declared_types(self.config.create_table)
            .build()
    }

    fn set_declared_columns(&self, columns: faucet_core::DeclaredColumns) {
        self.declared.set(columns);
    }

    /// A run that wrote nothing creates the declared table (#955).
    async fn complete_run(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        if self.config.create_table
            && self.config.schema.is_none()
            && !self.table_ready.load(Ordering::Acquire)
            && self.declared.for_empty_run().is_some()
        {
            self.ensure_table_ready(calls, &[]).await?;
        }
        Ok(())
    }

    fn config_schema(&self) -> serde_json::Value {
        serde_json::to_value(faucet_core::schema_for!(BigQuerySinkConfig))
            .expect("schema serialization")
    }

    fn dataset_uri(&self) -> String {
        format!(
            "bigquery://{}.{}.{}",
            self.config.project_id, self.config.dataset_id, self.config.table_id
        )
    }

    /// Preflight check (`faucet doctor`).
    ///
    /// Runs a single read-only `tables.get` against the configured
    /// `project_id.dataset_id.table_id` using the already-authenticated
    /// client built in [`BigQuerySink::new`]. This mints/uses the access
    /// token and confirms the credentials can read the target table's
    /// metadata — without inserting any rows. Auth, missing-dataset,
    /// missing-table, and permission errors all surface as a `Fail` probe
    /// with a remediation hint. The access token is never included in the
    /// reason or hint.
    async fn check(
        &self,
        calls: &CallSlot,
        ctx: &faucet_core::check::CheckContext,
    ) -> Result<faucet_core::check::CheckReport, FaucetError> {
        use faucet_core::check::{CheckReport, Probe};

        let started = std::time::Instant::now();
        let fqn = format!(
            "{}.{}.{}",
            self.config.project_id, self.config.dataset_id, self.config.table_id
        );

        let result = tokio::time::timeout(
            ctx.timeout,
            call_once_bq(
                &calls.get(),
                "control",
                self.client.table().get(
                    &self.config.project_id,
                    &self.config.dataset_id,
                    &self.config.table_id,
                    Some(vec!["tableReference"]),
                ),
            ),
        )
        .await;

        let probe = match result {
            Ok(Ok(_table)) => Probe::pass("auth", started.elapsed()),
            // A 404 naming the table proves the credentials and dataset work;
            // the table is created on the first write.
            Ok(Err(e)) if self.config.create_table && is_missing_table(&e) => {
                Probe::pass("auth", started.elapsed())
            }
            Ok(Err(e)) => Probe::fail_hint(
                "auth",
                started.elapsed(),
                format!("BigQuery tables.get on {fqn} failed: {e}"),
                "Verify the service account has roles/bigquery.dataViewer (or \
                 read access) on the dataset and that the project, dataset, and \
                 table IDs are correct.",
            ),
            Err(_elapsed) => Probe::fail_hint(
                "auth",
                started.elapsed(),
                format!(
                    "BigQuery tables.get on {fqn} timed out after {:?}",
                    ctx.timeout
                ),
                "Check network reachability to bigquery.googleapis.com and that \
                 credentials can be minted within the timeout.",
            ),
        };

        Ok(CheckReport::single(probe))
    }

    /// Finalize a streaming `media_load` resumable session, if one is open
    /// (append or solo-direct overwrite). Runs on the writer sink instance that
    /// holds the session — the reliable place to finalize, since the executor
    /// drives `begin_overwrite`/`commit_overwrite` on *other* instances. For an
    /// overwrite this commits the single `WRITE_TRUNCATE` load atomically at
    /// end-of-stream (so `commit_overwrite` is a no-op); a no-op on every
    /// non-streaming path.
    async fn flush(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        self.finalize_session(calls).await?;
        self.truncate_if_empty_direct_overwrite(calls).await
    }

    async fn write(
        &self,
        calls: &CallSlot,
        rows: &[Value],
        policy: RowPolicy,
    ) -> Result<PageWrite, FaucetError> {
        self.note_rows(rows.len());
        match policy {
            RowPolicy::PerRow => Ok(PageWrite::from_outcomes(
                self.write_partial(calls, rows).await?,
            )),
            _ => {
                let n = self.write_page(calls, rows).await?;
                Ok(PageWrite::reported(self.report(rows.len(), n)))
            }
        }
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

    fn staging(&self) -> Option<&dyn StagingDriver> {
        Some(self)
    }

    fn commit_tokens(&self) -> Option<&dyn CommitTokenDriver> {
        Some(self)
    }

    /// Scoped cleanup is always available: a BigQuery table's scope and key
    /// predicates address real columns, and the exactly-once/upsert paths
    /// already require the target table to carry a defined schema.
    fn cleanup(&self) -> Option<&dyn CleanupDriver> {
        Some(self)
    }

    fn schema(&self) -> Option<&dyn SchemaDriver> {
        Some(self)
    }

    /// Columnar Parquet loads are available for `append` and `overwrite`
    /// (#380, #635). A `bulk_load` bucket is no longer required: without one
    /// the batch is uploaded with the job itself (bucket-free media load), so
    /// the only thing a bucket buys now is staging for very large batches.
    ///
    /// Load jobs are append/truncate only, so upsert/delete stay on the
    /// `Value` MERGE path and the pipeline never negotiates the columnar loop
    /// for them.
    #[cfg(feature = "arrow")]
    fn columnar(&self) -> Option<&dyn faucet_core::driver::ColumnarDriver> {
        matches!(
            self.config.write.write_mode,
            faucet_core::WriteMode::Append | faucet_core::WriteMode::Overwrite
        )
        .then_some(self as &dyn faucet_core::driver::ColumnarDriver)
    }
}

#[async_trait]
impl StagingDriver for BigQueryDriver {
    fn active(&self) -> bool {
        self.config.write.is_overwrite()
    }

    /// Create the staging table as an empty structural clone of the target
    /// (`CREATE OR REPLACE TABLE temp LIKE target`, which also copies
    /// partitioning/clustering), dropping any leftover staging from a crashed
    /// run. Bucket-free: no GCS staging is involved. The target must already
    /// exist (LIKE requires it) — overwrite replaces its rows, not its schema.
    async fn stage(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        // Direct mode: no staging table to prepare. The first write truncates the
        // target (or creates it from the sample), so all begin has to do is make
        // sure the dataset exists when we're allowed to create it.
        if self.direct_overwrite() {
            if self.config.create_table {
                self.ensure_dataset(calls).await?;
            }
            return Ok(());
        }
        self.sweep_staging(calls).await?;
        if self.target_has_schema(calls).await? {
            self.table_ready.store(true, Ordering::Release);
            return self
                .run_ddl(
                    calls,
                    format!(
                        "CREATE OR REPLACE TABLE {} LIKE {}",
                        self.overwrite_temp_ref(),
                        self.table_ref()
                    ),
                )
                .await;
        }
        if self.config.create_table {
            // Nothing usable to overwrite yet — the target is missing or
            // schemaless. Ensure the dataset exists; the target and staging clone
            // are created by the first page's write (which supplies the schema
            // `CREATE … LIKE` needs), on whichever sink instance handles it — see
            // `insert_overwrite_page`'s self-heal. No in-memory flag is set here
            // because begin and write run on different instances. A staging
            // table left by a crashed run is dropped now, because the writers
            // create it with `IF NOT EXISTS` and would otherwise append to it.
            self.ensure_dataset(calls).await?;
            return self
                .run_ddl(
                    calls,
                    format!("DROP TABLE IF EXISTS {}", self.overwrite_temp_ref()),
                )
                .await;
        }
        Err(FaucetError::Sink(format!(
            "BigQuery overwrite target {}.{}.{} does not exist (or has no schema) and \
             `create_table` is disabled",
            self.config.project_id, self.config.dataset_id, self.config.table_id
        )))
    }

    /// Atomically replace the destination in one BigQuery multi-statement
    /// transaction — `TRUNCATE TABLE target; INSERT INTO target SELECT * FROM
    /// temp;` — so a failure rolls back and the prior rows survive.
    /// `TRUNCATE`+`INSERT` (rather than `CREATE OR REPLACE … AS SELECT`)
    /// preserves the target's own partitioning, clustering, and description. The
    /// staging table is dropped afterwards. Staging was loaded via the query
    /// path, so there is no streaming buffer to miss.
    async fn publish(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        // Direct mode loads straight into the target with one WRITE_TRUNCATE
        // job finalized by the terminal flush, so there is nothing to swap or drop.
        if self.direct_overwrite() {
            return Ok(());
        }
        // Key off the real staging table, not an in-memory flag: begin, write,
        // and commit may each run on a different sink instance (the executor uses
        // throwaway sinks), so only the BQ objects are reliable cross-instance.
        // No staging table means no page was ever written (empty source) — for a
        // previously-missing target there is nothing to create or swap, so leave
        // the destination exactly as it was rather than failing the run.
        if !self.table_exists(calls, &self.overwrite_temp_id()).await? {
            tracing::warn!(
                table = %format!(
                    "{}.{}.{}",
                    self.config.project_id, self.config.dataset_id, self.config.table_id
                ),
                "BigQuery overwrite: no staging table (source produced no rows); \
                 destination left unchanged"
            );
            return Ok(());
        }
        let temp = self.overwrite_temp_ref();
        let sql = match &self.config.scope {
            Some(scope) => {
                // The scope column is **user-supplied**, so escape rather than
                // strip (#654 M15): stripping rewrote ``a`b`` to `ab` and the
                // cleanup then deleted against a different, real column.
                let col = idempotent::quote_ident(scope.column());
                idempotent::build_scoped_overwrite_commit_sql(
                    &self.table_ref(),
                    &temp,
                    &scope.render_where_with(&col, idempotent::sql_literal),
                )
            }
            None => idempotent::build_overwrite_commit_sql(&self.table_ref(), &temp),
        };
        self.run_ddl(calls, sql).await?;
        self.run_ddl(calls, format!("DROP TABLE IF EXISTS {temp}"))
            .await
    }

    /// Drop the staging table so a failed/cancelled overwrite leaves nothing
    /// behind. Best-effort — the destination was never touched.
    async fn discard(&self, calls: &CallSlot) -> Result<(), FaucetError> {
        // Direct mode has no staging table to drop. The pipeline never flushes
        // a failed or cancelled overwrite, so the single WRITE_TRUNCATE load is
        // still open here and cancelling it leaves the target untouched.
        if self.direct_overwrite() {
            // Cancel an un-finalized resumable session so a failed run leaves no
            // dangling upload (BigQuery also GCs incomplete sessions). No staging
            // table exists in direct mode.
            self.cancel_session().await;
            tracing::debug!(
                "BigQuery direct overwrite abort: cancelled resumable session (if any)"
            );
            return Ok(());
        }
        self.run_ddl(
            calls,
            format!("DROP TABLE IF EXISTS {}", self.overwrite_temp_ref()),
        )
        .await
    }

    /// Probe for the `<table>__faucet_ovw` staging table (read-only).
    async fn staged(&self, calls: &CallSlot) -> Result<bool, FaucetError> {
        if self.table_exists(calls, &self.overwrite_temp_id()).await? {
            return Ok(true);
        }
        // Without a run token (the `faucet status` probe): any run's staging.
        Ok(self.overwrite_run.is_none() && !self.tokened_staging(calls).await?.is_empty())
    }
}

#[async_trait]
impl CleanupDriver for BigQueryDriver {
    async fn delete_absent(
        &self,
        calls: &CallSlot,
        scope: &std::collections::BTreeMap<String, Value>,
        seen: &faucet_core::SeenKeys,
    ) -> Result<u64, FaucetError> {
        self.cleanup_scope_impl(calls, scope, seen).await
    }
}

impl BigQueryDriver {
    /// The watermark row key for `scope` on this destination (R321).
    pub(crate) fn token_key(&self, scope: &str) -> String {
        faucet_core::idempotency::token_store_scope(scope, Some(&SinkDriver::dataset_uri(self)))
    }

    async fn read_token_row(
        &self,
        calls: &CallSlot,
        key: &str,
    ) -> Result<Option<String>, FaucetError> {
        self.ensure_commit_table(calls).await?;
        let mut req = QueryRequest::new(idempotent::build_select_token(
            &self.config.project_id,
            &self.config.dataset_id,
        ));
        req.use_legacy_sql = false;
        req.parameter_mode = Some("NAMED".to_string());
        req.query_parameters = Some(vec![Self::string_param("scope", key)]);

        self.roundtrips.record("query");

        let resp = call_once(&calls.get(), "query", async {
            self.client
                .job()
                .query(&self.config.project_id, req)
                .await
                .map_err(|e| FaucetError::Sink(format!("BigQuery token read failed: {e}")))
        })
        .await?;

        // The watermark is a single tiny row, so `jobs.query` returns it inline.
        // If BigQuery did not complete the read synchronously, fail safe: a
        // wrong `None` here would re-run an already-committed page and produce
        // duplicates, defeating exactly-once.
        if !resp.job_complete.unwrap_or(false) {
            return Err(FaucetError::Sink(
                "BigQuery watermark read did not complete synchronously".to_string(),
            ));
        }
        // `ResultSet` only yields rows when the response carries a schema; a
        // completed `SELECT` always returns one. If it is somehow absent we
        // cannot tell "no committed token" from "row present but unreadable",
        // and a wrong `None` would replay committed pages — fail safe instead.
        if resp.schema.is_none() {
            return Err(FaucetError::Sink(
                "BigQuery watermark read returned no schema; cannot trust the token result"
                    .to_string(),
            ));
        }

        let mut rs = ResultSet::new_from_query_response(resp);
        if rs.next_row() {
            rs.get_string_by_name(COMMIT_TOKEN_TOKEN_COL)
                .map_err(|e| FaucetError::Sink(format!("BigQuery token decode failed: {e}")))
        } else {
            Ok(None)
        }
    }
}

#[async_trait]
impl CommitTokenDriver for BigQueryDriver {
    /// The destination qualifies the watermark key (R321).
    fn token_qualifier(&self) -> Option<String> {
        Some(SinkDriver::dataset_uri(self))
    }

    /// Read the last durably-committed token for `scope` from the watermark
    /// table, so the pipeline can skip already-committed pages on resume.
    async fn last_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        self.read_token_row(calls, &self.token_key(scope)).await
    }

    async fn legacy_token(
        &self,
        calls: &CallSlot,
        scope: &str,
    ) -> Result<Option<String>, FaucetError> {
        self.read_token_row(calls, scope).await
    }

    /// Advance-only: one `MERGE` that inserts the qualified row or raises a
    /// lower token (tokens are fixed width, so text order is sequence order).
    async fn adopt_token(
        &self,
        calls: &CallSlot,
        scope: &str,
        legacy_token: &str,
    ) -> Result<(), FaucetError> {
        self.ensure_commit_table(calls).await?;
        let mut req = QueryRequest::new(idempotent::build_adopt_token(
            &self.config.project_id,
            &self.config.dataset_id,
        ));
        req.use_legacy_sql = false;
        req.parameter_mode = Some("NAMED".to_string());
        req.query_parameters = Some(vec![
            Self::string_param("scope", &self.token_key(scope)),
            Self::string_param("token", legacy_token),
        ]);
        self.run_transaction(calls, req, "BigQuery watermark adoption")
            .await
            .map(|_| ())
    }

    async fn write_with_token(
        &self,
        calls: &CallSlot,
        records: &[Value],
        scope: &str,
        token: &str,
    ) -> Result<WriteReport, FaucetError> {
        match self.write_idempotent(calls, records, scope, token).await {
            Ok(n) => Ok(self.report(records.len(), n)),
            Err(e) if e.to_string().contains(idempotent::WATERMARK_AHEAD_MARKER) => {
                let stored = self.last_token(calls, scope).await?;
                match faucet_core::check_watermark(stored.as_deref(), token) {
                    faucet_core::WatermarkCheck::Committed => {
                        tracing::warn!(
                            scope,
                            token,
                            "BigQuery exactly-once: an earlier attempt of this page committed; \
                             counting it written"
                        );
                        Ok(self.report(records.len(), records.len()))
                    }
                    _ => Err(faucet_core::watermark_ahead_error(scope, token)),
                }
            }
            Err(e) => Err(e),
        }
    }
}

#[async_trait]
impl SchemaDriver for BigQueryDriver {
    fn evolvable(&self) -> bool {
        true
    }

    fn column_matching(&self) -> faucet_core::ColumnMatching {
        faucet_core::ColumnMatching::CaseInsensitive
    }

    /// Read the live destination schema via a schema-only `tables.get`, mapped
    /// to an `infer_schema`-shaped object so the drift policy can diff a page
    /// against the real table.
    ///
    /// Returns `Ok(None)` when the target table does not exist yet (404) or
    /// carries no field definitions — both mean "no schema to diff against",
    /// so the drift pass treats every page column as new.
    async fn current_schema(&self, calls: &CallSlot) -> Result<Option<Value>, FaucetError> {
        match self.fetch_schema_fields(calls).await {
            Ok(fields) if fields.is_empty() => Ok(None),
            Ok(fields) => Ok(Some(idempotent::fieldspecs_to_json_schema(&fields))),
            Err(e) if is_table_not_found(&e) => Ok(None),
            Err(e) => Err(FaucetError::Sink(format!(
                "BigQuery current_schema (tables.get) failed: {e}"
            ))),
        }
    }

    /// Apply an additive schema evolution to the target table via `ALTER TABLE`
    /// DDL (issue #194):
    ///
    /// - additions → `ADD COLUMN IF NOT EXISTS <col> <type>`
    /// - widenings → `ALTER COLUMN <col> SET DATA TYPE <type>`
    /// - nullability relaxations → `ALTER COLUMN <col> DROP NOT NULL`
    ///
    /// Each statement runs as its own `jobs.query` job, verified to completion
    /// via the authoritative job-status check. Every statement is idempotent so
    /// concurrent runs converge. The cached schema is invalidated afterwards so
    /// the next page re-fetches the evolved table.
    async fn evolve(
        &self,
        calls: &CallSlot,
        evolution: &faucet_core::SchemaEvolution,
    ) -> Result<(), FaucetError> {
        let table_ref = self.table_ref();

        for c in &evolution.additions {
            let bq = idempotent::base_to_bq(
                faucet_core::json_schema_base_type(&c.to).unwrap_or(faucet_core::SqlBaseType::Text),
            );
            self.run_ddl(
                calls,
                idempotent::build_add_column_ddl(&table_ref, &c.name, bq),
            )
            .await?;
        }
        for c in &evolution.widenings {
            let bq = idempotent::widened_bq_type(
                c.from.as_ref().and_then(faucet_core::json_schema_base_type),
                faucet_core::json_schema_base_type(&c.to).unwrap_or(faucet_core::SqlBaseType::Text),
            );
            self.run_ddl(
                calls,
                idempotent::build_alter_type_ddl(&table_ref, &c.name, bq),
            )
            .await?;
        }
        for col in &evolution.relax_nullability {
            self.run_ddl(calls, idempotent::build_drop_not_null_ddl(&table_ref, col))
                .await?;
        }

        // Invalidate the cached schema so the next exactly-once / upsert page
        // (and the next drift diff) reads the evolved table.
        *self.schema_cache.write().await = None;
        Ok(())
    }
}

#[cfg(feature = "arrow")]
#[async_trait]
impl faucet_core::driver::ColumnarDriver for BigQueryDriver {
    /// Write one Arrow `RecordBatch` as a BigQuery `PARQUET` load job.
    ///
    /// Two routes, chosen by whether a staging bucket is configured:
    /// `bulk_load` stages the Parquet on GCS and loads from `gs://`; without
    /// it the bytes are POSTed with the job (#635). The bodies live in
    /// `load.rs` (pure cloud I/O that cannot run in CI, so `codecov.yml`
    /// excludes that file exactly as it does the GCS connectors).
    ///
    /// Under `write_mode: overwrite` a batch is written through the same
    /// path as an overwrite row page (one resumable `WRITE_TRUNCATE` session
    /// finalized at flush, or the staging table for a scoped or grouped
    /// overwrite), so a failure before commit leaves the prior table intact.
    async fn write_columnar(
        &self,
        calls: &CallSlot,
        batch: &arrow::array::RecordBatch,
    ) -> Result<usize, FaucetError> {
        self.note_rows(batch.num_rows());
        if self.config.write.write_mode == faucet_core::WriteMode::Overwrite {
            if self.config.bulk_load.is_some() {
                return Err(FaucetError::Sink(
                    "BigQuery: `write_mode: overwrite` on the columnar path is bucket-free \
                     only — remove `bulk_load` (the staged path's write disposition is \
                     fixed per config, so it cannot truncate-then-append within a run)"
                        .into(),
                ));
            }
            let rows = faucet_core::record_batch_to_values(batch)?;
            return self.insert_overwrite_page(calls, &rows).await;
        }
        // `create_table: false` plus a missing table is a typed error here,
        // not a failed load job (the job itself also carries CREATE_NEVER).
        if !self.config.create_table && !self.columnar_table_checked.load(Ordering::Acquire) {
            if !self.table_exists(calls, &self.config.table_id).await? {
                return Err(FaucetError::Sink(format!(
                    "BigQuery table {}.{}.{} does not exist and `create_table` is disabled",
                    self.config.project_id, self.config.dataset_id, self.config.table_id
                )));
            }
            // Checked once per sink instance, as the row path does.
            self.columnar_table_checked.store(true, Ordering::Release);
        }
        if self.config.bulk_load.is_some() {
            self.roundtrips.record("load");
            return crate::load::write_columnar_in(
                &calls.get(),
                &self.client,
                &self.config,
                &self.gcs_store,
                batch,
            )
            .await;
        }
        // One Parquet load per run; later batches take the row path (SQL-36).
        if self.columnar_loaded.swap(true, Ordering::AcqRel) {
            let rows = faucet_core::record_batch_to_values(batch)?;
            return self.append_rows(calls, &rows).await;
        }
        let token = self.access_token(calls).await?;
        self.roundtrips.record("load");
        crate::load::write_columnar_media_in(
            &calls.get(),
            &self.client,
            &self.config,
            self.upload_base(),
            &token,
            &self.config.table_id,
            "WRITE_APPEND",
            None,
            batch,
        )
        .await
    }
}

#[cfg(test)]
mod tests {

    /// The value-fidelity corpus (#885): the NDJSON a load job carries reads
    /// back unchanged.
    #[test]
    fn the_fidelity_corpus_encodes_unchanged() {
        use faucet_conformance::fidelity;
        let sent = fidelity::corpus();
        let ndjson = super::records_to_ndjson(&sent).unwrap();
        let landed: Vec<serde_json::Value> = ndjson
            .lines()
            .map(|l| faucet_core::fidelity::from_str(l).unwrap())
            .collect();
        fidelity::assert_round_trip(&sent, &landed, fidelity::Tolerance::exact());
    }

    #[tokio::test]
    async fn call_once_never_resends_under_a_retrying_context() {
        let fast = std::time::Duration::from_millis(1);
        let calls = faucet_core::CallContext::new().with_retry(faucet_core::RetryPolicy {
            max_attempts: 2,
            base: fast,
            max: fast,
            jitter: false,
            ..Default::default()
        });
        let attempts = std::sync::atomic::AtomicUsize::new(0);
        let err = super::call_once::<(), _>(&calls, "insert", async {
            attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Err(faucet_core::FaucetError::RateLimited(fast))
        })
        .await
        .expect_err("the one attempt fails");
        assert!(
            matches!(err, faucet_core::FaucetError::RateLimited(_)),
            "the attempt's own error surfaces: {err:?}"
        );
        assert_eq!(attempts.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[test]
    fn concurrent_update_aborts_are_recognised_and_jitter_is_bounded() {
        use gcp_bigquery_client::model::error_proto::ErrorProto;
        let e = |m: &str| ErrorProto {
            message: Some(m.into()),
            ..Default::default()
        };
        assert!(super::is_concurrent_txn_abort(&e(
            "Transaction is aborted due to concurrent update against table p:d.t"
        )));
        assert!(super::is_concurrent_txn_abort(&e(
            "Could not serialize access to table p:d.t due to concurrent update"
        )));
        assert!(!super::is_concurrent_txn_abort(&e("Bad cast")));
        assert!(!super::is_concurrent_txn_abort(&ErrorProto::default()));
        let d = std::time::Duration::from_millis(200);
        assert!(super::txn_jitter(d) < std::time::Duration::from_millis(100));
        assert_eq!(
            super::txn_jitter(std::time::Duration::ZERO),
            std::time::Duration::ZERO
        );
    }

    #[test]
    fn csv_schema_follows_the_header_order() {
        let schema = json!({"fields": [
            {"name": "b", "type": "INTEGER", "mode": "REQUIRED"},
            {"name": "a", "type": "DATE", "mode": "NULLABLE"}
        ]});
        let ordered = super::schema_in_column_order(&schema, &["a".into(), "b".into(), "c".into()]);
        let f = ordered["fields"].as_array().unwrap();
        assert_eq!(f[0]["name"], "a");
        assert_eq!(f[0]["type"], "DATE");
        assert_eq!(f[1]["type"], "INTEGER");
        assert_eq!(
            f[2],
            json!({"name": "c", "type": "STRING", "mode": "NULLABLE"})
        );
    }

    #[test]
    fn job_timeout_zero_never_expires() {
        let long_ago = std::time::Instant::now() - std::time::Duration::from_secs(10);
        assert!(!super::job_timed_out(std::time::Duration::ZERO, long_ago));
        assert!(super::job_timed_out(
            std::time::Duration::from_secs(1),
            long_ago
        ));
        assert!(!super::job_timed_out(
            std::time::Duration::from_secs(60),
            std::time::Instant::now()
        ));
    }

    #[test]
    fn persisted_bytes_reads_the_308_range_header() {
        assert_eq!(super::persisted_bytes(None).unwrap(), 0);
        assert_eq!(
            super::persisted_bytes(Some("bytes=0-262143")).unwrap(),
            262_144
        );
        assert_eq!(super::persisted_bytes(Some(" bytes=0-0 ")).unwrap(), 1);
        for bad in ["bytes=5-9", "bytes=0-x", "0-9"] {
            assert!(super::persisted_bytes(Some(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn upload_client_builds() {
        assert!(super::upload_client().is_ok());
        assert!(super::resumable_client().is_ok());
        let cell = std::sync::OnceLock::new();
        let mut builds = 0;
        for _ in 0..3 {
            super::shared_client(&cell, || {
                builds += 1;
                super::upload_builder()
                    .build_reqwest()
                    .map_err(|e| FaucetError::Sink(e.to_string()))
            })
            .unwrap();
        }
        assert_eq!(builds, 1, "the client is built once and reused");
        let failing = std::sync::OnceLock::new();
        assert!(super::shared_client(&failing, || Err(FaucetError::Sink("x".into()))).is_err());
    }

    use super::{
        BigQuerySinkConfig, Job, all_string_schema, appends_via_media_load, build_load_job_json,
        build_load_job_json_fmt, build_load_job_json_full, build_multipart_related,
        deletes_to_payload, dml_affected_rows, existing_load_schema, gzip, is_direct_overwrite,
        json_schema_to_load_schema, media_boundary, multipart_boundary, native_batch_columns,
        records_to_ndjson, scope_to_payload,
    };
    use faucet_common_bigquery::BigQueryCredentials;
    use faucet_core::{FaucetError, KeyTuple};
    use serde_json::json;

    #[test]
    fn json_schema_to_load_schema_maps_types_and_nullability() {
        // `infer_schema`-shaped input, including a nullable `[T,null]` fragment.
        let schema = json!({
            "type": "object",
            "properties": {
                "rec_id": { "type": "integer" },
                "amount": { "type": "number" },
                "posted": { "type": ["boolean", "null"] },
                "name":   { "type": "string" },
                "blob":   { "type": "object" },
            }
        });
        let out = json_schema_to_load_schema(&schema).unwrap();
        let fields = out["fields"].as_array().unwrap();
        // Sorted by name for determinism.
        let by: std::collections::HashMap<&str, &str> = fields
            .iter()
            .map(|f| (f["name"].as_str().unwrap(), f["type"].as_str().unwrap()))
            .collect();
        assert_eq!(by["rec_id"], "INTEGER");
        assert_eq!(by["amount"], "FLOAT");
        assert_eq!(by["posted"], "BOOLEAN"); // non-null token picked from [T,null]
        assert_eq!(by["name"], "STRING");
        assert_eq!(by["blob"], "JSON");
        assert!(fields.iter().all(|f| f["mode"] == "NULLABLE"));
    }

    #[test]
    fn declared_load_schema_uses_load_keywords() {
        use faucet_core::{DeclaredColumn, DeclaredColumns, LogicalType};
        let d = DeclaredColumns::new([
            DeclaredColumn::new("id", LogicalType::Int64, false),
            DeclaredColumn::new("ok", LogicalType::Bool, true),
            DeclaredColumn::new("f", LogicalType::Float64, true),
            DeclaredColumn::new("at", LogicalType::Timestamp { tz: false }, true),
        ]);
        let out = crate::sink::declared_load_schema(&[], &d).unwrap();
        let types: Vec<&str> = out["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["type"].as_str().unwrap())
            .collect();
        assert_eq!(types, ["INTEGER", "BOOLEAN", "FLOAT", "DATETIME"]);
        assert!(crate::sink::declared_load_schema(&[], &d.reshaped()).is_none());
    }

    #[test]
    fn json_schema_to_load_schema_none_when_no_columns() {
        assert!(
            json_schema_to_load_schema(&json!({ "type": "object", "properties": {} })).is_none()
        );
        assert!(json_schema_to_load_schema(&json!({ "type": "object" })).is_none());
    }

    // dataset_uri test is skipped: BigQuerySink::new() requires GCP credentials
    // (build_client fetches auth in new()), and from_parts() requires a
    // gcp_bigquery_client::Client which cannot be constructed without auth.

    #[test]
    fn deletes_to_payload_preserves_number_type() {
        // The delete payload must keep an integer key as a JSON number (not the
        // string "2"), so the matching `CAST(JSON_VALUE(d, '$.id') AS INT64)`
        // semi-join compares like-for-like.
        let p = deletes_to_payload(&[KeyTuple(vec![("id".into(), json!(2))])]);
        let v: serde_json::Value = serde_json::from_str(&p).expect("valid JSON");
        assert_eq!(v, json!([{"id": 2}]));
        assert!(v[0]["id"].is_number(), "id must serialize as a number: {p}");
    }

    #[test]
    fn deletes_to_payload_composite_key_roundtrips() {
        let p = deletes_to_payload(&[KeyTuple(vec![
            ("tenant".into(), json!("acme")),
            ("id".into(), json!(7)),
        ])]);
        let v: serde_json::Value = serde_json::from_str(&p).expect("valid JSON");
        assert_eq!(v, json!([{"tenant": "acme", "id": 7}]));
    }

    // --- scoped cleanup (issue #478) ---

    #[test]
    fn scope_to_payload_is_one_object_with_typed_values() {
        let scope = std::collections::BTreeMap::from([
            ("contact_id".to_string(), json!(42)),
            ("region".to_string(), json!("eu")),
        ]);
        let v: serde_json::Value = serde_json::from_str(&scope_to_payload(&scope)).expect("JSON");
        assert_eq!(v, json!({"contact_id": 42, "region": "eu"}));
        // An integer scope value must stay a JSON number so the matching
        // `CAST(JSON_VALUE(@scope, '$.contact_id') AS INT64)` compares like-for-like.
        assert!(v["contact_id"].is_number());
    }

    #[test]
    fn seen_keys_serialize_through_the_same_payload_shape() {
        // An empty written-key set is meaningful (the source reported the scope
        // empty), and must serialize to `[]` so `NOT EXISTS` deletes the scope.
        assert_eq!(deletes_to_payload(&[]), "[]");
    }

    #[test]
    fn dml_affected_rows_reads_the_job_statistics() {
        use gcp_bigquery_client::model::job_statistics::JobStatistics;
        use gcp_bigquery_client::model::job_statistics2::JobStatistics2;

        let job = |n: Option<&str>| Job {
            statistics: Some(JobStatistics {
                query: Some(JobStatistics2 {
                    num_dml_affected_rows: n.map(str::to_string),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(dml_affected_rows(&job(Some("7"))), 7);
        assert_eq!(dml_affected_rows(&job(Some("0"))), 0);
        // Absent / unparseable stats report 0 rather than failing: by this point
        // the delete has already been verified to have committed.
        assert_eq!(dml_affected_rows(&job(None)), 0);
        assert_eq!(dml_affected_rows(&job(Some("not-a-number"))), 0);
        assert_eq!(dml_affected_rows(&Job::default()), 0);
    }

    // --- media-upload load job (`media_load`) ---

    #[test]
    fn records_to_ndjson_emits_one_compact_object_per_line() {
        let ndjson = records_to_ndjson(&[json!({"a": 1}), json!({"b": "x"})]).expect("ndjson");
        assert_eq!(ndjson, "{\"a\":1}\n{\"b\":\"x\"}\n");
    }

    #[test]
    fn records_to_ndjson_rejects_non_object_record() {
        let err = records_to_ndjson(&[json!({"a": 1}), json!(5)]).unwrap_err();
        assert!(matches!(err, FaucetError::Sink(m) if m.contains("record 1")));
    }

    fn bare_session() -> super::UploadSession {
        super::UploadSession {
            session_uri: "http://127.0.0.1:1/upload".to_string(),
            offset: 0,
            encoder: Some(flate2::write::GzEncoder::new(
                Vec::new(),
                flate2::Compression::default(),
            )),
            http: super::resumable_client().unwrap(),
            calls: faucet_core::CallContext::new(),
            finalized: false,
            tail: None,
            job: None,
            confirmed: false,
            poisoned: None,
            appending: true,
            chunk_threshold: usize::MAX,
        }
    }

    fn gunzip(bytes: &[u8]) -> Vec<u8> {
        use std::io::Read;
        let mut out = Vec::new();
        flate2::read::GzDecoder::new(bytes)
            .read_to_end(&mut out)
            .unwrap();
        out
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_session_compresses_small_and_large_pages_into_one_gzip_stream() {
        let small: Vec<serde_json::Value> = (0..3).map(|i| json!({"id": i})).collect();
        let large: Vec<serde_json::Value> = (0..4000)
            .map(|i| json!({"id": i, "text": format!("row {i} {}", "x".repeat(i % 37))}))
            .collect();
        let large_ndjson = records_to_ndjson(&large).unwrap();
        assert!(large_ndjson.len() > super::BLOCKING_GZIP_BYTES);

        let mut session = bare_session();
        session.feed(&small).await.unwrap();
        session.feed(&large).await.unwrap();
        session.feed_bytes(b"{\"raw\":1}\n").await.unwrap();
        session.feed_bytes(large_ndjson.as_bytes()).await.unwrap();
        let tail = session.finish().unwrap();

        let mut expected = records_to_ndjson(&small).unwrap();
        expected.push_str(&large_ndjson);
        expected.push_str("{\"raw\":1}\n");
        expected.push_str(&large_ndjson);
        assert_eq!(gunzip(&tail), expected.as_bytes());

        let mut inline = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut inline, records_to_ndjson(&small).unwrap().as_bytes())
            .unwrap();
        std::io::Write::write_all(&mut inline, large_ndjson.as_bytes()).unwrap();
        std::io::Write::write_all(&mut inline, b"{\"raw\":1}\n").unwrap();
        std::io::Write::write_all(&mut inline, large_ndjson.as_bytes()).unwrap();
        assert_eq!(
            &tail[..],
            &inline.finish().unwrap()[..],
            "same bytes as one inline encoder"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_session_whose_write_was_dropped_mid_compression_fails_every_later_use() {
        let mut session = bare_session();
        // What a write dropped while its page was on the blocking thread
        // leaves behind: no encoder.
        session.encoder = None;
        for err in [
            session.feed(&[json!({"id": 1})]).await.unwrap_err(),
            session.feed_bytes(b"{}\n").await.unwrap_err(),
            session.finish().unwrap_err(),
        ] {
            assert!(
                err.to_string().contains("interrupted while compressing"),
                "{err}"
            );
        }

        let big: Vec<u8> = (0..super::BLOCKING_GZIP_BYTES * 256)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        let mut session = bare_session();
        {
            let write = session.feed_bytes(&big);
            tokio::pin!(write);
            let dropped = futures::poll!(write.as_mut());
            assert!(
                dropped.is_pending(),
                "the page is compressed off the worker"
            );
        }
        assert!(session.encoder.is_none());
        assert!(session.finish().is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gzip_off_worker_matches_gzip() {
        for len in [
            0,
            10,
            super::BLOCKING_GZIP_BYTES - 1,
            super::BLOCKING_GZIP_BYTES * 3,
        ] {
            let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            assert_eq!(
                super::gzip_off_worker(data.clone()).await.unwrap(),
                gzip(&data).unwrap(),
                "{len}"
            );
        }
    }

    #[test]
    fn records_to_ndjson_empty_is_empty_string() {
        assert_eq!(records_to_ndjson(&[]).expect("ndjson"), "");
    }

    #[test]
    fn build_load_job_json_shape_ndjson_append() {
        let job = build_load_job_json("proj", "ds", "tbl", "WRITE_APPEND", None);
        let load = &job["configuration"]["load"];
        assert_eq!(load["sourceFormat"], "NEWLINE_DELIMITED_JSON");
        assert_eq!(load["writeDisposition"], "WRITE_APPEND");
        assert_eq!(
            load["ignoreUnknownValues"], false,
            "an append must not drop fields the table lacks (SQL-94)"
        );
        assert_eq!(load["destinationTable"]["projectId"], "proj");
        assert_eq!(load["destinationTable"]["datasetId"], "ds");
        assert_eq!(load["destinationTable"]["tableId"], "tbl");
        // No location → no jobReference.
        assert!(job.get("jobReference").is_none());
    }

    #[test]
    fn build_load_job_json_includes_location_when_set() {
        let job = build_load_job_json("proj", "ds", "tbl", "WRITE_APPEND", Some("EU"));
        assert_eq!(job["jobReference"]["location"], "EU");
        assert_eq!(job["jobReference"]["projectId"], "proj");
    }

    #[test]
    fn build_load_job_json_fmt_csv_with_header_and_autodetect() {
        // The native byte-passthrough path (#633): CSV source format, skip the
        // header row, and let BigQuery autodetect the schema.
        let job = build_load_job_json_fmt(
            "proj",
            "ds",
            "tbl",
            "WRITE_TRUNCATE",
            None,
            "CSV",
            Some(1),
            true,
        );
        let load = &job["configuration"]["load"];
        assert_eq!(load["sourceFormat"], "CSV");
        assert_eq!(load["writeDisposition"], "WRITE_TRUNCATE");
        assert_eq!(load["skipLeadingRows"], 1);
        assert_eq!(load["autodetect"], true);
        assert_eq!(
            load["ignoreUnknownValues"], false,
            "a truncating load must not drop unknown fields (SQL-35)"
        );
        let append =
            build_load_job_json_fmt("p", "d", "t", "WRITE_APPEND", None, "CSV", None, true);
        assert_eq!(
            append["configuration"]["load"]["ignoreUnknownValues"],
            false
        );
    }

    #[test]
    fn an_existing_table_schema_becomes_the_load_schema() {
        let empty = gcp_bigquery_client::model::table_schema::TableSchema::new(vec![]);
        assert_eq!(existing_load_schema(&empty).unwrap(), None);
        let none = gcp_bigquery_client::model::table_schema::TableSchema { fields: None };
        assert_eq!(existing_load_schema(&none).unwrap(), None);
        let mut amount =
            gcp_bigquery_client::model::table_field_schema::TableFieldSchema::numeric("amount");
        amount.description = Some("money".into());
        amount.mode = Some("REQUIRED".into());
        let schema = gcp_bigquery_client::model::table_schema::TableSchema::new(vec![amount]);
        let load = existing_load_schema(&schema).unwrap().unwrap();
        assert_eq!(load["fields"][0]["name"], "amount");
        assert_eq!(load["fields"][0]["type"], "NUMERIC");
        assert_eq!(load["fields"][0]["mode"], "REQUIRED");
        assert_eq!(load["fields"][0]["description"], "money");
    }

    #[test]
    fn build_load_job_json_fmt_ndjson_no_skip_rows_key() {
        let job = build_load_job_json_fmt(
            "p",
            "d",
            "t",
            "WRITE_APPEND",
            None,
            "NEWLINE_DELIMITED_JSON",
            None,
            true,
        );
        let load = &job["configuration"]["load"];
        assert_eq!(load["sourceFormat"], "NEWLINE_DELIMITED_JSON");
        assert_eq!(load["autodetect"], true);
        // No CSV header → the key is absent, not null.
        assert!(load.get("skipLeadingRows").is_none());
    }

    #[test]
    fn all_string_schema_builds_nullable_string_fields() {
        let s = all_string_schema(["Id".to_string(), "Name".to_string()]).unwrap();
        let fields = s["fields"].as_array().unwrap();
        assert_eq!(fields.len(), 2);
        assert_eq!(fields[0]["name"], "Id");
        assert_eq!(fields[0]["type"], "STRING");
        assert_eq!(fields[0]["mode"], "NULLABLE");
        assert_eq!(fields[1]["name"], "Name");
        // Empty column set → no schema (fall back to autodetect).
        assert!(all_string_schema(Vec::<String>::new()).is_none());
    }

    #[test]
    fn native_batch_columns_reads_first_ndjson_and_csv_line() {
        let nd = b"{\"Id\":\"1\",\"Name\":\"a\"}\n{\"Id\":\"2\"}\n";
        let cols = native_batch_columns(nd, faucet_core::NativeFormat::NdJson, b',').unwrap();
        assert_eq!(cols, vec!["Id".to_string(), "Name".to_string()]);
        let csv = b"Id,Name\r\n1,a\n";
        let cols = native_batch_columns(csv, faucet_core::NativeFormat::Csv, b',').unwrap();
        assert_eq!(cols, vec!["Id".to_string(), "Name".to_string()]);
        // Empty input → None.
        assert!(native_batch_columns(b"", faucet_core::NativeFormat::NdJson, b',').is_none());
    }

    #[test]
    fn load_job_with_explicit_schema_disables_autodetect() {
        // The native path passes an all-STRING schema; it must win over autodetect
        // (the bug that broke the first native run was autodetect type-inference).
        let schema = all_string_schema(["Id".to_string(), "Amount".to_string()]);
        let job = build_load_job_json_full(
            "p",
            "d",
            "t",
            "WRITE_TRUNCATE",
            None,
            "NEWLINE_DELIMITED_JSON",
            None,
            schema,
            true, // even with autodetect requested, an explicit schema forces it off
        );
        let load = &job["configuration"]["load"];
        assert_eq!(load["autodetect"], false);
        assert_eq!(load["schema"]["fields"][1]["name"], "Amount");
        assert_eq!(load["schema"]["fields"][1]["type"], "STRING");
    }

    #[test]
    fn media_boundary_matches_str_wrapper_and_is_absent() {
        let payload = b"{\"a\":1}\n";
        let b = media_boundary(payload);
        assert_eq!(b, multipart_boundary("{\"a\":1}\n"));
        assert!(b.starts_with("faucetbq") && b.ends_with("boundary"));
        assert!(!String::from_utf8_lossy(payload).contains(&b));
    }

    #[test]
    fn multipart_boundary_is_deterministic_and_absent_from_payload() {
        let ndjson = "{\"a\":1}\n";
        let b1 = multipart_boundary(ndjson);
        let b2 = multipart_boundary(ndjson);
        assert_eq!(b1, b2, "same payload → same boundary");
        assert!(!ndjson.contains(&b1), "boundary must not appear in payload");
        assert!(b1.starts_with("faucetbq") && b1.ends_with("boundary"));
    }

    #[test]
    fn build_multipart_related_has_both_parts_and_closing_delimiter() {
        let ndjson = "{\"a\":1}\n";
        let boundary = multipart_boundary(ndjson);
        let job_json = build_load_job_json("p", "d", "t", "WRITE_APPEND", None).to_string();
        // Media part is raw bytes (uncompressed here so the assertions can read it).
        let body = build_multipart_related(&boundary, &job_json, ndjson.as_bytes());
        let text = String::from_utf8(body).expect("utf8");
        // Two opening delimiters + one closing delimiter.
        assert_eq!(text.matches(&format!("--{boundary}\r\n")).count(), 2);
        assert!(text.ends_with(&format!("--{boundary}--\r\n")));
        assert!(text.contains("Content-Type: application/json; charset=UTF-8"));
        assert!(text.contains("Content-Type: application/octet-stream"));
        assert!(text.contains("NEWLINE_DELIMITED_JSON"));
        assert!(text.contains("{\"a\":1}"));
    }

    #[test]
    fn is_direct_overwrite_matrix() {
        let base = || {
            let mut c =
                BigQuerySinkConfig::new("p", "d", "t", BigQueryCredentials::ApplicationDefault);
            c.write.write_mode = faucet_core::WriteMode::Overwrite;
            c
        };

        // Solo media-load overwrite ⇒ direct (no staging).
        let mut c = base();
        c.media_load = true;
        assert!(is_direct_overwrite(&c));

        // Grouped (executor set `_overwrite_staging`) ⇒ stage.
        let mut c = base();
        c.media_load = true;
        c.overwrite_staging = true;
        assert!(!is_direct_overwrite(&c));

        // Scoped/windowed overwrite ⇒ stage (partial replace can't truncate).
        let mut c = base();
        c.media_load = true;
        c.scope = Some(faucet_core::OverwriteScope::Window {
            column: "d".into(),
            from: json!("2024-01-01"),
            to: json!("2024-02-01"),
        });
        assert!(!is_direct_overwrite(&c));

        // Non-media overwrite (jobs.query path) ⇒ always stage. `media_load`
        // now defaults to true (#612), so opting out is what selects that path.
        let mut c = base();
        c.media_load = false;
        assert!(!is_direct_overwrite(&c));

        // And the default config takes the direct load — the whole point of
        // the flip: a solo overwrite is one atomic `WRITE_TRUNCATE` load.
        assert!(
            is_direct_overwrite(&base()),
            "a default solo overwrite must take the direct load path"
        );
    }

    #[test]
    fn a_reopened_truncate_session_appends_instead_of_truncating_again() {
        assert_eq!(
            super::session_disposition("WRITE_TRUNCATE", false),
            "WRITE_TRUNCATE"
        );
        assert_eq!(
            super::session_disposition("WRITE_TRUNCATE", true),
            "WRITE_APPEND"
        );
        assert_eq!(
            super::session_disposition("WRITE_APPEND", true),
            "WRITE_APPEND"
        );
        assert_eq!(
            super::session_disposition("WRITE_APPEND", false),
            "WRITE_APPEND"
        );
    }

    #[test]
    fn appends_via_media_load_yields_to_an_explicit_insert_id_field() {
        let base =
            || BigQuerySinkConfig::new("p", "d", "t", BigQueryCredentials::ApplicationDefault);

        // The #612 default: appends take the bulk load path.
        assert!(
            appends_via_media_load(&base()),
            "a default append must take the load path"
        );

        // Opting out selects the per-page insertAll path.
        let mut c = base();
        c.media_load = false;
        assert!(!appends_via_media_load(&c));

        // `insert_id_field` asks for insertAll's best-effort dedup, which a
        // load job cannot honour — so it wins over the default. Losing it
        // silently is the regression this guards.
        let c = base().with_insert_id_field("event_id");
        assert!(
            !appends_via_media_load(&c),
            "an explicit insert_id_field must keep appends on the streaming path"
        );

        // Both opted out ⇒ still streaming, for the same reason.
        let mut c = base().with_insert_id_field("event_id");
        c.media_load = false;
        assert!(!appends_via_media_load(&c));
    }

    #[test]
    fn gzip_media_round_trips_to_original_ndjson() {
        use std::io::Read;
        let ndjson =
            records_to_ndjson(&[json!({"a": 1, "b": "x"}), json!({"a": 2, "b": "y"})]).unwrap();
        let compressed = gzip(ndjson.as_bytes()).expect("gzip");
        // Compressed bytes are not the raw payload (a real gzip stream).
        assert_ne!(compressed.as_slice(), ndjson.as_bytes());
        assert_eq!(&compressed[..2], &[0x1f, 0x8b], "gzip magic bytes");
        let mut dec = flate2::read::GzDecoder::new(&compressed[..]);
        let mut out = String::new();
        dec.read_to_string(&mut out).expect("gunzip");
        assert_eq!(out, ndjson);
    }

    #[test]
    fn build_multipart_related_embeds_binary_media_verbatim() {
        // A gzip stream contains bytes like 0x00 that must survive the byte-wise
        // assembly (a `format!`-based body would corrupt them).
        let media = gzip(b"{\"a\":1}\n").expect("gzip");
        let boundary = "faucetbqTESTboundary";
        let job_json = build_load_job_json("p", "d", "t", "WRITE_TRUNCATE", None).to_string();
        let body = build_multipart_related(boundary, &job_json, &media);
        // The exact gzip bytes appear contiguously in the assembled body.
        assert!(
            body.windows(media.len()).any(|w| w == media.as_slice()),
            "gzip media must be embedded verbatim"
        );
        assert!(body.ends_with(format!("\r\n--{boundary}--\r\n").as_bytes()));
    }

    #[test]
    fn deletes_to_payload_multiple_rows() {
        let p = deletes_to_payload(&[
            KeyTuple(vec![("id".into(), json!(1))]),
            KeyTuple(vec![("id".into(), json!(2))]),
        ]);
        let v: serde_json::Value = serde_json::from_str(&p).expect("valid JSON");
        assert_eq!(v, json!([{"id": 1}, {"id": 2}]));
    }

    #[test]
    fn transient_classification_is_typed_never_message_based() {
        use super::{is_table_not_found, is_transient_bq_error};
        use gcp_bigquery_client::error::BQError;

        fn response_err(code: i64) -> BQError {
            BQError::ResponseError {
                error: gcp_bigquery_client::error::ResponseError {
                    error: gcp_bigquery_client::error::NestedResponseError {
                        code,
                        errors: Vec::new(),
                        // Deliberately a message that mentions nothing about
                        // retriability: classification must read the code only.
                        message: "whatever the vendor says today".to_string(),
                        status: String::new(),
                    },
                },
            }
        }

        // Retriable statuses.
        for code in [429, 500, 502, 503, 504] {
            assert!(is_transient_bq_error(&response_err(code)), "{code}");
        }
        // Permanent statuses — a bad request or a missing table must fail fast.
        for code in [400, 401, 403, 404, 409] {
            assert!(!is_transient_bq_error(&response_err(code)), "{code}");
        }
        // 404 is the table-not-found probe signal (used to decide create-vs-use).
        assert!(is_table_not_found(&response_err(404)));
        assert!(!is_table_not_found(&response_err(500)));
    }

    #[test]
    fn only_a_missing_table_passes_the_preflight() {
        use gcp_bigquery_client::error::{BQError, NestedResponseError, ResponseError};
        let err = |code: i64, message: &str| BQError::ResponseError {
            error: ResponseError {
                error: NestedResponseError {
                    code,
                    errors: Vec::new(),
                    message: message.to_string(),
                    status: String::new(),
                },
            },
        };
        assert!(super::is_missing_table(&err(404, "Not found: Table p:d.t")));
        assert!(!super::is_missing_table(&err(
            404,
            "Not found: Dataset p:d"
        )));
        assert!(!super::is_missing_table(&err(
            404,
            "Not found: Project typo"
        )));
        assert!(!super::is_missing_table(&err(
            403,
            "Not found: Table p:d.t"
        )));
    }

    #[test]
    fn native_batch_columns_reads_a_csv_header_and_ignores_other_formats() {
        use faucet_core::NativeFormat;
        // CSV: the first line is the header, CR stripped, delimiter honored.
        assert_eq!(
            native_batch_columns(b"a;b;c\r\n1;2;3\n", NativeFormat::Csv, b';'),
            Some(vec!["a".to_string(), "b".to_string(), "c".to_string()])
        );
        // A format with no header line yields nothing to declare.
        assert_eq!(
            native_batch_columns(b"PAR1", NativeFormat::Parquet, b','),
            None
        );
        // Non-UTF8 CSV bytes are not a panic, just "no columns".
        assert_eq!(
            native_batch_columns(&[0xff, 0xfe, b'\n'], NativeFormat::Csv, b','),
            None
        );
    }

    #[test]
    fn an_unterminated_last_ndjson_line_is_counted() {
        use super::ends_with_open_line;
        assert!(!ends_with_open_line(b"{}\n", false));
        assert!(ends_with_open_line(b"{}\n{\"a\"", false));
        assert!(ends_with_open_line(b":1}", true));
        assert!(!ends_with_open_line(b"  ", false));
        assert!(!ends_with_open_line(b"}\n \r", true));
    }

    #[test]
    fn a_quoted_csv_header_is_parsed_like_any_csv_reader() {
        use faucet_core::NativeFormat;
        let cols = |raw: &[u8]| native_batch_columns(raw, NativeFormat::Csv, b',');
        assert_eq!(
            cols(b"\"id\",\"name, full\",\"say \"\"hi\"\"\"\r\n1,2,3\n"),
            Some(vec![
                "id".to_string(),
                "name, full".to_string(),
                "say \"hi\"".to_string()
            ])
        );
        assert_eq!(
            cols(b"\"multi\nline\",b\n1,2\n"),
            Some(vec!["multi\nline".to_string(), "b".to_string()])
        );
        assert_eq!(cols(b"a,\"never closed\n"), None);
        assert_eq!(cols(b"x,y"), Some(vec!["x".to_string(), "y".to_string()]));
    }

    #[test]
    fn an_unsettled_chunk_text_tells_a_rejection_from_an_unknown_outcome() {
        use faucet_core::FaucetError;
        let status = |s: u16| FaucetError::HttpStatus {
            status: s,
            url: "u".into(),
            body: "b".into(),
        };
        assert!(
            super::unsettled_chunk_text(&status(400))
                .starts_with("BigQuery insertAll request was rejected")
        );
        for s in [408u16, 429, 500] {
            assert!(
                super::unsettled_chunk_text(&status(s))
                    .contains("may or may not have been inserted"),
                "{s}"
            );
        }
        assert!(
            super::unsettled_chunk_text(&FaucetError::Sink("x".into())).contains("may or may not")
        );
    }
}
