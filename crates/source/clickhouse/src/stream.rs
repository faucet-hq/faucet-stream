//! The ClickHouse [`Source`] implementation — HTTP client, query execution,
//! streaming typed decode, and incremental-replication bookkeeping.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Mutex;

use async_trait::async_trait;
use faucet_common_clickhouse::{apply_auth, query_params, quote_ident, sql_literal};
use faucet_core::check::{CheckContext, CheckReport, Probe};
use faucet_core::replication::cursor::{CursorBookmark, CursorTracker};
use faucet_core::util::sql_scan::{Lex, replace_code_token, terminate_for_subquery};
use faucet_core::util::{DEFAULT_ERROR_BODY_MAX_LEN, check_http_response};
use faucet_core::{FaucetError, Source, Stream, StreamPage};
use futures::StreamExt;
use serde_json::Value;

use crate::config::{BOOKMARK_TOKEN, ClickHouseReplication, ClickHouseSourceConfig};

/// ClickHouse query source (HTTP interface, typed compact JSON rows).
pub struct ClickHouseSource {
    config: ClickHouseSourceConfig,
    client: faucet_core::http::Client,
    /// Backend-call context (#880) every request runs through.
    calls: faucet_core::CallSlot,
    /// Resolved once in [`ClickHouseSource::new`] so the hot path never re-parses.
    base_url: String,
    /// Bookmark loaded via [`Source::apply_start_bookmark`]; overrides the
    /// configured `initial_value` for incremental runs.
    start_bookmark: Mutex<Option<CursorBookmark>>,
}

/// Incremental-replication context resolved for one run.
#[derive(Debug, Clone, PartialEq)]
struct IncrementalCtx {
    column: String,
    start: CursorBookmark,
}

impl IncrementalCtx {
    fn tracker(&self) -> CursorTracker {
        CursorTracker::new(self.column.clone(), self.start.clone())
    }
}

/// `query` filtered to `column >= <bookmark>` and ordered by the cursor;
/// full replication passes through unchanged. Built after the template's
/// tokens are substituted, so the literal is never re-scanned.
///
/// With `typed`, a bookmark in the RFC 3339 form this source emits for
/// `DateTime` / `DateTime64` columns is parsed server-side
/// (`parseDateTime64BestEffort`): ClickHouse refuses to compare those columns
/// with a `T…Z` string literal. A `String` column holding such text refuses
/// the parsed value instead, so the read is retried untyped
/// ([`is_type_mismatch`]).
#[cfg(test)]
fn cursor_wrap(query: String, incr: Option<&IncrementalCtx>, typed: bool) -> String {
    cursor_wrap_with(query, incr, typed, None)
}

/// [`cursor_wrap`], comparing with `literal` instead of the bookmark when
/// given (the single-precision bound of [`float_bound_literal`]).
fn cursor_wrap_with(
    query: String,
    incr: Option<&IncrementalCtx>,
    typed: bool,
    literal: Option<&str>,
) -> String {
    let Some(ctx) = incr else {
        return query;
    };
    let c = quote_ident(&ctx.column);
    let inner = terminate_for_subquery(&query, Lex::ClickHouse);
    if let Some(lit) = literal {
        return format!("SELECT * FROM ({inner}) AS q WHERE q.{c} >= {lit} ORDER BY q.{c}");
    }
    let lit = sql_literal(&ctx.start.value);
    let bound = if typed && is_instant(&ctx.start.value) {
        format!("parseDateTime64BestEffort({lit}, 9)")
    } else {
        lit
    };
    format!("SELECT * FROM ({inner}) AS q WHERE q.{c} >= {bound} ORDER BY q.{c}")
}

/// Whether `v` is an RFC 3339 instant (`YYYY-MM-DDTHH:MM:SS[.f](Z|±HH:MM)`).
fn is_instant(v: &Value) -> bool {
    let Value::String(s) = v else {
        return false;
    };
    let b = s.as_bytes();
    let digits = |r: std::ops::Range<usize>| b[r].iter().all(u8::is_ascii_digit);
    b.len() >= 20
        && digits(0..4)
        && b[4] == b'-'
        && digits(5..7)
        && b[7] == b'-'
        && digits(8..10)
        && b[10] == b'T'
        && digits(11..13)
        && b[13] == b':'
        && digits(14..16)
        && b[16] == b':'
        && digits(17..19)
        && (s.ends_with('Z') || matches!(b[b.len().saturating_sub(6)], b'+' | b'-'))
}

/// A ClickHouse `TYPE_MISMATCH` (53) or `NO_COMMON_TYPE` (386) refusal.
fn is_type_mismatch(e: &FaucetError) -> bool {
    matches!(e, FaucetError::HttpStatus { status: 400, body, .. }
        if body.contains("Code: 53.") || body.contains("Code: 386."))
}

/// A ClickHouse expression for `bound` that the server reads bit-exact.
fn float_bound_literal(bound: f64) -> String {
    format!("reinterpretAsFloat64(toUInt64({}))", bound.to_bits())
}

/// `ty` without its `Nullable(…)` / `LowCardinality(…)` wrappers.
fn base_type(ty: &str) -> &str {
    let mut t = ty.trim();
    loop {
        let inner = ["Nullable(", "LowCardinality("]
            .iter()
            .find_map(|w| t.strip_prefix(w).and_then(|r| r.strip_suffix(')')));
        match inner {
            Some(i) => t = i.trim(),
            None => return t,
        }
    }
}

/// Whether the cursor column of a `DESCRIBE` result (`JSONEachRow` lines of
/// `name` and `type`) is `Float32`; a `BFloat16` cursor is refused, and a
/// missing or repeated name is a config error.
fn cursor_is_float32(describe: &str, column: &str) -> Result<bool, FaucetError> {
    let mut found = Vec::new();
    for line in describe.lines().filter(|l| !l.trim().is_empty()) {
        let row: Value = serde_json::from_str(line).map_err(|e| {
            FaucetError::Source(format!("ClickHouse: unreadable DESCRIBE row: {e}"))
        })?;
        if row["name"].as_str() == Some(column) {
            found.push(row["type"].as_str().unwrap_or_default().to_string());
        }
    }
    let [ty] = found.as_slice() else {
        return Err(FaucetError::Config(format!(
            "ClickHouse: incremental replication `column` {column:?} must name exactly one \
             column of the query's output"
        )));
    };
    match base_type(ty) {
        "Float32" => Ok(true),
        "BFloat16" => Err(FaucetError::Config(format!(
            "ClickHouse: the incremental cursor column {column:?} has type {ty}, which \
             faucet cannot compare with a bookmark exactly; cast it to Float32 in the query"
        ))),
        _ => Ok(false),
    }
}

/// One page of a read: rows, or (scalar columnar read) a batch.
enum ReadPage {
    Rows(StreamPage),
    #[cfg(feature = "arrow")]
    Batch(faucet_core::columnar::ColumnarPage),
}

#[cfg(feature = "arrow")]
impl From<faucet_core::columnar::ScalarReadPage> for ReadPage {
    fn from(page: faucet_core::columnar::ScalarReadPage) -> Self {
        match page {
            faucet_core::columnar::ScalarReadPage::Rows(page) => Self::Rows(page),
            faucet_core::columnar::ScalarReadPage::Batch(page) => Self::Batch(page),
        }
    }
}

impl ClickHouseSource {
    /// The literal the cursor compares with instead of the bookmark: for a
    /// `Float32` column and a non-integer bookmark, its single-precision
    /// bound (#1114). Only that case describes `query`.
    async fn cursor_literal(
        &self,
        calls: &faucet_core::CallContext,
        query: &str,
        incr: Option<&IncrementalCtx>,
    ) -> Result<Option<String>, FaucetError> {
        let Some(ctx) = incr else {
            return Ok(None);
        };
        let Some(bound) = faucet_core::fidelity::f32_cursor_bound(&ctx.start.value)? else {
            return Ok(None);
        };
        let inner = terminate_for_subquery(query, Lex::ClickHouse);
        let describe = format!("DESCRIBE TABLE ({inner}) FORMAT JSONEachRow");
        let resp = self
            .client
            .call(calls, "describe", self.request(describe))
            .await?;
        let resp = check_http_response(resp, DEFAULT_ERROR_BODY_MAX_LEN)
            .await
            .map_err(|e| {
                FaucetError::Source(format!(
                    "ClickHouse: could not describe the incremental query to read the type of \
                     cursor column {:?}: {e}",
                    ctx.column
                ))
            })?;
        let body = self.client.text(resp).await?;
        Ok(cursor_is_float32(&body, &ctx.column)?.then(|| float_bound_literal(bound)))
    }

    /// The one read loop behind [`Source::stream_pages`] and
    /// [`Source::stream_scalar_pages`]: `scalar_batches` lets a full read build
    /// scalar Arrow batches (decided from the response header).
    fn read_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        scalar_batches: bool,
    ) -> faucet_core::forward::__forward::Pages<'a, ReadPage> {
        let batch_size = self.config.batch_size;
        let chunk = if batch_size == 0 {
            usize::MAX
        } else {
            batch_size
        };
        let cap = if batch_size == 0 { 1024 } else { batch_size };
        let start = self.current_start();
        let (query, incr) = build_effective_query(&self.config, context, start.as_ref());
        let mut tracker = incr.as_ref().map(IncrementalCtx::tracker);

        Box::pin(async_stream::try_stream! {
            let calls = self.calls.get();
            let literal = self.cursor_literal(&calls, &query, incr.as_ref()).await?;
            let query = match &literal {
                Some(lit) => {
                    build_effective_query_with(&self.config, context, start.as_ref(), Some(lit)).0
                }
                None => query,
            };
            let typed = cursor_wrap_with(query.clone(), incr.as_ref(), true, literal.as_deref());
            let text = cursor_wrap_with(query, incr.as_ref(), false, literal.as_deref());
            let resp = self.client.call(&calls, "query", self.request(typed.clone())).await?;
            let resp = match check_http_response(resp, DEFAULT_ERROR_BODY_MAX_LEN).await {
                Err(e) if typed != text && is_type_mismatch(&e) => {
                    tracing::debug!(error = %e, "ClickHouse: retrying with the bookmark as text");
                    let resp = self.client.call(&calls, "query", self.request(text)).await?;
                    check_http_response(resp, DEFAULT_ERROR_BODY_MAX_LEN).await?
                }
                other => other?,
            };
            let mut body = resp.bytes_stream();
            let reads = calls.clone().with_roundtrip_metering(false);

            let mut buf: Vec<u8> = Vec::new();
            let limit = self.client.max_response_bytes();
            let mut decoder = crate::decode::CompactDecoder::default();
            let mut page: Vec<Value> = Vec::with_capacity(cap);
            let mut total = 0usize;
            // The scalar columnar read (Full only: it keeps no bookmark).
            #[cfg(feature = "arrow")]
            let mut scalar = (scalar_batches && tracker.is_none())
                .then(|| crate::columnar::ScalarState::new(batch_size));
            #[cfg(not(feature = "arrow"))]
            let _ = scalar_batches;

            while let Some(chunk_result) = next_chunk(&reads, &mut body).await? {
                let bytes = chunk_result.map_err(FaucetError::Http)?;
                let complete = append_chunk(&mut buf, &bytes, limit, &self.base_url)?;
                for line in lines_in(&buf[..complete]) {
                    #[cfg(feature = "arrow")]
                    if let Some(state) = scalar.as_mut() {
                        if let Some(ready) = state.line(&mut decoder, line, &calls)? {
                            total += match &ready {
                                faucet_core::columnar::ScalarReadPage::Rows(p) => p.records.len(),
                                faucet_core::columnar::ScalarReadPage::Batch(p) => p.num_rows(),
                            };
                            yield ReadPage::from(ready);
                        }
                        continue;
                    }
                    let Some(value) = decoder.push_line(line)? else { continue };
                    if tracker.as_mut().is_none_or(|t| t.admit(&value)) {
                        page.push(value);
                        if page.len() >= chunk {
                            let ready = std::mem::replace(&mut page, Vec::with_capacity(cap));
                            total += ready.len();
                            let bookmark = tracker.as_ref().map(|t| t.bookmark().to_value());
                            yield ReadPage::Rows(StreamPage { records: ready, bookmark });
                        }
                    }
                }
                buf.drain(..complete);
            }
            // Trailing line without a terminating newline (ClickHouse always
            // newline-terminates, but be robust).
            #[cfg(feature = "arrow")]
            if let Some(state) = scalar.as_mut() {
                if let Some(ready) = state.line(&mut decoder, &buf, &calls)? {
                    total += match &ready {
                                faucet_core::columnar::ScalarReadPage::Rows(p) => p.records.len(),
                                faucet_core::columnar::ScalarReadPage::Batch(p) => p.num_rows(),
                            };
                    yield ReadPage::from(ready);
                }
            } else if let Some(value) = decoder.push_line(&buf)?
                .filter(|v| tracker.as_mut().is_none_or(|t| t.admit(v)))
            {
                page.push(value);
            }
            #[cfg(not(feature = "arrow"))]
            if let Some(value) = decoder.push_line(&buf)?
                .filter(|v| tracker.as_mut().is_none_or(|t| t.admit(v)))
            {
                page.push(value);
            }
            // The header must have arrived: a body cut before it is not an
            // empty result, and must not move an incremental bookmark.
            decoder.finish()?;

            #[cfg(feature = "arrow")]
            let last = match scalar.as_mut() {
                Some(state) => state.finish()?,
                None => None,
            };
            #[cfg(feature = "arrow")]
            if let Some(ready) = last {
                total += match &ready {
                    faucet_core::columnar::ScalarReadPage::Rows(p) => p.records.len(),
                    faucet_core::columnar::ScalarReadPage::Batch(p) => p.num_rows(),
                };
                yield ReadPage::from(ready);
            }
            if !page.is_empty() || tracker.is_some() {
                total += page.len();
                let bookmark = tracker.as_ref().map(|t| t.bookmark().to_value());
                yield ReadPage::Rows(StreamPage { records: page, bookmark });
            }
            if let Some(missing) = tracker.as_ref().map(CursorTracker::missing).filter(|n| *n > 0) {
                tracing::warn!(
                    missing,
                    "ClickHouse incremental read: rows without a cursor value were emitted \
                     without moving the bookmark"
                );
            }

            tracing::info!(rows = total, batch_size, query = %self.config.query, "ClickHouse source stream complete");
        })
    }

    /// Validate the config and build the reusable HTTP client.
    pub fn new(config: ClickHouseSourceConfig) -> Result<Self, FaucetError> {
        config.validate()?;
        let base_url = config.connection.base_url()?;
        let client = faucet_common_clickhouse::http_client(&config.connection)?;
        // A build without `arrow` cannot read columns: say so once instead of
        // silently reading rows (the other SQL sources do the same).
        #[cfg(not(feature = "arrow"))]
        if config.columnar {
            tracing::warn!(
                connector = "clickhouse",
                "columnar: true is ignored: this build has no `arrow` feature, so the read is on rows"
            );
        }
        Ok(Self {
            config,
            client,
            calls: faucet_core::CallSlot::new(faucet_core::CallContext::new().without_timeout()),
            base_url,
            start_bookmark: Mutex::new(None),
        })
    }

    fn current_start(&self) -> Option<CursorBookmark> {
        self.start_bookmark
            .lock()
            .expect("start_bookmark mutex poisoned")
            .clone()
    }

    /// Build the POST request that runs `query` and returns typed compact JSON rows.
    fn request(&self, query: String) -> reqwest::RequestBuilder {
        let mut params = query_params(&self.config.connection.database, crate::decode::SETTINGS);
        if self.config.http_compression {
            params.push(("enable_http_compression".to_string(), "1".to_string()));
        }
        let req = self.client.post(&self.base_url).query(&params).body(query);
        apply_auth(req, &self.config.connection)
    }

    /// Every page of an incremental read, and its last bookmark.
    async fn collect_incremental(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        let mut pages = self.stream_pages(context, 0);
        let mut records = Vec::new();
        let mut bookmark = None;
        while let Some(page) = pages.next().await {
            let page = page?;
            records.extend(page.records);
            bookmark = page.bookmark.or(bookmark);
        }
        Ok((records, bookmark))
    }

    /// Run a full-replication query and collect all decoded rows. Used by the
    /// non-streaming convenience methods.
    async fn collect_all(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        let (query, _) = build_effective_query(&self.config, context, None);

        let resp = self
            .client
            .call(&self.calls.get(), "query", self.request(query))
            .await?;
        let resp = check_http_response(resp, DEFAULT_ERROR_BODY_MAX_LEN).await?;
        let body = self.client.text(resp).await.map_err(|e| match e {
            FaucetError::Custom(_) => e,
            e => FaucetError::Source(format!("ClickHouse: reading response failed: {e}")),
        })?;
        crate::decode::CompactDecoder::decode_all(&body)
    }
}

/// The next chunk of a streamed response body, read through `calls` so the
/// run's cancel token and deadline end a stalled read.
async fn next_chunk<S>(
    calls: &faucet_core::CallContext,
    body: &mut S,
) -> Result<Option<S::Item>, FaucetError>
where
    S: futures::Stream + Unpin,
{
    let read = body.next();
    calls.call_once("read", async { Ok(read.await) }).await
}

/// The user-facing incremental-cursor token, normalised into a `{key}`
/// placeholder so the bookmark and the parent-context values are substituted by
/// the *same* single pass. Substituting them in two passes let either one's
/// output be re-scanned by the other, which is the injection hazard #654 M14
/// describes.
/// Reserved placeholder key that [`BOOKMARK_TOKEN`] is rewritten to. Named (not
/// inlined) because it is a reserved word in the substitution namespace: a
/// parent-context key of the same name is shadowed by the bookmark.
const BOOKMARK_KEY: &str = "__faucet_bookmark";

/// Build the final query string and (for incremental runs) the client-side
/// filter context. Pure (no client) so it is unit-testable.
///
/// Both the parent-context `{key}` tokens and the incremental cursor written as
/// `@bookmark` are rendered as injection-safe SQL literals and substituted in
/// **one** left-to-right pass, so no substituted value is ever re-scanned as a
/// placeholder for another. The `@bookmark` → `{BOOKMARK_KEY}` rewrite happens
/// on the raw, author-controlled query template (never on substituted output),
/// which is why it is safe to do with a plain `replace`.
fn build_effective_query(
    config: &ClickHouseSourceConfig,
    context: &HashMap<String, Value>,
    start_bookmark: Option<&CursorBookmark>,
) -> (String, Option<IncrementalCtx>) {
    build_effective_query_with(config, context, start_bookmark, None)
}

/// [`build_effective_query`], writing `literal` in place of `@bookmark` when
/// given.
fn build_effective_query_with(
    config: &ClickHouseSourceConfig,
    context: &HashMap<String, Value>,
    start_bookmark: Option<&CursorBookmark>,
    literal: Option<&str>,
) -> (String, Option<IncrementalCtx>) {
    let mut template = config.query.clone();
    let mut literals: HashMap<String, Value> = HashMap::new();

    let incremental = match &config.replication {
        ClickHouseReplication::Full => None,
        ClickHouseReplication::Incremental {
            column,
            initial_value,
        } => {
            let start = start_bookmark
                .cloned()
                .unwrap_or_else(|| CursorBookmark::initial(initial_value.clone()));
            // The cursor also applies where the user wrote `@bookmark`; the
            // outer `>=` filter ([`cursor_wrap`]) always applies.
            let (rewritten, found) =
                replace_code_token(&template, BOOKMARK_TOKEN, Lex::ClickHouse, |_| {
                    format!("{{{BOOKMARK_KEY}}}")
                });
            if found > 0 {
                template = rewritten;
                literals.insert(
                    BOOKMARK_KEY.to_owned(),
                    Value::String(literal.map_or_else(|| sql_literal(&start.value), str::to_owned)),
                );
            }
            Some(IncrementalCtx {
                column: column.clone(),
                start,
            })
        }
    };

    if literals.is_empty() && context.is_empty() {
        return (template, incremental);
    }
    (
        substitute_context_sql(&template, context, literals),
        incremental,
    )
}

/// Replace each `{key}` token with the injection-safe SQL literal of the
/// corresponding value, drawn from `context` and then from `reserved` (which
/// wins on a name clash). Tokens with no matching entry are left verbatim.
///
/// Escaping happens **before** substitution and the substituted text is never
/// re-scanned. The previous implementation looped `String::replace` once per
/// context entry over the *running output*, which had two defects (#654 M14):
///
/// - **second-order injection** — a value whose text contained another key's
///   placeholder (`{other}`) was substituted again on a later iteration, so a
///   record field could inject a different context value into the query;
/// - **nondeterminism** — `HashMap` iteration order varies per process, so which
///   re-substitution happened (if any) changed run to run.
///
/// Core's [`substitute_context`](faucet_core::util::substitute_context) is the
/// single left-to-right scanner that cannot re-scan its own output, so the
/// values are pre-rendered to ClickHouse literals and handed to it as strings.
/// That keeps the escaping in one audited place ([`sql_literal`]) and the
/// scanning in another, rather than re-deriving either here.
///
/// ClickHouse's own parameter binding (`{name:Type}` + `param_name=…`) is not
/// used: it requires an explicit ClickHouse type inside the placeholder, so
/// routing `{key}` through it would change the documented token grammar and
/// force us to infer a ClickHouse type per JSON value — a breaking config change
/// carrying its own mis-typing hazards. Escaping via one audited literal encoder
/// closes the injection path without that.
fn substitute_context_sql(
    query: &str,
    context: &HashMap<String, Value>,
    reserved: HashMap<String, Value>,
) -> String {
    let mut literals: HashMap<String, Value> = context
        .iter()
        .map(|(key, value)| (key.clone(), Value::String(sql_literal(value))))
        .collect();
    // Already rendered to literals by the caller; reserved keys shadow context.
    literals.extend(reserved);
    faucet_core::util::substitute_context(query, &literals)
}

/// Drain every complete `\n`-terminated line from `buf`, returning each line's
/// bytes (without the trailing newline). Splitting on the `0x0A` byte is safe
/// for UTF-8 because a newline never appears inside a multi-byte sequence, so a
/// line split across two network chunks is reassembled correctly. Pure and
/// unit-testable.
#[cfg(test)]
fn split_complete_lines(buf: &mut Vec<u8>) -> Vec<Vec<u8>> {
    let mut lines = Vec::new();
    let mut start = 0;
    while let Some(pos) = buf[start..].iter().position(|&b| b == b'\n') {
        lines.push(buf[start..start + pos].to_vec());
        start += pos + 1;
    }
    buf.drain(..start);
    lines
}

/// Append a streamed chunk to `buf` and return how many leading bytes of
/// `buf` are complete `\n`-terminated lines (0 when the chunk completed none).
/// The caller reads them in place with [`lines_in`] and then drains them, so a
/// line is never copied out of the buffer. A partial line longer than `limit`
/// is refused.
fn append_chunk(
    buf: &mut Vec<u8>,
    bytes: &[u8],
    limit: Option<u64>,
    url: &str,
) -> Result<usize, FaucetError> {
    let before = buf.len();
    // Callers drain every complete line, so `buf` holds only the open line
    // and never a newline: it begins at 0. (Scanning the tail for the last
    // newline on every chunk made one huge line quadratic.)
    let open_from = 0;
    buf.extend_from_slice(bytes);
    let complete = bytes
        .iter()
        .rposition(|&b| b == b'\n')
        .map_or(0, |pos| before + pos + 1);
    // A line over the limit is refused whether its newline arrives with it or
    // later: the complete lines this chunk finished are checked too, not only
    // the partial one left over.
    if let Some(limit) = limit
        && buf[open_from..complete.max(open_from)]
            .split(|&b| b == b'\n')
            .any(|line| line.len() as u64 > limit)
    {
        return Err(FaucetError::Custom(Box::new(
            faucet_core::http::ResponseTooLarge {
                url: faucet_core::redact_uri_credentials(url),
                limit,
            },
        )));
    }
    if let Some(limit) = limit
        && (buf.len() - complete) as u64 > limit
    {
        return Err(FaucetError::Custom(Box::new(
            faucet_core::http::ResponseTooLarge {
                url: faucet_core::redact_uri_credentials(url),
                limit,
            },
        )));
    }
    Ok(complete)
}

/// The lines of `complete`, a run of `\n`-terminated lines, without their
/// newlines.
fn lines_in(complete: &[u8]) -> impl Iterator<Item = &[u8]> {
    complete
        .split_last()
        .into_iter()
        .flat_map(|(_, lines)| lines.split(|&b| b == b'\n'))
}

/// The copying form [`append_chunk`] replaced, kept as its reference.
#[cfg(test)]
fn push_chunk(
    buf: &mut Vec<u8>,
    bytes: &[u8],
    limit: Option<u64>,
    url: &str,
) -> Result<Vec<Vec<u8>>, FaucetError> {
    buf.extend_from_slice(bytes);
    let lines = if bytes.contains(&b'\n') {
        split_complete_lines(buf)
    } else {
        Vec::new()
    };
    if let Some(limit) = limit
        && buf.len() as u64 > limit
    {
        return Err(FaucetError::Custom(Box::new(
            faucet_core::http::ResponseTooLarge {
                url: faucet_core::redact_uri_credentials(url),
                limit,
            },
        )));
    }
    Ok(lines)
}

/// Derive a default state-store key from the connection host + a query
/// fingerprint, stable across runs.
fn default_state_key(config: &ClickHouseSourceConfig) -> String {
    let parsed = config
        .connection
        .base_url()
        .ok()
        .and_then(|u| url::Url::parse(&u).ok());
    let host = parsed
        .as_ref()
        .and_then(|u| u.host_str().map(str::to_string))
        .unwrap_or_else(|| "clickhouse".to_string());
    let port = parsed
        .as_ref()
        .and_then(url::Url::port_or_known_default)
        .map_or_else(|| "0".to_string(), |p| p.to_string());
    let sanitize = |s: &str| -> String {
        s.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.') {
                    c
                } else {
                    '_'
                }
            })
            .collect()
    };
    let database = sanitize(&config.connection.database);

    // FNV-1a from core, NOT `DefaultHasher`: this value is part of a
    // **durable** state-store key, and `DefaultHasher`'s output is explicitly
    // not stable across Rust releases. A toolchain bump would silently re-key
    // the bookmark, orphaning it and re-replicating the whole table on the
    // next run with a green exit code.
    let fingerprint = faucet_core::shard::shard_hash(&config.query);
    let host = sanitize(&host);
    format!("clickhouse:{host}:{port}:{database}:{fingerprint:016x}")
}

#[async_trait]
impl Source for ClickHouseSource {
    async fn fetch_with_context(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<Vec<Value>, FaucetError> {
        Ok(self.fetch_with_context_incremental(context).await?.0)
    }

    async fn fetch_with_context_incremental(
        &self,
        context: &HashMap<String, Value>,
    ) -> Result<(Vec<Value>, Option<Value>), FaucetError> {
        if matches!(self.config.replication, ClickHouseReplication::Full) {
            return Ok((self.collect_all(context).await?, None));
        }
        self.collect_incremental(context).await
    }

    /// Stream rows straight off the HTTP response body without buffering the
    /// whole result set: bytes are accumulated, split into complete
    /// response lines, and yielded in [`ClickHouseSourceConfig::batch_size`]
    /// pages. In incremental mode rows arrive in cursor order and every page
    /// carries the bookmark after its last row (the final page carries one
    /// even when empty).
    fn stream_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamPage, FaucetError>> + Send + 'a>> {
        Box::pin(self.read_pages(context, false).map(|page| match page? {
            ReadPage::Rows(page) => Ok(page),
            #[cfg(feature = "arrow")]
            ReadPage::Batch(_) => unreachable!("row read cannot emit scalar batches"),
        }))
    }

    /// `columnar: true` asks for scalar batches; the pipeline says why it does
    /// not take them when it cannot.
    fn scalar_batches_requested(&self) -> bool {
        self.config.columnar
    }

    #[cfg(feature = "arrow")]
    fn stream_scalar_pages<'a>(
        &'a self,
        context: &'a HashMap<String, Value>,
        _batch_size: usize,
    ) -> Option<faucet_core::columnar::ScalarRead<'a>> {
        use faucet_core::columnar::ScalarReadPage;
        use faucet_core::columnar::scalar::{Gate, ScalarGate};

        match ScalarGate::decide(
            self.config.columnar,
            self.config.batch_size,
            !matches!(self.config.replication, ClickHouseReplication::Full),
        ) {
            Gate::Off => None,
            Gate::Rows(reason) => {
                crate::columnar::note_fallback(
                    &self.calls.get(),
                    reason,
                    "the read cannot be scalar batches",
                );
                None
            }
            Gate::Scalar => Some(Box::pin(self.read_pages(context, true).map(|page| {
                page.map(|page| match page {
                    ReadPage::Rows(page) => ScalarReadPage::Rows(page),
                    ReadPage::Batch(page) => ScalarReadPage::Batch(page),
                })
            })) as faucet_core::columnar::ScalarRead<'a>),
        }
    }

    fn capabilities(&self) -> faucet_core::Capabilities {
        faucet_core::Capabilities::of_source(self)
            .to_builder()
            .scalar_columnar(
                cfg!(feature = "arrow")
                    && self.config.columnar
                    && self.config.batch_size != 0
                    && matches!(self.config.replication, ClickHouseReplication::Full),
            )
            .build()
    }

    fn config_schema(&self) -> Value {
        serde_json::to_value(faucet_core::schema_for!(ClickHouseSourceConfig))
            .expect("schema serialization")
    }

    fn connector_name(&self) -> &'static str {
        "clickhouse"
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
            "{}?query={}",
            faucet_core::redact_uri_credentials_identity(&self.base_url),
            self.config.query
        )
    }

    fn state_key(&self) -> Option<String> {
        match &self.config.replication {
            ClickHouseReplication::Full => None,
            ClickHouseReplication::Incremental { .. } => Some(
                self.config
                    .state_key
                    .clone()
                    .unwrap_or_else(|| default_state_key(&self.config)),
            ),
        }
    }

    async fn apply_start_bookmark(&self, bookmark: Value) -> Result<(), FaucetError> {
        let start = CursorBookmark::from_state(bookmark)?;
        *self
            .start_bookmark
            .lock()
            .expect("start_bookmark mutex poisoned") = Some(start);
        Ok(())
    }

    /// Non-mutating preflight probe (`connect`): runs `SELECT 1` over the HTTP
    /// interface.
    async fn check(&self, ctx: &CheckContext) -> Result<CheckReport, FaucetError> {
        let started = std::time::Instant::now();
        let hint = "check url / host / database / credentials / that the server is reachable";
        let req = self.request("SELECT 1".to_string());
        let calls = self.calls.get();
        let probe =
            match tokio::time::timeout(ctx.timeout, self.client.call(&calls, "query", req)).await {
                Ok(Ok(resp)) => match check_http_response(resp, DEFAULT_ERROR_BODY_MAX_LEN).await {
                    Ok(_) => Probe::pass("connect", started.elapsed()),
                    Err(e) => Probe::fail_hint("connect", started.elapsed(), e.to_string(), hint),
                },
                Ok(Err(e)) => Probe::fail_hint("connect", started.elapsed(), e.to_string(), hint),
                Err(_) => Probe::fail_hint("connect", started.elapsed(), "timed out", hint),
            };
        Ok(CheckReport::single(probe))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_float32_bound_is_sent_by_its_bits() {
        assert_eq!(
            float_bound_literal(f64::from(0.7f32)),
            format!(
                "reinterpretAsFloat64(toUInt64({}))",
                f64::from(0.7f32).to_bits()
            )
        );
    }

    #[test]
    fn describe_rows_name_the_cursor_type() {
        let rows = |ty: &str| {
            format!(
                "{{\"name\":\"id\",\"type\":\"UInt32\"}}\n{{\"name\":\"c\",\"type\":\"{ty}\"}}\n"
            )
        };
        for ty in [
            "Float32",
            "Nullable(Float32)",
            "LowCardinality(Nullable(Float32))",
        ] {
            assert!(cursor_is_float32(&rows(ty), "c").unwrap(), "{ty}");
        }
        for ty in ["Float64", "Decimal(10, 2)", "String"] {
            assert!(!cursor_is_float32(&rows(ty), "c").unwrap(), "{ty}");
        }
        let err = cursor_is_float32(&rows("Nullable(BFloat16)"), "c").unwrap_err();
        assert!(matches!(err, FaucetError::Config(_)), "{err}");
        assert!(err.to_string().contains("BFloat16"), "{err}");
        assert!(matches!(
            cursor_is_float32(&rows("Float32"), "C"),
            Err(FaucetError::Config(_))
        ));
        assert!(matches!(
            cursor_is_float32("not json", "c"),
            Err(FaucetError::Source(_))
        ));
    }
    use serde_json::json;

    fn full_cfg() -> ClickHouseSourceConfig {
        ClickHouseSourceConfig::new("http://db.example.com:8123", "SELECT * FROM t")
    }

    #[tokio::test]
    async fn an_oversized_response_body_is_a_typed_error() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_string("x".repeat(4096)))
            .mount(&server)
            .await;
        let mut source =
            ClickHouseSource::new(ClickHouseSourceConfig::new(server.uri(), "SELECT 1")).unwrap();
        source.client = faucet_core::http::Client::builder()
            .max_response_bytes(Some(1024))
            .build()
            .unwrap();
        let err = source.collect_all(&HashMap::new()).await.unwrap_err();
        let FaucetError::Custom(inner) = &err else {
            panic!("{err:?}");
        };
        assert!(
            inner
                .downcast_ref::<faucet_core::http::ResponseTooLarge>()
                .is_some()
        );
    }

    #[tokio::test]
    async fn an_oversized_streamed_row_is_a_typed_error() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(200).set_body_string("x".repeat(4096)))
            .mount(&server)
            .await;
        let mut source =
            ClickHouseSource::new(ClickHouseSourceConfig::new(server.uri(), "SELECT 1")).unwrap();
        source.client = faucet_core::http::Client::builder()
            .max_response_bytes(Some(1024))
            .build()
            .unwrap();
        let context = HashMap::new();
        let mut pages = source.stream_pages(&context, 100);
        let err = loop {
            match pages.next().await {
                Some(Err(e)) => break e,
                Some(Ok(_)) => continue,
                None => panic!("the stream ended without an error"),
            }
        };
        let FaucetError::Custom(inner) = &err else {
            panic!("{err:?}");
        };
        let too_large = inner
            .downcast_ref::<faucet_core::http::ResponseTooLarge>()
            .expect("a ResponseTooLarge");
        assert_eq!(too_large.limit, 1024);
    }

    #[test]
    fn build_full_returns_query_unchanged() {
        let (q, incr) = build_effective_query(&full_cfg(), &HashMap::new(), None);
        assert_eq!(q, "SELECT * FROM t");
        assert!(incr.is_none());
    }

    #[test]
    fn build_incremental_substitutes_bookmark_literal() {
        let cfg = ClickHouseSourceConfig::new(
            "http://h:8123",
            "SELECT * FROM t WHERE updated_at >= @bookmark",
        )
        .incremental("updated_at", json!("1970-01-01"));
        let (q, incr) = build_effective_query(&cfg, &HashMap::new(), None);
        assert_eq!(q, "SELECT * FROM t WHERE updated_at >= '1970-01-01'");
        assert_eq!(
            incr,
            Some(IncrementalCtx {
                column: "updated_at".into(),
                start: CursorBookmark::initial(json!("1970-01-01")),
            })
        );
    }

    #[test]
    fn build_incremental_prefers_stored_bookmark_over_initial() {
        let cfg =
            ClickHouseSourceConfig::new("http://h:8123", "SELECT * FROM t WHERE c >= @bookmark")
                .incremental("c", json!(0));
        let stored = CursorBookmark::initial(json!(500));
        let (q, incr) = build_effective_query(&cfg, &HashMap::new(), Some(&stored));
        assert_eq!(q, "SELECT * FROM t WHERE c >= 500");
        assert_eq!(incr.unwrap().start.value, json!(500));
    }

    #[test]
    fn build_incremental_without_token_still_returns_filter_ctx() {
        let cfg = ClickHouseSourceConfig::new("http://h:8123", "SELECT * FROM t")
            .incremental("c", json!(0));
        let (q, incr) = build_effective_query(&cfg, &HashMap::new(), None);
        assert_eq!(q, "SELECT * FROM t");
        assert!(incr.is_some(), "client-side filter must still run");
    }

    #[test]
    fn context_substitution_uses_injection_safe_literals() {
        let mut ctx = HashMap::new();
        ctx.insert("tenant".to_string(), json!("ac'me"));
        ctx.insert("id".to_string(), json!(7));
        let cfg = ClickHouseSourceConfig::new(
            "http://h:8123",
            "SELECT * FROM t WHERE tenant = {tenant} AND id = {id}",
        );
        let (q, _incr) = build_effective_query(&cfg, &ctx, None);
        assert!(q.contains("tenant = 'ac\\'me'"), "got: {q}");
        assert!(q.contains("id = 7"), "got: {q}");
    }

    #[test]
    fn substituted_value_is_not_re_substituted() {
        // Second-order injection (#654 M14): the value of `a` names another
        // context key. The old per-entry `String::replace` loop re-scanned its
        // own output, so `{b}` inside a's value was substituted on a later
        // iteration and `b`'s value leaked into the query.
        let mut ctx = HashMap::new();
        ctx.insert("a".to_string(), json!("{b}"));
        ctx.insert("b".to_string(), json!("SECRET"));
        let cfg = ClickHouseSourceConfig::new("http://h:8123", "SELECT * FROM t WHERE x = {a}");
        let (q, _incr) = build_effective_query(&cfg, &ctx, None);
        assert_eq!(q, "SELECT * FROM t WHERE x = '{b}'");
        assert!(
            !q.contains("SECRET"),
            "value of `b` was re-substituted into a's output: {q}"
        );
    }

    #[test]
    fn substituted_value_cannot_inject_the_bookmark_token() {
        // The same hazard across the two substitution kinds: a context value
        // containing `@bookmark` must not pick up the cursor literal, which
        // would close the quote it sits inside.
        let mut ctx = HashMap::new();
        ctx.insert("a".to_string(), json!("x@bookmark"));
        let cfg = ClickHouseSourceConfig::new(
            "http://h:8123",
            "SELECT * FROM t WHERE x = {a} AND c >= @bookmark",
        )
        .incremental("c", json!("2024-01-01"));
        let (q, _incr) = build_effective_query(&cfg, &ctx, None);
        assert_eq!(
            q,
            "SELECT * FROM t WHERE x = 'x@bookmark' AND c >= '2024-01-01'"
        );
    }

    #[test]
    fn bookmark_literal_cannot_inject_a_context_placeholder() {
        // And the mirror direction: a bookmark read back from the state store is
        // source-derived, so its text must not be re-scanned for `{key}` either.
        let mut ctx = HashMap::new();
        ctx.insert("a".to_string(), json!("SECRET"));
        let cfg =
            ClickHouseSourceConfig::new("http://h:8123", "SELECT * FROM t WHERE c >= @bookmark")
                .incremental("c", json!(0));
        let stored = CursorBookmark::initial(json!("{a}"));
        let (q, incr) = build_effective_query(&cfg, &ctx, Some(&stored));
        assert_eq!(q, "SELECT * FROM t WHERE c >= '{a}'");
        let q = cursor_wrap(q, incr.as_ref(), true);
        assert!(!q.contains("SECRET"), "bookmark output was re-scanned: {q}");
    }

    #[test]
    fn substitution_is_independent_of_context_insertion_order() {
        // `HashMap` iteration order varies per process, so the old loop could
        // produce different SQL run to run. Build the same context two ways and
        // require identical output.
        let cfg = ClickHouseSourceConfig::new(
            "http://h:8123",
            "SELECT * FROM t WHERE a = {a} AND b = {b} AND c = {c}",
        );
        let entries = [
            ("a", json!("{b}")),
            ("b", json!("{c}")),
            ("c", json!("{a}")),
        ];

        let forward: HashMap<String, Value> = entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        let reverse: HashMap<String, Value> = entries
            .iter()
            .rev()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();

        let (q1, _) = build_effective_query(&cfg, &forward, None);
        let (q2, _) = build_effective_query(&cfg, &reverse, None);
        assert_eq!(q1, q2);
        assert_eq!(
            q1,
            "SELECT * FROM t WHERE a = '{b}' AND b = '{c}' AND c = '{a}'"
        );
    }

    #[test]
    fn a_context_key_cannot_shadow_the_reserved_bookmark_key() {
        // The `@bookmark` token is normalised to a reserved placeholder key; a
        // parent-context entry of that name must not be able to take it over and
        // substitute attacker text where the cursor belongs.
        let mut ctx = HashMap::new();
        ctx.insert(BOOKMARK_KEY.to_string(), json!("HIJACKED"));
        let cfg =
            ClickHouseSourceConfig::new("http://h:8123", "SELECT * FROM t WHERE c >= @bookmark")
                .incremental("c", json!(42));
        let (q, _incr) = build_effective_query(&cfg, &ctx, None);
        assert_eq!(q, "SELECT * FROM t WHERE c >= 42");
        assert!(!q.contains("HIJACKED"), "reserved key was shadowed: {q}");
    }

    #[test]
    fn unmatched_placeholders_are_left_verbatim() {
        let mut ctx = HashMap::new();
        ctx.insert("known".to_string(), json!(1));
        let cfg = ClickHouseSourceConfig::new(
            "http://h:8123",
            "SELECT * FROM t WHERE a = {known} AND b = {unknown}",
        );
        let (q, _incr) = build_effective_query(&cfg, &ctx, None);
        assert_eq!(q, "SELECT * FROM t WHERE a = 1 AND b = {unknown}");
    }

    #[test]
    fn cursor_wrap_survives_a_trailing_comment_and_keeps_bookmark_lookalikes() {
        let ctx = IncrementalCtx {
            column: "c".into(),
            start: CursorBookmark::initial(json!(5)),
        };
        for q in [
            "SELECT 1 -- keep",
            "SELECT 1 # keep",
            "SELECT '-- x' /* y */",
        ] {
            let w = cursor_wrap(q.into(), Some(&ctx), true);
            assert!(w.contains("\n) AS q WHERE"), "{w}");
            assert!(!w.contains("keep") && !w.contains("/* y"), "{w}");
        }
        let cfg = ClickHouseSourceConfig::new(
            "http://h:8123",
            "SELECT '@bookmark', @bookmark_old, @bookmark FROM t WHERE c >= @bookmark",
        );
        let mut cfg = cfg;
        cfg.replication = ClickHouseReplication::Incremental {
            column: "c".into(),
            initial_value: json!(5),
        };
        let (q, _) = build_effective_query(&cfg, &HashMap::new(), None);
        assert_eq!(
            q,
            "SELECT '@bookmark', @bookmark_old, 5 FROM t WHERE c >= 5"
        );
        // a query without the token gets no bookmark literal at all
        cfg.query = "SELECT '@bookmark' FROM t".into();
        let (q, _) = build_effective_query(&cfg, &HashMap::new(), None);
        assert_eq!(q, "SELECT '@bookmark' FROM t");
    }

    #[test]
    fn cursor_wrap_filters_with_ge_and_orders() {
        let ctx = IncrementalCtx {
            column: "up`d".into(),
            start: CursorBookmark::initial(json!("2026-10-20 12:00:00")),
        };
        assert_eq!(
            cursor_wrap("SELECT * FROM t;".into(), Some(&ctx), true),
            "SELECT * FROM (SELECT * FROM t\n) AS q WHERE q.\"up`d\" >= '2026-10-20 12:00:00' \
             ORDER BY q.\"up`d\""
        );
        assert_eq!(cursor_wrap("SELECT 1".into(), None, true), "SELECT 1");
        let at = IncrementalCtx {
            column: "at".into(),
            start: CursorBookmark::initial(json!("2024-01-01T04:30:00Z")),
        };
        assert!(cursor_wrap("SELECT 1".into(), Some(&at), true).ends_with(
            ">= parseDateTime64BestEffort('2024-01-01T04:30:00Z', 9) ORDER BY q.\"at\""
        ));
        assert!(
            cursor_wrap("SELECT 1".into(), Some(&at), false)
                .ends_with(">= '2024-01-01T04:30:00Z' ORDER BY q.\"at\"")
        );
    }

    #[test]
    fn instants_and_type_mismatches_are_recognised() {
        for yes in [
            "2024-01-01T04:30:00Z",
            "2024-01-01T04:30:00.123456Z",
            "2024-01-01T04:30:00+05:30",
        ] {
            assert!(is_instant(&json!(yes)), "{yes}");
        }
        for no in [
            json!("2024-01-01"),
            json!("2024-01-01 04:30:00"),
            json!(5),
            json!("2024-01-01T04:30:00"),
        ] {
            assert!(!is_instant(&no), "{no}");
        }
        let err = |status, body: &str| FaucetError::HttpStatus {
            status,
            url: String::new(),
            body: body.into(),
        };
        assert!(is_type_mismatch(&err(400, "Code: 53. DB::Exception: x")));
        assert!(is_type_mismatch(&err(400, "Code: 386. DB::Exception: x")));
        assert!(!is_type_mismatch(&err(400, "Code: 62. DB::Exception: x")));
        assert!(!is_type_mismatch(&err(500, "Code: 53.")));
        assert!(!is_type_mismatch(&FaucetError::Source("Code: 53.".into())));
    }

    #[test]
    fn tracker_keeps_rows_tied_at_the_bookmark() {
        let mut first = IncrementalCtx {
            column: "c".into(),
            start: CursorBookmark::initial(json!(0)),
        }
        .tracker();
        let a = json!({"id": 1, "c": 10});
        assert!(first.admit(&a));
        let mut second = IncrementalCtx {
            column: "c".into(),
            start: CursorBookmark::from_state(first.bookmark().to_value()).unwrap(),
        }
        .tracker();
        assert!(!second.admit(&a));
        assert!(second.admit(&json!({"id": 2, "c": 10})));
    }

    #[test]
    fn split_complete_lines_drains_full_lines_only() {
        let mut buf = b"{\"a\":1}\n{\"a\":2}\n{\"a\":3".to_vec();
        let lines = split_complete_lines(&mut buf);
        assert_eq!(lines.len(), 2, "the unterminated tail stays buffered");
        assert_eq!(lines[0], b"{\"a\":1}");
        assert_eq!(buf, b"{\"a\":3", "partial line remains in the buffer");
    }

    #[test]
    fn split_complete_lines_reassembles_across_chunks() {
        // A line split across two network chunks is reassembled once the
        // second chunk (carrying the newline) arrives.
        let mut buf = b"{\"a\":".to_vec();
        assert!(split_complete_lines(&mut buf).is_empty());
        buf.extend_from_slice(b"1}\n");
        let lines = split_complete_lines(&mut buf);
        assert_eq!(lines, vec![b"{\"a\":1}".to_vec()]);
    }

    #[test]
    fn append_chunk_yields_the_lines_push_chunk_did() {
        let text = b"{\"a\":1}\n\n{\"b\":\"x\\ny\"}\n\n\n{\"c\":3}\n{\"tail\":";
        for size in 1..=text.len() {
            // (A limit below a complete line's length is not compared: the reference
            // accepted such a line when its newline arrived with it, which is R230.)
            for limit in [None, Some(64)] {
                let (mut old_buf, mut new_buf) = (Vec::new(), Vec::new());
                for chunk in text.chunks(size) {
                    let old = push_chunk(&mut old_buf, chunk, limit, "http://h");
                    let new = append_chunk(&mut new_buf, chunk, limit, "http://h").map(|n| {
                        let lines: Vec<Vec<u8>> =
                            lines_in(&new_buf[..n]).map(<[u8]>::to_vec).collect();
                        new_buf.drain(..n);
                        lines
                    });
                    match (old, new) {
                        (Ok(old), Ok(new)) => assert_eq!(old, new, "size {size}"),
                        (Err(old), Err(new)) => {
                            assert_eq!(old.to_string(), new.to_string());
                            break;
                        }
                        (old, new) => panic!("size {size} {limit:?}: {old:?} vs {new:?}"),
                    }
                    assert_eq!(old_buf, new_buf, "size {size}");
                }
            }
        }
        assert_eq!(lines_in(b"").count(), 0);
        assert_eq!(lines_in(b"\n").collect::<Vec<_>>(), vec![b"" as &[u8]]);
    }

    /// A single line far larger than the chunk size is taken in linear time
    /// and the limit still applies to it.
    #[test]
    fn a_huge_single_line_is_accumulated_and_limited() {
        let line = vec![b'x'; 10 * 1024 * 1024];
        let mut buf = Vec::new();
        for chunk in line.chunks(16 * 1024) {
            assert_eq!(
                append_chunk(&mut buf, chunk, Some(64 * 1024 * 1024), "http://h").unwrap(),
                0
            );
        }
        assert_eq!(buf.len(), line.len());
        let mut capped = Vec::new();
        let err = line
            .chunks(16 * 1024)
            .map(|c| append_chunk(&mut capped, c, Some(1024 * 1024), "http://h"))
            .find_map(Result::err);
        assert!(err.is_some(), "the limit still bounds an open line");
    }

    /// R230: a line over the limit is refused whether its newline arrives with
    /// it or in a later chunk.
    #[test]
    fn an_oversized_line_is_refused_split_or_unsplit() {
        let line = b"{\"a\":123456789}\n";
        let mut unsplit = Vec::new();
        assert!(append_chunk(&mut unsplit, line, Some(8), "http://h").is_err());
        let mut split = Vec::new();
        let first = append_chunk(&mut split, &line[..5], Some(8), "http://h");
        let second = first.and_then(|_| append_chunk(&mut split, &line[5..], Some(8), "http://h"));
        assert!(second.is_err());
        // A line exactly at the limit, and short lines, pass.
        let mut ok = Vec::new();
        assert_eq!(
            append_chunk(&mut ok, b"12345678\nabc\n", Some(8), "http://h").unwrap(),
            13
        );
    }

    #[test]
    fn push_chunk_bounds_only_the_partial_line() {
        let mut buf = Vec::new();
        assert!(
            push_chunk(&mut buf, b"{\"a\":", Some(8), "http://h")
                .unwrap()
                .is_empty()
        );
        let lines = push_chunk(&mut buf, b"1}\n{\"b\":2}\n{", Some(8), "http://h").unwrap();
        assert_eq!(lines, vec![b"{\"a\":1}".to_vec(), b"{\"b\":2}".to_vec()]);
        assert_eq!(buf, b"{");
        assert!(
            push_chunk(&mut buf, b"12345678", None, "http://h")
                .unwrap()
                .is_empty()
        );
        let err = push_chunk(&mut buf, b"9", Some(8), "http://u:p@h").unwrap_err();
        let FaucetError::Custom(inner) = &err else {
            panic!("{err:?}");
        };
        let too_large = inner
            .downcast_ref::<faucet_core::http::ResponseTooLarge>()
            .unwrap();
        assert!(!too_large.url.contains(":p@"), "{}", too_large.url);
    }

    #[test]
    fn state_key_only_for_incremental_and_is_stable() {
        let source = ClickHouseSource::new(full_cfg()).unwrap();
        assert_eq!(source.state_key(), None, "full replication has no bookmark");

        let cfg = ClickHouseSourceConfig::new("http://db.example.com:8123", "SELECT * FROM t")
            .incremental("c", json!(0));
        let source = ClickHouseSource::new(cfg).unwrap();
        let k1 = source.state_key().unwrap();
        let k2 = source.state_key().unwrap();
        assert_eq!(k1, k2);
        assert!(k1.starts_with("clickhouse:db.example.com:"), "got: {k1}");
        faucet_core::state::validate_state_key(&k1).expect("derived key must be valid");
    }

    #[test]
    fn explicit_state_key_overrides_default() {
        let mut cfg = ClickHouseSourceConfig::new("http://h:8123", "SELECT * FROM t")
            .incremental("c", json!(0));
        cfg.state_key = Some("custom-key".into());
        let source = ClickHouseSource::new(cfg).unwrap();
        assert_eq!(source.state_key().as_deref(), Some("custom-key"));
    }

    #[tokio::test]
    async fn apply_start_bookmark_overrides_initial() {
        let cfg =
            ClickHouseSourceConfig::new("http://h:8123", "SELECT * FROM t WHERE c >= @bookmark")
                .incremental("c", json!(0));
        let source = ClickHouseSource::new(cfg).unwrap();
        source.apply_start_bookmark(json!(999)).await.unwrap();
        let (q, incr) = build_effective_query(
            &source.config,
            &HashMap::new(),
            source.current_start().as_ref(),
        );
        assert_eq!(q, "SELECT * FROM t WHERE c >= 999");
        assert_eq!(incr.unwrap().start.value, json!(999));
    }

    #[test]
    fn dataset_uri_has_no_credentials() {
        let source = ClickHouseSource::new(full_cfg()).unwrap();
        assert_eq!(
            source.dataset_uri(),
            "http://db.example.com:8123?query=SELECT * FROM t"
        );
    }

    #[test]
    fn connector_name_is_clickhouse() {
        let source = ClickHouseSource::new(full_cfg()).unwrap();
        assert_eq!(source.connector_name(), "clickhouse");
    }

    #[test]
    fn config_schema_is_object() {
        let source = ClickHouseSource::new(full_cfg()).unwrap();
        assert_eq!(source.config_schema()["type"], "object");
    }

    #[test]
    fn new_rejects_invalid_config() {
        let cfg = ClickHouseSourceConfig::new("http://h:8123", "SELECT 1")
            .with_batch_size(faucet_core::MAX_BATCH_SIZE + 1);
        assert!(ClickHouseSource::new(cfg).is_err());
    }

    #[tokio::test]
    async fn check_fails_against_unreachable_server() {
        // Connection-refused on a closed local port exercises the check() I/O
        // path offline (no external dependency).
        let source = ClickHouseSource::new(ClickHouseSourceConfig::new(
            "http://127.0.0.1:1",
            "SELECT 1",
        ))
        .unwrap();
        let ctx = CheckContext {
            timeout: std::time::Duration::from_secs(2),
        };
        let report = source.check(&ctx).await.unwrap();
        assert!(
            matches!(
                report.probes[0].status,
                faucet_core::check::ProbeStatus::Fail { .. }
            ),
            "unreachable server must fail the connect probe"
        );
    }

    #[test]
    fn default_state_key_is_stable_and_query_scoped() {
        // The key is durable state: it must be a pure function of the config
        // (stable across processes and toolchains — hence core's FNV-1a rather
        // than `DefaultHasher`) and must differ per query so two sources on
        // one host cannot collide on a single bookmark.
        let mk = |q: &str| {
            let mut c = ClickHouseSourceConfig::new("http://ch.example.com:8123", q);
            c.state_key = None;
            default_state_key(&c)
        };
        let a = mk("SELECT * FROM events");
        assert_eq!(a, mk("SELECT * FROM events"), "stable for one query");
        assert_ne!(a, mk("SELECT * FROM orders"), "scoped per query");
        assert!(a.contains("ch.example.com"), "host-scoped: {a}");
    }

    #[test]
    fn default_state_key_names_the_port_and_database_and_offers_no_legacy_key() {
        let mk = |url: &str, db: &str| {
            let mut c = ClickHouseSourceConfig::new(url, "SELECT 1");
            c.connection.database = db.into();
            c.state_key = None;
            default_state_key(&c)
        };
        let base = mk("http://ch:8123", "default");
        assert_eq!(base, mk("http://ch:8123", "default"));
        assert_ne!(base, mk("http://ch:9000", "default"), "port");
        assert_ne!(base, mk("http://ch:8123", "analytics"), "database");
        assert!(base.starts_with("clickhouse:ch:8123:default:"), "{base}");
        faucet_core::state::validate_state_key(&base).unwrap();
        // An orphaned old key re-reads from `initial_value` (duplicates);
        // adopting it could resume a colliding source past rows (loss).
        let src = ClickHouseSource::new(ClickHouseSourceConfig::new("http://ch:8123", "SELECT 1"))
            .unwrap();
        assert!(src.legacy_state_keys().is_empty());
    }
}
