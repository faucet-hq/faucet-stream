//! Pagination strategies for REST APIs.

pub mod cursor;
pub mod link_header;
pub mod next_link_body;
pub mod offset;
pub mod page;

use faucet_core::FaucetError;
use reqwest::header::HeaderMap;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;

fn default_true() -> bool {
    true
}

/// Resolve a next-page link against the URL of the request that returned it
/// (#750). Without a recorded request URL the link is used as given.
fn resolve_against_request(headers: &HeaderMap, link: &str) -> Result<String, FaucetError> {
    match headers
        .get(crate::url_util::REQUEST_URL_HEADER)
        .and_then(|v| v.to_str().ok())
    {
        Some(base) => crate::url_util::resolve_link_str(base, link),
        None => Ok(link.to_owned()),
    }
}

/// Where a [`PaginationStyle::RecordFieldCursor`] keyset value is injected on the
/// next request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "snake_case")]
pub enum RecordCursorTarget {
    /// Inject the cursor as a query parameter (default).
    #[default]
    Query,
    /// Inject the cursor into the JSON request body.
    Body,
}

/// How a [`PaginationStyle::RecordFieldCursor`] aggregates the cursor field over
/// a page.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "snake_case")]
pub enum RecordCursorAgg {
    /// The maximum value seen so far (ascending keyset, the default).
    #[default]
    Max,
    /// The minimum value seen so far (descending keyset).
    Min,
}

/// Supported pagination strategies.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type")]
pub enum PaginationStyle {
    /// No pagination: one request.
    None,
    /// Cursor pagination: a token read from each response is sent as a query
    /// parameter on the next request. Stops when the token is null or absent.
    Cursor {
        /// JSONPath to the next-page token in the response body.
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        next_token_path: String,
        /// Query parameter the token is sent as on the next request.
        param_name: String,
    },
    /// POST-search pagination: the next-page cursor is read from the response
    /// body via `next_token_path` and written **into the request JSON body** at
    /// `body_cursor_field` for the next request (rather than a query param).
    ///
    /// The first request uses `config.body` unchanged; each subsequent request
    /// sets `body[body_cursor_field] = <extracted cursor>`. Pagination stops when
    /// `next_token_path` is null/absent, and a repeated cursor trips the same
    /// loop guard as [`PaginationStyle::Cursor`]. Used by e.g. CRM object
    /// search (`POST /crm/v3/objects/{obj}/search`, `$.paging.next.after` → `after`).
    ///
    /// `body_cursor_field` may also be an RFC 6901 JSON Pointer
    /// (`/variables/after`) for a nested location — e.g. a GraphQL request
    /// sent through the REST source. The pointer must resolve to an existing
    /// value, or to a new key of an existing object (#751).
    CursorInBody {
        /// JSONPath to the next-page cursor in the response body.
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        next_token_path: String,
        /// Request-body key, or JSON Pointer, the cursor is written to.
        body_cursor_field: String,
    },
    /// Follows the `rel="next"` URL of the `Link` response header (RFC 8288).
    /// Stops when the header has no next link.
    LinkHeader,
    /// The full URL of the next page is embedded in the response body.
    /// `next_link_path` is a JSONPath expression pointing to that URL field
    /// (e.g. `"$.next_link"`).  Pagination stops when the field is absent,
    /// null, or an empty string.
    NextLinkInBody {
        /// JSONPath to the next-page URL in the response body.
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        next_link_path: String,
    },
    /// Page-number pagination: a page counter is sent as a query parameter.
    /// Stops on a page with no records.
    PageNumber {
        /// Query parameter the page number is sent as.
        param_name: String,
        /// Number of the first page, usually `0` or `1`.
        start_page: usize,
        /// Page size to request. Sent only when `page_size_param` is also set.
        page_size: Option<usize>,
        /// Query parameter the page size is sent as.
        page_size_param: Option<String>,
    },
    /// Offset/limit pagination in the query string. The offset advances by the
    /// rows of each page; stops at the total, or on an empty page.
    Offset {
        /// Query parameter the offset is sent as.
        offset_param: String,
        /// Query parameter the page limit is sent as.
        limit_param: String,
        /// Rows requested per page.
        limit: usize,
        /// JSONPath to the total row count; pagination stops once the offset
        /// reaches it.
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        total_path: Option<String>,
        /// JSONPath whose matches are counted to advance the offset, instead of
        /// the extracted record count. Required when `records_path` fans out
        /// to nested children or `record_ancestors` is set, where the record
        /// count is not the number of server rows (API-36). An array counts its
        /// elements, an object 1, null or no match 0 (which ends pagination).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        rows_path: Option<String>,
        /// Stop on a page shorter than `limit` (default `false`). Only for
        /// servers that never cap a page below `limit` — a capped page would
        /// end the run with rows unread — but reject an offset past the end
        /// (a `400`/`416` on the extra request) instead of returning an empty
        /// page. A readable `total_path` still wins.
        #[serde(default)]
        stop_when_short: bool,
    },
    /// Offset/limit pagination that writes the offset and limit into the JSON
    /// **request body** (POST-query APIs), rather than the query string
    /// ([`Offset`](Self::Offset)) or a cursor token
    /// ([`CursorInBody`](Self::CursorInBody)). Each request sends
    /// `body[offset_field] = <offset>` and `body[limit_field] = <limit>`; the
    /// offset advances by the page's record count (or by `rows_path`, which
    /// is required when `records_path` fans out to nested children or
    /// `record_ancestors` is set, as for [`Offset`](Self::Offset)). A
    /// zero-record page ends pagination, a readable `total_path` ends it once
    /// the offset reaches the total, and a repeated identical page trips a
    /// loop guard. With `stop_when_short` (default `false`) a page shorter than
    /// `limit` also ends it — only for servers that never cap a page below
    /// `limit`, since a capped page would end the run with rows unread.
    /// Either field may be a JSON Pointer (`/page/offset`) for a nested
    /// location, with the same rules as `CursorInBody.body_cursor_field`.
    OffsetInBody {
        /// Request-body key, or JSON Pointer, the offset is written to.
        offset_field: String,
        /// Request-body key, or JSON Pointer, the page limit is written to.
        limit_field: String,
        /// Rows requested per page.
        limit: usize,
        /// Stop on a page shorter than `limit` (default `false`).
        #[serde(default)]
        stop_when_short: bool,
        /// JSONPath whose matches are counted to advance the offset and detect a
        /// short page, instead of the extracted record count — for report APIs
        /// whose whole response is one record (`$.rows`). An array counts its
        /// elements, an object 1, null or no match 0 (which ends pagination).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        rows_path: Option<String>,
        /// JSONPath to the total row count; pagination stops once the offset
        /// reaches it. A missing or non-numeric total falls back to the
        /// short-page rule.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[schemars(extend("x-faucet-format" = "jsonpath"))]
        total_path: Option<String>,
    },
    /// Keyset pagination by the running max/min of a record field (#554). After
    /// each page the aggregate of `field` over its records is injected into the
    /// next request (as a query param or body field per `into`) at `param`. With
    /// `stop_when_short` (default `true`) a page shorter than `page_size` ends
    /// pagination; a zero-record page always ends it, and a non-advancing cursor
    /// trips a loop guard.
    ///
    /// With the default exclusive bound the server must return rows strictly
    /// past the cursor, so `field` must be unique: rows sharing the boundary
    /// value at a page cut are never read (a warning names it when a page ends
    /// on such a tie). Set `inclusive: true` for a server that returns rows
    /// `>=` the cursor: rows already emitted at the boundary value are dropped
    /// by whole-record fingerprint, so a non-unique field (`updated_at`) reads
    /// every row exactly once.
    RecordFieldCursor {
        /// Record field whose value drives the cursor.
        field: String,
        /// Where the cursor is injected on the next request (default `query`).
        #[serde(default)]
        into: RecordCursorTarget,
        /// Request parameter/body-field name the cursor is written to.
        param: String,
        /// Aggregation over the page (default `max`).
        #[serde(default)]
        agg: RecordCursorAgg,
        /// Stop when a page returns fewer than `page_size` records (default `true`).
        #[serde(default = "default_true")]
        stop_when_short: bool,
        /// Expected page size, used for the short-page stop check.
        page_size: usize,
        /// The server returns rows `>=` the cursor (default `false`: strictly
        /// greater/less). Required for a non-unique cursor field.
        #[serde(default)]
        inclusive: bool,
    },
}

/// Internal state tracked across pages.
#[derive(Debug, Default)]
pub struct PaginationState {
    pub page: usize,
    pub next_token: Option<String>,
    /// The cursor as the JSON value the server sent (or a stored bookmark
    /// held), so a `CursorInBody` request carries it with its original type
    /// (R290). [`Self::next_token`] is its text form.
    #[doc(hidden)]
    pub next_token_value: Option<Value>,
    pub offset: usize,
    pub next_link: Option<String>,
    /// The previous page's token/link, used for loop detection.
    /// If `advance()` produces the same value twice in a row, pagination
    /// is stuck and we stop rather than looping forever.
    #[doc(hidden)]
    pub previous_token: Option<String>,
    /// Fingerprint of the previous page's body, used by `PageNumber` loop
    /// detection: APIs that clamp an out-of-range page to the last page and
    /// re-return it (non-empty) would otherwise loop until `max_pages`.
    #[doc(hidden)]
    pub previous_page_fingerprint: Option<u64>,
    /// Set by [`PaginationStyle::advance`] when the body-fingerprint stagnation
    /// guard fires: the page just handed to `advance` is a duplicate of the
    /// previous one and the caller must **drop** it rather than emit it a second
    /// time (audit #321 L1). Only the content-stagnation guards set it; a normal
    /// last-page stop leaves it `false` so the final page is still emitted.
    #[doc(hidden)]
    pub current_page_is_duplicate: bool,
    /// Running keyset cursor for [`PaginationStyle::RecordFieldCursor`] (#554):
    /// the aggregate (max/min) of the cursor field seen across pages so far.
    /// Injected into the next request; `None` until the first page is processed.
    #[doc(hidden)]
    pub record_field_cursor: Option<Value>,
    /// Fingerprint of the page's extracted records (before any filter), set
    /// by the caller before [`PaginationStyle::advance`]; the content-stagnation
    /// guards compare it instead of the whole body, whose per-response metadata
    /// (request ids, timestamps) would never repeat. Consumed per page.
    #[doc(hidden)]
    pub current_records_fingerprint: Option<u64>,
    /// Every token / next-link this pass has followed. The loop guards stop on
    /// a repeat of **any** earlier value, not just the previous one, so a
    /// server cycling A→B→A cannot paginate forever.
    #[doc(hidden)]
    /// No longer read: cursors are tracked as digests in `seen_digests`. Kept
    /// because retyping or removing a public field is a breaking change.
    pub seen_tokens: std::collections::HashSet<String>,
    /// [`Self::seen_tokens`] as 128-bit digests.
    #[doc(hidden)]
    pub seen_digests: faucet_core::util::TokenSet,
    /// Every page fingerprint the content-stagnation guards have seen this
    /// pass (same reason as [`Self::seen_tokens`]).
    #[doc(hidden)]
    pub seen_page_fingerprints: std::collections::HashSet<u64>,
    /// [`PaginationStyle::RecordFieldCursor`] with `inclusive`: how many copies
    /// of each record (by fingerprint) were already emitted at the current
    /// cursor value, so the next `>=` page drops exactly those.
    #[doc(hidden)]
    pub record_cursor_boundary: std::collections::HashMap<String, usize>,
    /// `allow_repeated_pages`: a page repeating an earlier, non-adjacent page
    /// is paged past instead of failing the pass.
    #[doc(hidden)]
    pub allow_repeated_pages: bool,
    /// Set by [`PaginationStyle::advance`] when a cursor or next link
    /// repeated an earlier, non-adjacent one: the pass went round a loop, so
    /// the pages behind it were never read.
    #[doc(hidden)]
    pub cycle: bool,
}

/// How a next cursor or link relates to the ones this pass followed.
#[derive(Debug, PartialEq, Eq)]
enum TokenSeen {
    New,
    /// The one just used: the server's end-of-feed echo.
    Adjacent,
    /// One followed earlier in the pass: a loop.
    Earlier,
}

/// A cursor or link as `length / FNV` for logs and errors; the text itself
/// can be an opaque credential-like value or carry a key in its query.
pub(crate) fn token_digest(t: &str) -> String {
    format!(
        "{} chars, fnv {:016x}",
        t.chars().count(),
        faucet_core::shard::shard_hash(t)
    )
}

impl PaginationState {
    /// Classify `token` against the cursors and links this pass followed,
    /// recording it as followed. `current_url` is the URL of the request just
    /// made (link styles). An earlier repeat sets [`Self::cycle`].
    fn classify_token(&mut self, token: Option<&String>, current_url: Option<&str>) -> TokenSeen {
        let Some(t) = token else {
            return TokenSeen::New;
        };
        if Some(t) == self.previous_token.as_ref() || Some(t.as_str()) == current_url {
            return TokenSeen::Adjacent;
        }
        match self.seen_digests.insert(t) {
            Ok(true) => return TokenSeen::New,
            Ok(false) => {}
            // Past the cap the pass cannot tell a repeat from a new token, so
            // it fails like a cycle rather than forgetting one.
            Err(e) => tracing::error!("{e}"),
        }
        self.cycle = true;
        TokenSeen::Earlier
    }

    /// Seed the pass with a cursor stored by an earlier run, so a server that
    /// echoes it back ends the pass instead of re-reading its page.
    pub(crate) fn seed_cursor(&mut self, cursor: String) {
        let _ = self.seen_digests.insert(&cursor);
        self.previous_token = Some(cursor.clone());
        self.next_token = Some(cursor);
        self.next_token_value = None;
    }

    /// [`seed_cursor`](Self::seed_cursor) from a stored bookmark value, which
    /// keeps its JSON type: a numeric bookmark resumes as a number in a body.
    pub(crate) fn seed_cursor_value(&mut self, cursor: &Value) {
        self.seed_cursor(value_to_param_string(cursor));
        if matches!(cursor, Value::String(_) | Value::Number(_) | Value::Bool(_)) {
            self.next_token_value = Some(cursor.clone());
        }
    }

    /// Record the URL just fetched (when the transport tagged it), so a next
    /// link pointing back at an earlier page is caught too.
    fn note_request_url(&mut self, headers: &HeaderMap) -> Option<String> {
        let url = headers
            .get(crate::url_util::REQUEST_URL_HEADER)
            .and_then(|v| v.to_str().ok())?
            .to_owned();
        let _ = self.seen_digests.insert(&url);
        Some(url)
    }

    /// Record `fp` as seen.
    ///
    /// A repeat of the page just before it means different things by style.
    /// For `Offset` and `OffsetInBody` (`adjacent_is_error`) it is an error:
    /// the server may ignore the offset, or clamp it to its last page (every
    /// row may already have been read), or two pages carry identical projected
    /// records, and ending green would leave rows possibly unread; with
    /// `allow_repeated_pages` it is paged past (`Ok(false)`, duplicates
    /// accepted). For `PageNumber` it is a clamp-to-last-page echo, a
    /// legitimate end: `Ok(true)` (the caller drops the repeat and stops, and
    /// classifies the pass as truncated), and `allow_repeated_pages` does not
    /// apply to it.
    ///
    /// A repeat of an earlier, non-adjacent page is an error: either the server
    /// is cycling, or two pages legitimately hold identical records, and in
    /// both cases stopping green could leave rows unread. With
    /// `allow_repeated_pages` it is paged past (`Ok(false)`).
    fn page_repeats(
        &mut self,
        fp: u64,
        style: &str,
        adjacent_is_error: bool,
    ) -> Result<bool, FaucetError> {
        if self.previous_page_fingerprint == Some(fp) {
            if !adjacent_is_error {
                return Ok(true);
            }
            if self.allow_repeated_pages {
                return Ok(false);
            }
            return Err(FaucetError::Source(format!(
                "rest: {style} pagination returned a page identical to the previous page; the \
                 server may ignore the offset parameter, or clamp it to its last page (all rows \
                 may already have been read; a `total_path` ends paging without duplicates), or \
                 two pages carry identical projected records (for example parents whose child \
                 array is empty). Rows may be unread. Try a `total_path`, a `rows_path`, or \
                 projecting a unique field first. `allow_repeated_pages: true` (with \
                 `max_pages`) pages past repeats: it accepts duplicate rows, and a clamping \
                 server is read up to `max_pages` times, duplicating its last page"
            )));
        }
        if self.seen_page_fingerprints.insert(fp) || self.allow_repeated_pages {
            return Ok(false);
        }
        Err(FaucetError::Source(format!(
            "rest: {style} pagination returned a page identical to an earlier, non-adjacent \
             page of this pass; the server is cycling pages (or two pages carry identical \
             records), so rows may be unread. Check the paging parameters (an `Offset` \
             `total_path` ends paging on the server's own count); if pages can legitimately \
             repeat, set `allow_repeated_pages: true` together with `max_pages`"
        )))
    }
}

fn warn_repeat(kind: &str, seen: TokenSeen, token: &str) {
    match seen {
        TokenSeen::Earlier => tracing::warn!(
            "pagination loop: {kind} ({}) repeated an earlier one — stopping; pages behind \
             the loop were not read",
            token_digest(token)
        ),
        _ => tracing::warn!(
            "pagination: {kind} ({}) repeated the one just used — stopping",
            token_digest(token)
        ),
    }
}

/// Fingerprint of a page's extracted records for
/// [`PaginationState::current_records_fingerprint`].
pub fn records_fingerprint(records: &[Value]) -> u64 {
    faucet_core::util::records_fingerprint(records)
}

/// The page fingerprint the stagnation guards compare: the records when the
/// caller supplied them, else the body.
fn page_fingerprint(state: &mut PaginationState, body: &Value) -> u64 {
    state
        .current_records_fingerprint
        .take()
        .unwrap_or_else(|| body_fingerprint(body))
}

/// Cheap, stable fingerprint of a response body for content-stagnation
/// loop detection.
fn body_fingerprint(body: &Value) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    body.to_string().hash(&mut h);
    h.finish()
}

/// Render a scalar cursor value for a query parameter: a string verbatim,
/// anything else via its JSON text form (numbers as `123`, bools as `true`).
pub(crate) fn value_to_param_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Keep the max (or min) of two cursor values, ordered like replication
/// bookmarks ([`faucet_core::json_gt`]): numbers and decimal strings
/// numerically (`"59"` > `"9"`), timestamps chronologically, other strings
/// lexicographically.
fn pick_cursor(agg: RecordCursorAgg, current: Value, candidate: Value) -> Value {
    let candidate_wins = match agg {
        RecordCursorAgg::Max => faucet_core::json_gt(&candidate, &current),
        RecordCursorAgg::Min => faucet_core::json_gt(&current, &candidate),
    };
    if candidate_wins { candidate } else { current }
}

impl PaginationStyle {
    /// The style's config name, for messages.
    pub(crate) fn style_name(&self) -> &'static str {
        match self {
            PaginationStyle::None => "None",
            PaginationStyle::Cursor { .. } => "Cursor",
            PaginationStyle::CursorInBody { .. } => "CursorInBody",
            PaginationStyle::LinkHeader => "LinkHeader",
            PaginationStyle::NextLinkInBody { .. } => "NextLinkInBody",
            PaginationStyle::PageNumber { .. } => "PageNumber",
            PaginationStyle::Offset { .. } => "Offset",
            PaginationStyle::OffsetInBody { .. } => "OffsetInBody",
            PaginationStyle::RecordFieldCursor { .. } => "RecordFieldCursor",
        }
    }

    pub fn apply_params(&self, params: &mut HashMap<String, String>, state: &PaginationState) {
        match self {
            PaginationStyle::None => {}
            PaginationStyle::Cursor { param_name, .. } => {
                cursor::apply_params(params, param_name, &state.next_token);
            }
            // The cursor is injected into the request body, not the query string.
            PaginationStyle::CursorInBody { .. } => {}
            PaginationStyle::LinkHeader => {}
            PaginationStyle::NextLinkInBody { .. } => {}
            PaginationStyle::PageNumber {
                param_name,
                start_page,
                page_size,
                page_size_param,
            } => {
                page::apply_params(
                    params,
                    param_name,
                    *start_page,
                    state.page,
                    *page_size,
                    page_size_param.as_deref(),
                );
            }
            PaginationStyle::Offset {
                offset_param,
                limit_param,
                limit,
                ..
            } => {
                offset::apply_params(params, offset_param, limit_param, state.offset, *limit);
            }
            // Offset/limit live in the request body, not the query string.
            PaginationStyle::OffsetInBody { .. } => {}
            // The keyset cursor is a query param only when `into: query`.
            PaginationStyle::RecordFieldCursor {
                into: RecordCursorTarget::Query,
                param,
                ..
            } => {
                if let Some(cursor) = &state.record_field_cursor {
                    params.insert(param.clone(), value_to_param_string(cursor));
                }
            }
            PaginationStyle::RecordFieldCursor { .. } => {}
        }
    }

    /// Advance pagination state based on the response body and headers.
    /// Returns `true` if there is a next page to fetch.
    ///
    /// Includes **loop detection**: if a cursor or next-link value repeats one
    /// already followed this pass (or a page repeats an earlier page's content), pagination stops with a warning instead of
    /// looping forever.
    pub fn advance(
        &self,
        body: &Value,
        headers: &HeaderMap,
        state: &mut PaginationState,
        record_count: usize,
    ) -> Result<bool, FaucetError> {
        match self {
            PaginationStyle::None => Ok(false),
            PaginationStyle::Cursor {
                next_token_path, ..
            } => {
                let has_next = cursor::advance_typed(
                    body,
                    next_token_path,
                    &mut state.next_token,
                    &mut state.next_token_value,
                )?;
                if has_next {
                    let next = state.next_token.clone();
                    let seen = state.classify_token(next.as_ref(), None);
                    if seen != TokenSeen::New {
                        warn_repeat("cursor", seen, next.as_deref().unwrap_or_default());
                        return Ok(false);
                    }
                    state.previous_token = state.next_token.clone();
                }
                Ok(has_next)
            }
            PaginationStyle::CursorInBody {
                next_token_path, ..
            } => {
                // Reuse the cursor extraction + loop guard; the only difference
                // from `Cursor` is where the cursor is applied (body, not param).
                let has_next = cursor::advance_typed(
                    body,
                    next_token_path,
                    &mut state.next_token,
                    &mut state.next_token_value,
                )?;
                if has_next {
                    let next = state.next_token.clone();
                    let seen = state.classify_token(next.as_ref(), None);
                    if seen != TokenSeen::New {
                        warn_repeat("body cursor", seen, next.as_deref().unwrap_or_default());
                        return Ok(false);
                    }
                    state.previous_token = state.next_token.clone();
                }
                Ok(has_next)
            }
            PaginationStyle::LinkHeader => match link_header::extract_next_link(headers) {
                Some(link) => {
                    let link = resolve_against_request(headers, &link)?;
                    let current = state.note_request_url(headers);
                    let seen = state.classify_token(Some(&link), current.as_deref());
                    if seen != TokenSeen::New {
                        warn_repeat("link", seen, &link);
                        state.next_link = None;
                        return Ok(false);
                    }
                    state.previous_token = Some(link.clone());
                    state.next_link = Some(link);
                    Ok(true)
                }
                None => {
                    state.next_link = None;
                    Ok(false)
                }
            },
            PaginationStyle::NextLinkInBody { next_link_path } => {
                let has_next = next_link_body::advance(body, next_link_path, &mut state.next_link)?;
                if has_next {
                    if let Some(raw) = state.next_link.take() {
                        state.next_link =
                            Some(resolve_against_request(headers, &raw).map_err(|e| {
                                FaucetError::Source(format!(
                                    "next-link path '{next_link_path}' returned '{raw}': {e}"
                                ))
                            })?);
                    }
                    let current = state.note_request_url(headers);
                    let next = state.next_link.clone();
                    let seen = state.classify_token(next.as_ref(), current.as_deref());
                    if seen != TokenSeen::New {
                        warn_repeat("next_link", seen, next.as_deref().unwrap_or_default());
                        return Ok(false);
                    }
                    state.previous_token = state.next_link.clone();
                }
                Ok(has_next)
            }
            PaginationStyle::PageNumber { .. } => {
                state.page += 1;
                if record_count == 0 {
                    return Ok(false);
                }
                // Content-stagnation guard: some APIs clamp an out-of-range
                // page to the last page and return it again (non-empty), which
                // would loop until `max_pages` and duplicate records. Stop if
                // this page's body is identical to the previous one (#78/#15).
                let fp = page_fingerprint(state, body);
                if state.page_repeats(fp, "PageNumber", false)? {
                    tracing::warn!(
                        "pagination loop detected: PageNumber returned an identical page — stopping"
                    );
                    // The current page IS the duplicate — signal the caller to
                    // drop it rather than emit it a second time (#321 L1).
                    state.current_page_is_duplicate = true;
                    return Ok(false);
                }
                state.previous_page_fingerprint = Some(fp);
                Ok(true)
            }
            PaginationStyle::Offset {
                limit,
                total_path,
                rows_path,
                stop_when_short,
                ..
            } => {
                let count = match rows_path {
                    Some(rp) => count_rows(body, rp)?,
                    None => record_count,
                };
                let has_next = offset::advance(
                    body,
                    &mut state.offset,
                    count,
                    *limit,
                    total_path.as_deref(),
                )? && !offset::stops_short(
                    *stop_when_short,
                    count,
                    *limit,
                    body,
                    total_path.as_deref(),
                );
                // Content-stagnation guard (#264 F18): a server that ignores
                // the `offset` parameter re-returns the identical first page
                // forever. With `total_path` absent (commonly omitted) the
                // record-count heuristic keeps `has_next` true on every full
                // page, so the run would loop until `max_pages`, duplicating
                // records to the sink. Mirror the PageNumber guard: stop if
                // this page's body is identical to the previous one. A
                // zero-record page has already returned `false` above,
                // so this only fires on a genuinely repeated full page.
                //
                // Scoped to `total_path.is_none()`: when `total_path` is set,
                // `offset::advance` has an authoritative stop condition (offset
                // reaches total), and a paging-metadata body that legitimately
                // repeats (e.g. `{"total": N}` echoed on every page) must not
                // be mistaken for stagnation.
                if has_next && total_path.is_none() {
                    let fp = page_fingerprint(state, body);
                    if state.page_repeats(fp, "Offset", true)? {
                        tracing::warn!(
                            "pagination loop detected: Offset returned an identical page \
                             (server likely ignoring the offset parameter) — stopping"
                        );
                        // Drop this duplicate page rather than emit it (#321 L1).
                        state.current_page_is_duplicate = true;
                        return Ok(false);
                    }
                    state.previous_page_fingerprint = Some(fp);
                }
                Ok(has_next)
            }
            PaginationStyle::OffsetInBody {
                limit,
                stop_when_short,
                rows_path,
                total_path,
                ..
            } => {
                // Mirror `Offset` (record-count driven), but the offset lands in
                // the body via `body_params`. A zero-row page always stops.
                let count = match rows_path {
                    Some(rp) => count_rows(body, rp)?,
                    None => record_count,
                };
                if count == 0 {
                    return Ok(false);
                }
                state.offset += count;
                if let Some(total) = total_path
                    .as_deref()
                    .map(|tp| read_total(body, tp))
                    .transpose()?
                    .flatten()
                {
                    if state.offset >= total {
                        return Ok(false);
                    }
                } else if *stop_when_short && count < *limit {
                    return Ok(false);
                }
                // Content-stagnation guard: a server ignoring the body offset
                // would re-return the identical page forever.
                let fp = page_fingerprint(state, body);
                if state.page_repeats(fp, "OffsetInBody", true)? {
                    tracing::warn!(
                        "pagination loop detected: OffsetInBody returned an identical page \
                         (server likely ignoring the body offset) — stopping"
                    );
                    state.current_page_is_duplicate = true;
                    return Ok(false);
                }
                state.previous_page_fingerprint = Some(fp);
                Ok(true)
            }
            PaginationStyle::RecordFieldCursor {
                page_size,
                stop_when_short,
                ..
            } => {
                // The keyset cursor itself was computed by `update_record_cursor`
                // (called with this page's records before `advance`). Here we only
                // decide whether to continue.
                if record_count == 0 {
                    return Ok(false);
                }
                if *stop_when_short && record_count < *page_size {
                    return Ok(false);
                }
                // Loop guard: if the cursor didn't advance this page, stop rather
                // than re-issue the identical request forever.
                let cursor = state
                    .record_field_cursor
                    .as_ref()
                    .map(value_to_param_string);
                if cursor.is_some() && cursor == state.previous_token {
                    if record_count >= *page_size {
                        return Err(FaucetError::Source(format!(
                            "rest: RecordFieldCursor did not advance past {cursor:?} on a full \
                             page — more than a page of rows share that value, or the feed is \
                             not ordered by the cursor field; stopping here would silently skip \
                             the rest"
                        )));
                    }
                    tracing::warn!(
                        "pagination loop detected: RecordFieldCursor did not advance \
                         (cursor {cursor:?} repeated) — stopping"
                    );
                    return Ok(false);
                }
                state.previous_token = cursor;
                Ok(true)
            }
        }
    }

    /// Compute this page's keyset cursor for [`PaginationStyle::RecordFieldCursor`]
    /// (#554), merging the page aggregate of `field` into `state.record_field_cursor`.
    /// A no-op for every other style. Call this with the page's records *before*
    /// [`advance`](Self::advance).
    pub fn update_record_cursor(&self, records: &[Value], state: &mut PaginationState) {
        if let PaginationStyle::RecordFieldCursor { field, agg, .. } = self {
            let page_agg = records
                .iter()
                .filter_map(|r| r.get(field).cloned())
                .reduce(|a, b| pick_cursor(*agg, a, b));
            if let Some(page_agg) = page_agg {
                state.record_field_cursor = Some(match state.record_field_cursor.take() {
                    Some(prev) => pick_cursor(*agg, prev, page_agg),
                    None => page_agg,
                });
            }
        }
    }

    /// [`PaginationStyle::RecordFieldCursor`] keyset step for one page: drop
    /// the rows an `inclusive` server re-returned at the boundary value, move
    /// the cursor, and remember the rows now emitted at the new boundary.
    /// Returns the records to emit; every other style gets `records` back
    /// unchanged. Call with the page's records *before*
    /// [`advance`](Self::advance) (which still takes the server's row count).
    pub fn keyset_page(&self, mut records: Vec<Value>, state: &mut PaginationState) -> Vec<Value> {
        let PaginationStyle::RecordFieldCursor {
            field,
            inclusive,
            page_size,
            ..
        } = self
        else {
            return records;
        };
        let before = state.record_field_cursor.clone();
        if *inclusive && let Some(boundary) = &before {
            records.retain(|r| {
                if r.get(field) != Some(boundary) {
                    return true;
                }
                let fp = faucet_core::replication::cursor::row_fingerprint(r);
                match state.record_cursor_boundary.get_mut(&fp) {
                    Some(n) if *n > 0 => {
                        *n -= 1;
                        false
                    }
                    _ => true,
                }
            });
        }
        self.update_record_cursor(&records, state);
        let after = state.record_field_cursor.clone();
        let Some(cursor) = after else {
            return records;
        };
        if *inclusive {
            if before.as_ref() != Some(&cursor) {
                state.record_cursor_boundary.clear();
            }
            for r in records.iter().filter(|r| r.get(field) == Some(&cursor)) {
                *state
                    .record_cursor_boundary
                    .entry(faucet_core::replication::cursor::row_fingerprint(r))
                    .or_insert(0) += 1;
            }
        } else if records.len() >= *page_size
            && records
                .iter()
                .filter(|r| r.get(field) == Some(&cursor))
                .count()
                > 1
        {
            tracing::warn!(
                field = %field,
                "rest: RecordFieldCursor page ended on several rows sharing the cursor value; \
                 with an exclusive bound, more rows at that value are never read — use a \
                 unique cursor field or set `inclusive: true` for a server that returns \
                 rows >= the cursor"
            );
        }
        records
    }

    /// The configured `rows_path`, for the styles that have one.
    pub(crate) fn rows_path(&self) -> Option<&str> {
        match self {
            PaginationStyle::Offset { rows_path, .. }
            | PaginationStyle::OffsetInBody { rows_path, .. } => rows_path.as_deref(),
            _ => None,
        }
    }

    /// Whether [`advance`](Self::advance) can compare this page's content
    /// fingerprint (the content-stagnation guards).
    pub(crate) fn reads_page_fingerprint(&self) -> bool {
        match self {
            PaginationStyle::PageNumber { .. } | PaginationStyle::OffsetInBody { .. } => true,
            PaginationStyle::Offset { total_path, .. } => total_path.is_none(),
            _ => false,
        }
    }

    /// Every JSONPath [`advance`](Self::advance) evaluates against the
    /// response body.
    pub(crate) fn body_paths(&self) -> Vec<&str> {
        match self {
            PaginationStyle::Cursor {
                next_token_path, ..
            }
            | PaginationStyle::CursorInBody {
                next_token_path, ..
            } => vec![next_token_path],
            PaginationStyle::NextLinkInBody { next_link_path } => vec![next_link_path],
            PaginationStyle::Offset {
                total_path,
                rows_path,
                ..
            }
            | PaginationStyle::OffsetInBody {
                total_path,
                rows_path,
                ..
            } => total_path
                .iter()
                .chain(rows_path)
                .map(String::as_str)
                .collect(),
            PaginationStyle::None
            | PaginationStyle::LinkHeader
            | PaginationStyle::PageNumber { .. }
            | PaginationStyle::RecordFieldCursor { .. } => Vec::new(),
        }
    }

    /// The JSONPath a cursor style reads its next-page token from
    /// ([`Cursor`](Self::Cursor) / [`CursorInBody`](Self::CursorInBody)); used by
    /// the resumable-cursor bookmark (#547). `None` for every other style.
    pub fn cursor_path(&self) -> Option<&str> {
        match self {
            PaginationStyle::Cursor {
                next_token_path, ..
            }
            | PaginationStyle::CursorInBody {
                next_token_path, ..
            } => Some(next_token_path),
            _ => None,
        }
    }

    /// Request-body fields to inject for body-carrying pagination styles
    /// (`CursorInBody`, `OffsetInBody`, and `RecordFieldCursor` with `into: body`).
    /// Empty for every other style, and for the first page of a cursor style
    /// (nothing extracted yet). Supersedes [`body_cursor`](Self::body_cursor),
    /// which is retained for API compatibility.
    pub fn body_params(&self, state: &PaginationState) -> Vec<(String, Value)> {
        match self {
            PaginationStyle::CursorInBody {
                body_cursor_field, ..
            } => state
                .next_token
                .as_deref()
                .map(|tok| {
                    // The original JSON type, when the typed value still names
                    // the text (R290); otherwise the text.
                    let value = match &state.next_token_value {
                        Some(v) if value_to_param_string(v) == tok => v.clone(),
                        _ => Value::String(tok.to_owned()),
                    };
                    vec![(body_cursor_field.clone(), value)]
                })
                .unwrap_or_default(),
            PaginationStyle::OffsetInBody {
                offset_field,
                limit_field,
                limit,
                ..
            } => vec![
                (offset_field.clone(), Value::from(state.offset as u64)),
                (limit_field.clone(), Value::from(*limit as u64)),
            ],
            PaginationStyle::RecordFieldCursor {
                into: RecordCursorTarget::Body,
                param,
                ..
            } => state
                .record_field_cursor
                .clone()
                .map(|c| vec![(param.clone(), c)])
                .unwrap_or_default(),
            _ => Vec::new(),
        }
    }

    /// For [`PaginationStyle::CursorInBody`], the `(body_cursor_field, cursor)`
    /// to inject into the next request's JSON body — `Some` only once a cursor
    /// has been extracted (i.e. from the second page on). Every other style, and
    /// the first page of `CursorInBody`, returns `None` (the request body is
    /// used unchanged).
    pub fn body_cursor<'a>(&'a self, state: &'a PaginationState) -> Option<(&'a str, &'a str)> {
        match self {
            PaginationStyle::CursorInBody {
                body_cursor_field, ..
            } => state
                .next_token
                .as_deref()
                .map(|tok| (body_cursor_field.as_str(), tok)),
            _ => None,
        }
    }
}

/// Rows matched by `path` in `body`: an array's length, 1 for any other value,
/// 0 for null or no match.
fn count_rows(body: &Value, path: &str) -> Result<usize, FaucetError> {
    use jsonpath_rust::JsonPath;
    let hits = body
        .query(path)
        .map_err(|e| FaucetError::JsonPath(format!("rows_path '{path}': {e}")))?;
    Ok(match hits.as_slice() {
        [] => 0,
        [Value::Array(a)] => a.len(),
        [Value::Null] => 0,
        many => many.iter().filter(|v| !v.is_null()).count(),
    })
}

/// Fingerprint of the rows `rows_path` counts, so a repeated-page check of a
/// style with a `rows_path` compares the upstream page rather than the
/// projected records (parents without children project to nothing).
pub(crate) fn rows_fingerprint(body: &Value, path: &str) -> Result<u64, FaucetError> {
    use jsonpath_rust::JsonPath;
    let hits = body
        .query(path)
        .map_err(|e| FaucetError::JsonPath(format!("rows_path '{path}': {e}")))?;
    // Hash the borrowed hits: the same bytes as fingerprinting a copy.
    Ok(match hits.as_slice() {
        [Value::Array(a)] => faucet_core::util::values_fingerprint(a),
        many => faucet_core::util::values_fingerprint(many.iter().copied()),
    })
}

/// The numeric total at `path`, or `None` (with a warning when non-numeric).
fn read_total(body: &Value, path: &str) -> Result<Option<usize>, FaucetError> {
    use jsonpath_rust::JsonPath;
    let hits = body
        .query(path)
        .map_err(|e| FaucetError::JsonPath(format!("total_path '{path}': {e}")))?;
    let Some(v) = hits.first() else {
        return Ok(None);
    };
    let n = v
        .as_u64()
        .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()));
    if n.is_none() {
        tracing::warn!(
            "total_path '{path}' resolved to non-numeric {v}; using the short-page rule"
        );
    }
    Ok(n.map(|n| n as usize))
}

#[cfg(test)]
mod new_style_tests {
    use super::*;
    use reqwest::header::HeaderMap;
    use serde_json::json;

    fn offset_in_body() -> PaginationStyle {
        PaginationStyle::OffsetInBody {
            offset_field: "offset".into(),
            limit_field: "limit".into(),
            limit: 2,
            stop_when_short: true,
            rows_path: None,
            total_path: None,
        }
    }

    #[test]
    fn every_style_has_a_config_name() {
        for (cfg, name) in [
            (json!({"type": "None"}), "None"),
            (json!({"type": "LinkHeader"}), "LinkHeader"),
            (
                json!({"type": "NextLinkInBody", "next_link_path": "$.next"}),
                "NextLinkInBody",
            ),
            (
                json!({"type": "PageNumber", "param_name": "page", "start_page": 1}),
                "PageNumber",
            ),
            (
                json!({"type": "Offset", "offset_param": "o", "limit_param": "l", "limit": 2}),
                "Offset",
            ),
            (
                json!({"type": "CursorInBody", "next_token_path": "$.n", "body_cursor_field": "c"}),
                "CursorInBody",
            ),
        ] {
            let style: PaginationStyle = serde_json::from_value(cfg).unwrap();
            assert_eq!(style.style_name(), name);
        }
        assert_eq!(offset_in_body().style_name(), "OffsetInBody");
    }

    #[test]
    fn an_absent_token_never_repeats() {
        let mut state = PaginationState::default();
        assert_eq!(state.classify_token(None, None), TokenSeen::New);
        assert_eq!(state.classify_token(None, None), TokenSeen::New);
        let t = "a".to_string();
        assert_eq!(state.classify_token(Some(&t), None), TokenSeen::New);
        assert_eq!(state.classify_token(Some(&t), None), TokenSeen::Earlier);
        assert!(state.cycle);
    }

    #[test]
    fn a_repeat_of_the_token_just_used_is_adjacent_and_an_older_one_a_cycle() {
        let (a, b) = ("a".to_string(), "b".to_string());
        let mut state = PaginationState::default();
        assert_eq!(state.classify_token(Some(&a), None), TokenSeen::New);
        state.previous_token = Some(a.clone());
        assert_eq!(state.classify_token(Some(&a), None), TokenSeen::Adjacent);
        assert!(!state.cycle);
        assert_eq!(state.classify_token(Some(&b), None), TokenSeen::New);
        state.previous_token = Some(b.clone());
        assert_eq!(state.classify_token(Some(&a), None), TokenSeen::Earlier);
        assert!(state.cycle);

        let mut link = PaginationState::default();
        assert_eq!(
            link.classify_token(Some(&"u1".to_string()), Some("u1")),
            TokenSeen::Adjacent
        );
        let mut seeded = PaginationState::default();
        seeded.seed_cursor("s".into());
        assert_eq!(seeded.next_token.as_deref(), Some("s"));
        assert_eq!(
            seeded.classify_token(Some(&"s".to_string()), None),
            TokenSeen::Adjacent
        );
        assert!(token_digest("secret").starts_with("6 chars, fnv "));
    }

    #[test]
    fn keyset_page_without_the_cursor_field_keeps_the_page_and_cursor() {
        let style = PaginationStyle::RecordFieldCursor {
            field: "updated_at".into(),
            into: RecordCursorTarget::default(),
            param: "since".into(),
            agg: RecordCursorAgg::default(),
            stop_when_short: true,
            page_size: 2,
            inclusive: true,
        };
        let mut state = PaginationState::default();
        let page = vec![json!({"id": 1}), json!({"id": 2})];
        assert_eq!(style.keyset_page(page.clone(), &mut state), page);
        assert_eq!(state.record_field_cursor, None);
    }

    #[test]
    fn offset_in_body_writes_offset_and_limit_and_advances() {
        let style = offset_in_body();
        let mut state = PaginationState::default();

        // Page 1: offset 0, limit 2.
        let bp = style.body_params(&state);
        assert_eq!(
            bp,
            vec![("offset".into(), json!(0)), ("limit".into(), json!(2))]
        );
        // apply_params must NOT touch the query string.
        let mut params = HashMap::new();
        style.apply_params(&mut params, &state);
        assert!(params.is_empty());

        // A full page → advance, offset += 2.
        let body = json!([{"id": 1}, {"id": 2}]);
        assert!(
            style
                .advance(&body, &HeaderMap::new(), &mut state, 2)
                .unwrap()
        );
        assert_eq!(state.offset, 2);
        let bp = style.body_params(&state);
        assert_eq!(bp[0], ("offset".into(), json!(2)));

        // A short page ends pagination.
        let body2 = json!([{"id": 3}]);
        assert!(
            !style
                .advance(&body2, &HeaderMap::new(), &mut state, 1)
                .unwrap()
        );
        assert_eq!(state.offset, 3);
    }

    #[test]
    fn offset_in_body_zero_records_stops() {
        let style = offset_in_body();
        let mut state = PaginationState::default();
        assert!(
            !style
                .advance(&json!([]), &HeaderMap::new(), &mut state, 0)
                .unwrap()
        );
    }

    #[test]
    fn offset_in_body_stagnation_guard_stops_when_short_disabled() {
        let style = PaginationStyle::OffsetInBody {
            offset_field: "o".into(),
            limit_field: "l".into(),
            limit: 2,
            stop_when_short: false,
            rows_path: None,
            total_path: None,
        };
        let mut state = PaginationState::default();
        let body = json!([{"id": 1}, {"id": 2}]);
        // First full page → continue.
        assert!(
            style
                .advance(&body, &HeaderMap::new(), &mut state, 2)
                .unwrap()
        );
        // Identical page again (server ignored offset) → an error: stopping
        // green would leave rows possibly unread (#1168 R284).
        let err = style
            .advance(&body, &HeaderMap::new(), &mut state, 2)
            .unwrap_err()
            .to_string();
        assert!(err.contains("identical to the previous page"), "{err}");
        assert!(!state.current_page_is_duplicate);
        // `allow_repeated_pages` pages past it instead.
        let mut allowed = PaginationState {
            allow_repeated_pages: true,
            ..Default::default()
        };
        assert!(
            style
                .advance(&body, &HeaderMap::new(), &mut allowed, 2)
                .unwrap()
        );
        assert!(
            style
                .advance(&body, &HeaderMap::new(), &mut allowed, 2)
                .unwrap()
        );
    }

    #[test]
    fn rows_path_counts_and_total_path_stops() {
        let style = PaginationStyle::OffsetInBody {
            offset_field: "o".into(),
            limit_field: "l".into(),
            limit: 2,
            stop_when_short: true,
            rows_path: Some("$.rows".into()),
            total_path: Some("$.total".into()),
        };
        let h = HeaderMap::new();
        let mut state = PaginationState::default();
        let body = json!({"rows": [1, 2], "total": "5"});
        assert!(style.advance(&body, &h, &mut state, 1).unwrap());
        assert_eq!(state.offset, 2);
        // A short page below the total continues: the total is authoritative.
        let body = json!({"rows": [3], "total": 5});
        assert!(style.advance(&body, &h, &mut state, 1).unwrap());
        let body = json!({"rows": [4, 5], "total": 5});
        assert!(!style.advance(&body, &h, &mut state, 1).unwrap());
        assert_eq!(state.offset, 5);
        // A non-numeric total falls back to the short-page rule.
        let mut state = PaginationState::default();
        let body = json!({"rows": [1], "total": "many"});
        assert!(!style.advance(&body, &h, &mut state, 1).unwrap());
        // Missing rows end pagination.
        let mut state = PaginationState::default();
        assert!(!style.advance(&json!({}), &h, &mut state, 1).unwrap());
    }

    #[test]
    fn count_rows_shapes() {
        assert_eq!(count_rows(&json!({"r": [1, 2, 3]}), "$.r").unwrap(), 3);
        assert_eq!(count_rows(&json!({"r": {"a": 1}}), "$.r").unwrap(), 1);
        assert_eq!(count_rows(&json!({"r": null}), "$.r").unwrap(), 0);
        assert_eq!(count_rows(&json!({}), "$.r").unwrap(), 0);
        assert_eq!(
            count_rows(&json!({"r": [1, null, 2]}), "$.r[*]").unwrap(),
            2
        );
        assert!(count_rows(&json!({}), "$[").is_err());
        assert_eq!(read_total(&json!({}), "$.t").unwrap(), None);
        assert!(read_total(&json!({}), "$[").is_err());
    }

    #[test]
    fn rows_fingerprint_follows_the_rows_not_their_place_in_the_body() {
        let a = json!({"x": {"r": [{"id": 1}, {"id": 2}]}, "meta": 1});
        let b = json!({"y": {"r": [{"id": 1}, {"id": 2}]}, "meta": 2});
        assert_eq!(
            rows_fingerprint(&a, "$.x.r").unwrap(),
            rows_fingerprint(&b, "$.y.r").unwrap()
        );
        // A path matching several single values fingerprints those values.
        let c = json!({"r": [{"id": 1}, {"id": 2}]});
        assert_eq!(
            rows_fingerprint(&c, "$.r").unwrap(),
            rows_fingerprint(&c, "$.r[*]").unwrap()
        );
        assert_ne!(
            rows_fingerprint(&a, "$.x.r").unwrap(),
            rows_fingerprint(&json!({"x": {"r": [{"id": 9}]}}), "$.x.r").unwrap()
        );
        assert!(rows_fingerprint(&a, "$[").is_err());
    }

    fn keyset(into: RecordCursorTarget) -> PaginationStyle {
        PaginationStyle::RecordFieldCursor {
            field: "JournalNumber".into(),
            into,
            param: "offset".into(),
            agg: RecordCursorAgg::Max,
            stop_when_short: true,
            page_size: 2,
            inclusive: false,
        }
    }

    #[test]
    fn record_field_cursor_computes_max_and_injects_query() {
        let style = keyset(RecordCursorTarget::Query);
        let mut state = PaginationState::default();

        // Page 1: no cursor yet → no query param.
        let mut params = HashMap::new();
        style.apply_params(&mut params, &state);
        assert!(!params.contains_key("offset"));

        let page = vec![json!({"JournalNumber": 10}), json!({"JournalNumber": 25})];
        style.update_record_cursor(&page, &mut state);
        assert_eq!(state.record_field_cursor, Some(json!(25)));

        // Full page → continue.
        assert!(
            style
                .advance(&json!({}), &HeaderMap::new(), &mut state, 2)
                .unwrap()
        );
        // Next request carries the max as the offset param.
        let mut params = HashMap::new();
        style.apply_params(&mut params, &state);
        assert_eq!(params.get("offset").unwrap(), "25");

        // A later lower page does not move a `max` cursor backwards.
        let page2 = vec![json!({"JournalNumber": 5})];
        style.update_record_cursor(&page2, &mut state);
        assert_eq!(state.record_field_cursor, Some(json!(25)));
    }

    #[test]
    fn record_field_cursor_into_body() {
        let style = keyset(RecordCursorTarget::Body);
        let mut state = PaginationState::default();
        assert!(style.body_params(&state).is_empty());
        style.update_record_cursor(&[json!({"JournalNumber": 7})], &mut state);
        assert_eq!(style.body_params(&state), vec![("offset".into(), json!(7))]);
        // apply_params does not inject into the query for `into: body`.
        let mut params = HashMap::new();
        style.apply_params(&mut params, &state);
        assert!(params.is_empty());
    }

    #[test]
    fn record_field_cursor_stops_on_short_page_and_non_advance() {
        // Short page ends pagination.
        let style = keyset(RecordCursorTarget::Query);
        let mut state = PaginationState::default();
        style.update_record_cursor(&[json!({"JournalNumber": 3})], &mut state);
        assert!(
            !style
                .advance(&json!({}), &HeaderMap::new(), &mut state, 1)
                .unwrap()
        );

        // A full page that leaves the cursor in place cannot be finished by
        // keyset paging: it fails instead of silently dropping the rest.
        let mut state = PaginationState::default();
        let page = vec![json!({"JournalNumber": 9}), json!({"JournalNumber": 9})];
        style.update_record_cursor(&page, &mut state);
        assert!(
            style
                .advance(&json!({}), &HeaderMap::new(), &mut state, 2)
                .unwrap()
        );
        style.update_record_cursor(&page, &mut state);
        let err = style
            .advance(&json!({}), &HeaderMap::new(), &mut state, 2)
            .unwrap_err();
        assert!(err.to_string().contains("did not advance"), "{err}");

        // A short repeated page (with `stop_when_short: false`) is the feed's
        // end, so the loop guard stops quietly.
        let lenient = PaginationStyle::RecordFieldCursor {
            field: "JournalNumber".into(),
            into: RecordCursorTarget::Query,
            param: "offset".into(),
            agg: RecordCursorAgg::Max,
            stop_when_short: false,
            page_size: 2,
            inclusive: false,
        };
        let mut state = PaginationState::default();
        let short = vec![json!({"JournalNumber": 9})];
        lenient.update_record_cursor(&short, &mut state);
        assert!(
            lenient
                .advance(&json!({}), &HeaderMap::new(), &mut state, 1)
                .unwrap()
        );
        lenient.update_record_cursor(&short, &mut state);
        assert!(
            !lenient
                .advance(&json!({}), &HeaderMap::new(), &mut state, 1)
                .unwrap()
        );
    }

    #[test]
    fn record_field_cursor_min_agg() {
        let style = PaginationStyle::RecordFieldCursor {
            field: "seq".into(),
            into: RecordCursorTarget::Query,
            param: "before".into(),
            agg: RecordCursorAgg::Min,
            stop_when_short: true,
            page_size: 2,
            inclusive: false,
        };
        let mut state = PaginationState::default();
        style.update_record_cursor(&[json!({"seq": 10}), json!({"seq": 4})], &mut state);
        assert_eq!(state.record_field_cursor, Some(json!(4)));
        style.update_record_cursor(&[json!({"seq": 2})], &mut state);
        assert_eq!(state.record_field_cursor, Some(json!(2)));
    }

    fn every_style() -> Vec<PaginationStyle> {
        serde_json::from_value(serde_json::json!([
            { "type": "None" },
            { "type": "LinkHeader" },
            { "type": "Cursor", "next_token_path": "$.meta.next", "param_name": "c" },
            { "type": "CursorInBody", "next_token_path": "$.meta.next",
              "body_cursor_field": "after" },
            { "type": "NextLinkInBody", "next_link_path": "$.meta.link" },
            { "type": "PageNumber", "param_name": "p", "start_page": 1,
              "page_size": null, "page_size_param": null },
            { "type": "Offset", "offset_param": "o", "limit_param": "l", "limit": 2,
              "total_path": null },
            { "type": "Offset", "offset_param": "o", "limit_param": "l", "limit": 2,
              "total_path": "$.meta.total", "rows_path": "$.rows" },
            { "type": "OffsetInBody", "offset_field": "o", "limit_field": "l", "limit": 2 },
            { "type": "OffsetInBody", "offset_field": "o", "limit_field": "l", "limit": 2,
              "total_path": "$.meta.total", "rows_path": "$.rows" },
            { "type": "RecordFieldCursor", "field": "id", "param": "after", "page_size": 2 },
        ]))
        .unwrap()
    }

    #[test]
    fn only_the_styles_that_declare_it_consume_the_page_fingerprint() {
        let body = serde_json::json!({
            "data": [{ "id": 1 }, { "id": 2 }],
            "rows": [1, 2],
            "meta": { "next": "c2", "link": "https://api.example.com/p2", "total": 9 }
        });
        for style in every_style() {
            let mut state = PaginationState {
                current_records_fingerprint: Some(7),
                record_field_cursor: Some(serde_json::json!(2)),
                ..PaginationState::default()
            };
            style
                .advance(&body, &HeaderMap::new(), &mut state, 2)
                .unwrap();
            assert_eq!(
                state.current_records_fingerprint.is_none(),
                style.reads_page_fingerprint(),
                "{}",
                style.style_name()
            );
        }
    }

    #[test]
    fn body_paths_lists_every_path_advance_reads() {
        let styles = every_style();
        let got: Vec<Vec<&str>> = styles.iter().map(PaginationStyle::body_paths).collect();
        let want: Vec<Vec<&str>> = vec![
            vec![],
            vec![],
            vec!["$.meta.next"],
            vec!["$.meta.next"],
            vec!["$.meta.link"],
            vec![],
            vec![],
            vec!["$.meta.total", "$.rows"],
            vec![],
            vec!["$.meta.total", "$.rows"],
            vec![],
        ];
        assert_eq!(got, want);
    }

    #[test]
    fn cursor_path_only_for_cursor_styles() {
        assert_eq!(
            PaginationStyle::Cursor {
                next_token_path: "$.n".into(),
                param_name: "c".into(),
            }
            .cursor_path(),
            Some("$.n")
        );
        assert_eq!(
            PaginationStyle::CursorInBody {
                next_token_path: "$.p.next".into(),
                body_cursor_field: "after".into(),
            }
            .cursor_path(),
            Some("$.p.next")
        );
        assert_eq!(offset_in_body().cursor_path(), None);
    }
}
