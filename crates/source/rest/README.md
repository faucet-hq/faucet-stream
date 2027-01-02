# faucet-source-rest

[![Crates.io](https://img.shields.io/crates/v/faucet-source-rest.svg)](https://crates.io/crates/faucet-source-rest)
[![Docs.rs](https://docs.rs/faucet-source-rest/badge.svg)](https://docs.rs/faucet-source-rest)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-source-rest.svg)](https://github.com/faucet-hq/faucet-stream#license)

A declarative, config-driven **REST API source** with pluggable authentication, nine pagination styles, schema inference, and incremental replication. Part of the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem.

This is the flagship faucet-stream source: point it at any JSON-over-HTTP API, describe how to authenticate and paginate, and it streams every record page-by-page into any faucet-stream sink — with retries, `Retry-After` honouring, loop detection, and resumable bookmarks — all from one YAML config and no glue code.

## Feature highlights

- **Nine pagination styles** — `Cursor`, `CursorInBody` (POST-search cursor in the request body), `OffsetInBody` (offset/limit in the request body), `RecordFieldCursor` (keyset — page by the running max/min of a record field), `LinkHeader`, `NextLinkInBody`, `PageNumber`, `Offset`, and `None`, each with its own termination/loop guard so a misbehaving API can't loop forever.
- **Eight auth methods** — `bearer`, `basic`, `api_key` (header), `api_key_query`, `oauth2` (client credentials with token caching), `token_endpoint` (fetch a token from an arbitrary endpoint), `custom` headers, and `none` — plus shared `auth: { ref }` providers via the CLI's top-level `auth:` catalog. A per-request signer such as `oauth1` signs the exact URL sent, after every query parameter (parent-row values, repeated params, query binds, API key, a next-page link's own query) is in place.
- **Mutual TLS** — present a client certificate (PEM pair or PKCS#12) on every request via a `tls:` block (feature `mtls`), for APIs that require client-certificate auth.
- **Memory-bounded streaming** — overrides `Source::stream_pages`, so `Pipeline::run` writes each page to the sink as it arrives; peak memory stays `O(page)` regardless of total record count.
- **Resilient by default** — exponential backoff with jitter (capped at 60 s), `429` `Retry-After` (delta-seconds or HTTP-date) honouring, and a `tolerated_http_errors` allowlist for legitimately-absent resources.
- **Incremental replication** — bookmark by any record field, persist it across runs with a state store, and resume from the last value.
- **Concurrent requests** — fan a single config across many path substitutions (`/orgs/{org_id}/users`) with `requests:` and fetch them concurrently.
- **Schema inference** — sample records to produce a JSON Schema, or supply your own; Singer/Meltano `primary_keys` / `name` metadata is carried through.
- **Client built once** — the `reqwest` client is constructed in `new()` and reused for every request.

## Installation

```bash
# As a library:
cargo add faucet-source-rest
cargo add tokio --features full

# In the CLI (source-rest is a DEFAULT feature — already enabled):
cargo install faucet-cli
```

The umbrella crate enables it by default too:

```bash
cargo add faucet-stream --features source-rest
```

## Quick start

```yaml
# pipeline.yaml — faucet run pipeline.yaml
version: 1
name: github_issues_to_jsonl

pipeline:
  source:
    type: rest
    config:
      base_url: https://api.github.com
      path: /repos/faucet-hq/faucet-stream/issues
      method: GET
      auth:
        type: bearer
        config:
          token: ${env:GITHUB_TOKEN}
      query_params:
        state: open
        per_page: "100"
      pagination:
        type: LinkHeader
  sink:
    type: file
    config:
      path: ./out/issues.jsonl
```

```bash
faucet run pipeline.yaml
```

## Configuration reference

### Core request

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `base_url` | string | `""` | Base URL of the API (trailing slash trimmed). |
| `path` | string | `""` | URL path relative to `base_url`. Supports `{key}` placeholders for partition substitution (e.g. `/orgs/{org_id}/users`). Substituted values are percent-encoded, so `/`, `?` or `#` in a value stays inside its segment; a value of exactly `.` or `..` is refused. A CLI fan-out token embedded in the path (`/users/${parent.id}/orders`) is encoded the same way; a `path` that is exactly one token (`${parent.href}`) takes the parent's value raw, so a relative path a parent returned still works. |
| `method` | string | `GET` | HTTP method for the request. |
| `auth` | `Auth` / `{ ref }` | `none` | Inline `{ type, config }` auth, or a `{ ref: <name> }` pointer to a shared provider. See [Authentication](#authentication). |
| `headers` | map<string,string> | empty | Static HTTP headers sent on **every** request (data pages, async-job requests, and OData `$metadata` probes). Applied *before* auth, so an auth header of the same name wins on a clash. Values honor `${env:}` / `${param.*}` interpolation and pass through the secrets/redaction boundary. An invalid header name/value is rejected at config load. See [Custom request headers](#custom-request-headers). |
| `trusted_hosts` | list<string> | empty | Extra hosts (`files.example.com` on any port, `files.example.com:8443` on that port only, or a `*.example.com` wildcard) allowed to receive this source's credentials when a server-given URL — a next-page link, an async-job URL, or a `discovery.list` next link — points at them, or a redirect leads to them. A link and a redirect follow the same rule, and neither keeps credentials when it changes the scheme (see [Timeouts, cancellation and redirects](#timeouts-cancellation-and-redirects)). Credentials (the `auth` block, a shared provider's placements and an `api_key_query` parameter) otherwise go only to the scheme, host and port of `base_url`; a link to any other origin is fetched without them, and of the static `headers:` only the standard ones a redirect keeps too (`Accept`, `Content-Type`, `User-Agent`, `Traceparent`, …; the full list is `faucet_core::http::CROSS_ORIGIN_SAFE_HEADERS`) are sent (an `X-API-Key`-style header may hold a secret). An `https` base never follows a link to plain `http` (the run fails). |
| `query_params` | map<string,string> | empty | Query parameters added to every request. |
| `query_params_multi` | map<string,list<string>> | empty | Repeated / array-valued query params, rendered as repeated keys — e.g. `{ "group_by[]": ["api_key_id", "model"] }` → `?group_by[]=api_key_id&group_by[]=model`. Applied alongside `query_params`. |
| `body` | JSON / null | `null` | JSON request body (sent with `Content-Type: application/json`). |

#### Custom request headers

Set arbitrary static headers on every request via the `headers:` map — useful for
APIs that require a fixed non-auth header (e.g. `Prefer:
transient`, an `Api-Version` header, or a custom
`Accept`/tenant/feature-flag header):

```yaml
source:
  type: rest
  config:
    base_url: https://api.example.com
    path: /v1/records
    headers:
      Prefer: transient
      Accept: application/json
      X-Tenant: ${env:TENANT_ID}      # ${env:} / ${param.*} interpolation
```

Precedence: config headers are applied **first**, then the auth provider's header
placements — so an auth header (e.g. `Authorization`) always wins over a
same-named config header. Header names/values are validated at config load
(invalid → a typed config error, never a mid-run panic), and values pass through
the secrets/redaction boundary like any other config string.

### Pagination

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `pagination` | `PaginationStyle` | `None` | Pagination strategy. See [Pagination](#pagination). |
| `records_path` | string / null | `null` | JSONPath expression to extract the record array from each response body (e.g. `$.data[*]`). When unset, the whole body is treated as the record set. |
| `allow_missing_records_path` | bool | `false` | By default a response in which `records_path` resolves to nothing — the key is absent, not an empty array — fails the run (it is usually an error body served with HTTP 200, or a renamed field) instead of ending pagination green. Set `true` for APIs that omit the records key on an empty result. |
| `drop_key_prefixes` | list | `[]` | Drop per-record keys starting with any of these prefixes — protocol control fields (OData's `@odata.etag`, JSON:API's `links`, HAL's `_links`) are metadata, not data, and are often invalid column names downstream. An `odata:` block implies `@odata.`, so existing OData configs need no change (#654). |
| `max_pages` | int / null | unset | Optional cap on pages fetched per pass, across **all** pagination styles. Unset by default — every style stops on its own end signal and loop guards. A pass the cap cuts short keeps only a `persist_cursor` bookmark; an incremental or windowed pass it cuts short **fails the run** (a record-derived or window bookmark would skip the unread pages, and keeping none would re-read them every run), unless `assume_ordered` is set. |
| `allow_repeated_pages` | bool | `false` | Page past repeated pages instead of failing the run — for feeds whose pages can legitimately repeat. For `Offset` / `OffsetInBody` it covers a page identical to the one just before it (otherwise an error) and one identical to an earlier, non-adjacent page; for `PageNumber`, only the earlier, non-adjacent case. Requires `max_pages` (refused at load time otherwise), which then bounds a server that cycles pages. **Accepts duplicate rows:** a server that clamps the offset to its last page is read up to `max_pages` times, duplicating that page; try `total_path`, `rows_path` or a unique projected field first. Does not apply to a `PageNumber` echo of the previous page, which still ends paging. |
| `assume_ordered` | bool | `false` | The feed returns records in ascending `replication_key` order: an incremental pass `max_pages` cuts short persists the largest key it read and resumes from it next run. With `max_pages` it requires a `replication_bind` (refused at load time otherwise) — only a bookmark the server filters on moves the next run past the pages already read. The bind must compare **inclusively** (`>=`, e.g. `template: "gte|${bookmark}"`): rows sharing the last key read can sit on the first unread page, and a strict `>` filter would skip them for good. The rows re-read at that key arrive again, so pair it with an upsert sink. Ignored for windowed passes. With several `requests:` entries it applies to each entry's own pass, since each entry keeps its own bookmark. |
| `request_delay` | int (seconds) / null | `null` | Delay between consecutive page requests. |

**Body & keyset pagination.** Two styles page without a query param or a response token:

```yaml
# OffsetInBody — POST-query APIs that carry offset/limit in the JSON body.
pagination: { type: OffsetInBody, offset_field: offset, limit_field: limit, limit: 500, stop_when_short: true }
# Report APIs (one record per response): count `rows_path` matches and stop at `total_path`.
pagination: { type: OffsetInBody, offset_field: offset, limit_field: limit, limit: 10000, rows_path: "$.rows", total_path: "$.rowCount" }

# RecordFieldCursor — keyset: page by the running max (or min) of a record field.
pagination: { type: RecordFieldCursor, field: JournalNumber, into: query, param: offset, agg: max, page_size: 100, stop_when_short: true }
```

Both stop on a short page (fewer than `limit`/`page_size` records) and guard against a non-advancing cursor.

`RecordFieldCursor` sends the cursor as an exclusive bound by default, so the
server must return rows strictly past it and `field` must be unique: rows that
share the boundary value at a page cut would never be read (a warning fires when
a full page ends on such a tie). For a non-unique field such as `updated_at`,
use a server filter that returns rows `>=` the cursor and set `inclusive: true`:
the rows already emitted at the boundary value are dropped by whole-record
fingerprint, so every row is read exactly once. A full page whose rows all share
one value still fails the run, since the cursor cannot get past it.

**Resumable cursor (`persist_cursor`).** With `persist_cursor: true`, a `Cursor` / `CursorInBody` stream emits its terminal cursor as the run's `StreamPage` bookmark (persisted via a `state:` store) and, on the next run, seeds that saved cursor into the first request — so an envelope-cursor feed (e.g. a `/transactions/sync` endpoint) resumes incrementally instead of re-pulling from the start. A `state:` block is all it needs: the source then reports a state key and `faucet run` / `schedule` / `serve` resume from the stored cursor. It resumes **one** cursor, so it is refused with more than one `requests:` entry, and with incremental replication (`replication_method: incremental`, `replication_key`, `replication_bind`), which would share its bookmark and filter records by the opaque cursor. Because each run reads only what the cursor names, a resuming `persist_cursor` source is refused with `write_mode: overwrite` (every run would replace the table with the delta) and with `complete_for: { on_missing: delete }` cleanup.

### Multi-array fan-out (`records_multi`) & envelope carry (`record_ancestors`)

```yaml
# records_multi — emit several arrays from ONE response (one pagination advance),
# each stamped with an op marker for a downstream upsert sink's delete_marker.
records_multi:
  - { path: "$.added[*]",    op: upsert }
  - { path: "$.modified[*]", op: upsert }
  - { path: "$.removed[*]",  op: delete }
op_field: _op          # each record gets { _op: "<op>" }; default "_op"

# record_ancestors — lift fields from the enclosing array-element ancestor onto
# each record when records_path selects a NESTED array (e.g. an event feed).
records_path: "$.data[*].data.object"
record_ancestors: { event_id: id, event_created: created }
```

`records_multi` is mutually exclusive with `records_path` / `record_ancestors` and requires a JSON response. Pair it with a sink `write_mode: upsert` + `delete_marker: { field: _op, values: [delete] }` to route inserts/updates and deletes from a single sync response.

### Reliability

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `timeout` | int (seconds) / null | `30` | Per-request HTTP timeout. For a streamed `async_job` result download (JSONL / CSV) it bounds the connect and each idle read instead of the whole body, so a multi-GB export that keeps flowing is never cut off. |
| `max_retries` | int | `3` | Max retries on transient failures. |
| `retry_backoff` | int (seconds) | `1` | Base for exponential backoff. Per-attempt sleep is `retry_backoff × 2^attempt`, **capped at 60 s** and scaled by random jitter in `[0.5, 1.5)` (decorrelated across concurrent retries). On `429`, the server's `Retry-After` (delta-seconds **or** an RFC 7231 HTTP-date) is honoured instead; a stated wait over 3600 s fails the run rather than sleeping. |
| `tolerated_http_errors` | array<int> | `[]` | HTTP status codes treated as an empty page **on the first request only**. Mid-pagination, a tolerated status surfaces as an error instead of silently ending the stream (otherwise a transient failure on page _N_ would drop every later page as a "successful" run). Only safe for genuinely-empty resources. |
| `retry_on_response` | array of matchers | `[]` | Treat a non-2xx response as **throttling** and retry it with backoff — for APIs that signal a rate limit with a 4xx other than 429 plus a code in the body. Each matcher has `status` (list; empty = any non-2xx), `body_path` (JSONPath into the JSON error body) + `values` (numbers and strings compare by text), optional `header` (must be present; compared with `values` when there is no `body_path`), optional `match_success: true` (also match a 2xx, e.g. `x-ratelimit-remaining: 0`; requires `body_path` or `header`), optional `backoff_from` (read the wait from the response: `{type: header, config: {name, unit}}`, `{type: header_json, config: {name, path, unit}}`, `{type: body, config: {path, unit}}` or `{type: cost_bucket, config: {requested, available, restore_rate}}`; `unit` is `seconds`, `ms`, `minutes`, `epoch_s`, `epoch_ms` or `rfc3339`, an absolute instant measured from the response's `Date` header), optional `backoff_secs` (fixed wait), and optional `max_wait_secs` (default 3600; a longer wait — from `backoff_from`, `backoff_secs` or `Retry-After` — fails the run instead of parking it). The wait is `backoff_from`, else `backoff_secs`, else `Retry-After`, else the exponential `retry_backoff`. A match is counted as a rate-limit response (`faucet_source_throttled_total`, `faucet_source_retries_total{class="rate_limited"}`, `faucet_source_throttle_wait_seconds`), is checked before `tolerated_http_errors`, and applies to data pages, `async_job` requests (success-matching only on submit/poll, not streamed results) and discovery requests. A rule that matched past its retry budget ends the read with a **terminal** `Source` error naming the status (never the original retriable status, which would start the generic retry layer over again): a rule with a wait source (`backoff_from`, `backoff_secs` or a `Retry-After` header on the response) gets up to 10 consecutive matches, the budget a plain 429 gets; one that only has the exponential fallback stops after `max_retries`. Each request (page, partition, key range, job call) has its own count, so concurrent requests never share a budget; a 2xx that still matches fails rather than being read as data. A non-JSON body never matches. |

**Throttling is metered (#734):** every `429` counts in `faucet_source_throttled_total`, the time actually slept on it (not the header's value — a cancelled sleep records the partial wait) in `faucet_source_throttle_wait_seconds`, and every retry by class in `faucet_source_retries_total{class}`. The totals land on the run's usage record, so `faucet run` / `faucet usage` print `throttled 312× · waited 41 min`, and a run that spent more than 10 % of its time rate-limited logs a warning. See [source-side throttling](https://faucet-hq.github.io/faucet-stream/cookbook/resilience/#source-side-throttling).

A **`204 No Content`** response — or any `2xx` with an empty/whitespace-only body — is treated as an empty page ("no data"), not a parse error. A non-empty body that isn't valid JSON still fails loudly with `FaucetError::Json`.

### Response format — authenticated CSV / Excel files

By default the REST source parses a **JSON** body and extracts records via `records_path`. Set `response_format` to consume an authenticated **file** endpoint instead — a cloud-drive `…/content` download, a signed export URL, or any authed host serving a CSV/Excel file — reusing all of this source's auth (inline **or** a shared `auth: { ref }` provider), retry, and `${...}` substitution.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `response_format` | `json` \| `csv` \| `excel` \| `jsonl` | `json` | How to parse the body. `csv`/`excel` parse a whole tabular file into records; `jsonl` reads one JSON object per line (streamed line by line on an `async_job` fetch). `excel` requires the crate's `excel` feature. |
| `csv_delimiter` | int (byte) / char | `,` | CSV field delimiter. `response_format: csv` only. |
| `csv_has_headers` | bool | `true` | Whether the first CSV row supplies field names (else `column_0`, `column_1`, …). `csv` only. When several header cells are empty, each is named `column_<i>` by position (as Excel header cells are); a single empty one stays `""`. A header name that still repeats fails the read, since rows are keyed by header and one column would be lost. |
| `csv_null_values` | list of strings | `[]` | CSV fields equal to any listed string decode as JSON `null` rather than a string — on the `Value`, native NDJSON, columnar and streaming decode paths alike. Some bulk-export APIs write a null as an empty field, so set `[""]` for them; list sentinels such as `"NULL"` / `"#N/A"` for other APIs. Headers are never mapped, and a quoted empty field maps like an unquoted one. Applies to `response_format: csv` and to a `parse: { format: csv }` decode step; set anywhere else it is a config error. |
| `excel_sheet` | string / null | first sheet | Worksheet name, or a 0-based index as a string. `excel` only. |
| `excel_header_row` | int | `0` | `0` selects the first row with content. Positive values are 0-based worksheet row numbers, counting leading blank rows. An empty sheet returns no records. `excel` only. |

For CSV response bodies and CSV decode steps, row and native NDJSON reads keep
extra fields as `column_<i>` using their zero-based column index. If a generated
name matches a header, the read fails and reports the line, column, and header
to rename. Arrow reads require rows to fit their fixed column set.

In file mode a **single** response is fetched: `pagination` must be `none` and `records_path` does not apply (both are rejected at load time). CSV values are strings; Excel numbers/booleans/dates are decoded to their JSON types. Enable Excel with `cargo add faucet-source-rest --features excel` (or `cargo install faucet-cli --features source-rest-excel`).

```yaml
source:
  type: rest
  config:
    base_url: https://files.example.com
    path: /v1.0/drive/items/ITEM_ID/content
    pagination: none
    response_format: excel
    excel_sheet: "Sheet1"
    auth: { ref: graph }   # a shared oauth2_refresh provider
```

#### Unified `resilience:` policy

When driven by the CLI, a pipeline-level [`resilience:`](https://faucet-hq.github.io/faucet-stream/cookbook/resilience/) block can inject one shared retry policy into this source. **Legacy fields win when set explicitly:** if you set `max_retries` or `retry_backoff` to anything other than their defaults (`3` / `1`), the per-connector value is used and the injected policy is ignored for that field — an explicit setting is never silently overridden. Otherwise the injected policy applies.

Because the REST source keeps its own `429`/`Retry-After`-aware retry runner, it honors **only** the injected policy's `max_attempts` (→ `max_retries`) and `base` (→ `retry_backoff`). The policy's `retry_on`, `max` (per-sleep cap), and `jitter` fields are **inert on REST** — they are honored on the `xml`/`graphql` sources and on every sink-side write.

### Replication & state

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `replication_method` | `{ type: FullTable \| Incremental }` | `FullTable` | `FullTable` fetches all records; `Incremental` keeps records whose `replication_key` is **at or after** the bookmark. The comparison is inclusive so a row sharing the bookmark's value but written after the previous run read it is not lost; the boundary rows are re-delivered each run (at-least-once — pair with a keyed `write_mode: upsert` sink to absorb them). |
| `replication_key` | string / null | `null` | Field used for incremental bookmarking: a top-level name (`updated_at`), a dot path into nested objects (`fields.updated`, `items.0.date` — a literal top-level field of that exact name wins), or a JSON Pointer (`/fields/updated`) for names containing dots. Not a JSONPath. With `async_job`, it is injected into the submit query verbatim, so use a field name or a dotted relationship path there. |
| `on_missing_key` | `keep \| drop \| fail` | `keep` | A record whose key is missing or `null` is kept (default), dropped, or fails the run. Kept and dropped records are counted in `faucet_source_replication_key_missing_total` and warned about once per run — never dropped silently. |
| `start_replication_value` | JSON / null | `null` | Bookmark value; records where `record[replication_key] <= start_replication_value` are filtered out in `Incremental` mode. |
| `state_key` | string / null | `null` | Stable key used by `Pipeline::with_state_store` to persist this stream's bookmark across runs. See [Resume & state](#resume--state). |

#### Server-side incremental push-down (`replication_bind`)

By default `Incremental` mode filters **client-side** (after download). A
`replication_bind` block instead pushes the stored bookmark **into the request**
so the server returns only new rows (the client-side filter stays on as a safety
net). Requires `replication_method: incremental` + `replication_key`.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `into` | `query \| header \| body \| path` | `query` | Where to place the rendered bookmark. |
| `name` | string | — | Query param / header / top-level body-field / path-placeholder name. Omit it for `into: body` with a `path`. |
| `path` | string / null | `null` | `into: body` only: an RFC 6901 JSON Pointer into the configured `body` (`/filterGroups/0/filters/0/value`) instead of a top-level `name`. Set exactly one of `name` / `path`. The pointer must resolve to an existing scalar (or `null`), or to a new key of an existing object — array elements and intermediate objects are never created, and an unresolvable pointer fails the request naming it. Requires a JSON object `body`; two binds may not write the same pointer. |
| `value_type` | `string \| number` | `string` | JSON type a body bind writes — `number` for an `epoch_ms` / `epoch_s` value an API wants unquoted. |
| `template` | string | `${bookmark}` | Rendered with `${bookmark}` → the formatted value, e.g. `"gte\|${bookmark}"`, `"[${bookmark} TO *]"`. |
| `format` | `raw \| iso8601 \| epoch_s \| epoch_ms \| date` | `raw` | Value formatting (string↔epoch conversion via a parsed instant; a numeric bookmark under `epoch_s` / `epoch_ms` is taken to be in that unit already). |
| `advance_from` | string / null | `null` | JSONPath into the **response** to advance the bookmark from, instead of `max(record[replication_key])`. |
| `encode_path` | bool | `true` | `into: path` only: percent-encode the bookmark text placed in the URL path (`/`, `?`, `#` and spaces cannot change the path; `:` and `+` and an existing `%XX` are kept; `.` and `..` are refused). `false` substitutes it as written. |

```yaml
replication_method: { type: Incremental }
replication_key: updated_at
start_replication_value: "2024-01-01T00:00:00Z"
replication_bind:
  into: query
  name: updated_after
  template: "gte|${bookmark}"
  format: iso8601
```

**Next-page links.** With `LinkHeader` / `NextLinkInBody` pagination the
server's next-page URL is used as given: static `query_params`, query-target
`replication_bind` values and query-target `window` bounds are sent on the first
request only, because the link already carries them (some APIs reject any filter
next to a `page_info` cursor; a duplicated window bound can select the wrong window).
Credentials are still sent on every page — an `ApiKeyQuery` key is appended
unless the link already echoes it, and a flow provider's query placements are
always re-applied. A server that does *not* echo its filter into the link
degrades to over-fetching on page 2+, which the client-side incremental filter
then trims — never to data loss. Header / body / path binds are unaffected.

Relative links are resolved per RFC 3986 against the URL of the request that
returned them: root-relative (`/services/data/v60.0/query/01g…-2000`, a
`nextRecordsUrl` field), path-relative (`page2`), protocol-relative (`//host/p`) and
query-only (`?page=2`) links all work, and the loop guard compares resolved
URLs. A link to a different host is followed (logged at debug) with the same
credentials, since it came from the authenticated API; an unparseable link
fails the run naming the path and the value. `async_job` URLs that already
carry the `base_url` path prefix (`/services/data/v60.0/jobs/…` under
`base_url: https://x/services/data/v60.0`) no longer duplicate it.

A POST-search API whose filter sits deep in the body (a CRM object search) takes
the bookmark through a JSON Pointer. The value is written after any
`${parent.*}` substitution, on the first request and on every paginated one:

```yaml
method: POST
body:
  filterGroups:
    - filters: [{ propertyName: hs_lastmodifieddate, operator: GTE, value: null }]
replication_key: updatedAt
replication_bind:
  into: body
  path: /filterGroups/0/filters/0/value
  format: epoch_ms
  value_type: number
```

A windowed report API (a `runReport` endpoint) can place both bounds the same way:
`lower: { into: body, path: /dateRanges/0/startDate, format: date }` and
`upper: { into: body, path: /dateRanges/0/endDate, format: date }`.

#### Datetime window slicing (`window`)

`replication_bind` pushes a single **lower** bound. Some APIs require **both** a
lower and an upper bound and **cap the span** (analytics / ads / reporting feeds
that reject a range over 30 or 90 days) — against those an unbounded incremental
either errors or silently truncates. A `window` block bounds each request to a
rolling `[start, end)` window between the stored bookmark and `now`, iterating the
windows within one run (each `step` wide) and persisting the window's end as the
bookmark — so a mid-sweep crash resumes from the last completed window. This is
parity with Airbyte's `DatetimeBasedCursor`. Requires `replication_method:
incremental` + `replication_key`, and a start bookmark (from a `state:` store or
`start_replication_value`).

`now` is the **run clock**: `faucet run --clock`, a `faucet schedule` tick's
time, or a `faucet backfill` unit's start, so a replay fetches the windows it
would have fetched then (process start when no clock is set). A clock before the
stored bookmark fetches nothing and keeps the bookmark. The async-job lookback
bound uses the same clock. Library callers pass it with
`Source::set_run_clock` or `RestStream::with_run_clock_rfc3339`.

Each boundary is rendered through a `WindowBind` (same placement/formatting as
`replication_bind`, with the placeholder `${window}`): the `lower` bind renders
the window start, the `upper` bind the window end.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `step` | string | — | Window size: `45s` / `30m` / `6h` / `30d` (absolute UTC; `d` = 24h), or a bare integer (= seconds). |
| `lower` | `WindowBind` | — | Bind rendered with the window **start**. |
| `upper` | `WindowBind` / omitted | — | Bind rendered with the window **end**. Omit it when `lower.template` renders both bounds (`${window.end}`). |
| `granularity` | string / null | `null` | Subtract from each *rendered* upper bound so `[start, end]` is non-overlapping for inclusive-inclusive APIs (Airbyte `cursor_granularity`). The persisted bookmark stays the true half-open boundary. |
| `lookback` | string / null | `null` | Re-scan this much *before* the bookmark on the first window, for late-arriving rows. |
| `max_windows` | integer | `10000` | Safety cap; on overflow the sweep is truncated (logged) and the next run resumes. |

A `WindowBind` has `into` (`query \| header \| body \| path`, default `query`),
`name`, `template` (default `${window}`, e.g. `"[${window} TO *]"`), and `format`
(`raw \| iso8601 \| epoch_s \| epoch_ms \| date`). Like `replication_bind`, a
body window bind may use `path` (a JSON Pointer) instead of `name`, and
`value_type`.

```yaml
replication_method: { type: Incremental }
replication_key: date
start_replication_value: "2024-01-01"
window:
  step: 30d
  lookback: 1d
  lower: { into: query, name: start_date, template: "${window}", format: date }
  upper: { into: query, name: end_date,   template: "${window}", format: date }
```

Some APIs take both bounds in **one** string — an SQL-like report query language
(`segments.date BETWEEN 'a' AND 'b'`), Lucene `date:[a TO b]`, `range=a..b`. Any
bind's template may use `${window.start}` and `${window.end}` (the end is
granularity-adjusted, like `upper`); `${window}` stays "this bind's own
boundary". Omit `upper` and only `lower` is applied — it must then contain
`${window.end}`, or the config is rejected as unbounded above. The rendered
value is the formatted date/instant only and is not escaped for the query
language; the template is the whole statement.

```yaml
window:
  step: 7d
  granularity: 1d
  lower:
    into: body
    path: /query
    format: date
    template: "SELECT campaign.id, metrics.clicks, segments.date FROM campaign WHERE segments.date BETWEEN '${window.start}' AND '${window.end}'"
```

### OData (`odata`)

Speak the OData protocol natively — a single block derives `@odata.nextLink`
paging, the `$.value` envelope, the `$select`/`$filter`/`$expand`/`$orderby`
query options, and the `Prefer: odata.maxpagesize` header. It stays a `rest`
source (no new crate). `faucet discover` reads the service's `$metadata` (EDMX)
and emits one dataset per entity set, with a typed schema.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `version` | `v2 \| v4` | `v4` | Selects the next-link key (`odata.nextLink` vs `@odata.nextLink`). |
| `entity` | string / null | `null` | Entity set → the request path (when `path` is empty). |
| `select` | array<string> | `[]` | `$select` columns. |
| `expand` | array<string> | `[]` | `$expand` related entities (one level). |
| `filter` | string / null | `null` | `$filter` expression (verbatim). |
| `orderby` | string / null | `null` | `$orderby` (verbatim). |
| `page_size` | int / null | `null` | `Prefer: odata.maxpagesize=<n>`. |

```yaml
source:
  type: rest
  config:
    base_url: "https://host/odata/v4"
    odata: { version: v4, entity: Orders, select: [DocEntry, DocDate], page_size: 500 }
```

### Config-driven discovery (`discovery`)

A generic, vendor-neutral discovery recipe: enumerate datasets from a listing
endpoint (or an explicit `objects` list), optionally *describe* each one to
build a typed schema + field list, and *emit* one dataset descriptor per object
— all with plain, templated HTTP calls, so any provider (a CRM's describe API,
a catalog endpoint, a REST admin API) is pure YAML, never a code path.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `list` | object / null | — | Step 1: listing request — `get` (path), `items` (JSONPath to the array), `name` (JSONPath per item), optional `keep_if` predicate and `exclude_name_suffixes`, and `next` (JSONPath to the next page's URL — absolute or relative to `base_url`; pages are followed until it is null/empty or repeats the page just read; a link back to an earlier page fails discovery, since datasets behind the loop were never listed; a bare relative link (`objects?page=3`) resolves against the FINAL URL of the listing page that carried it (after any redirect), a root-relative one keeps the `base_url`-relative rule; without it only the first page is read). Omit when `objects` is supplied directly. |
| `objects` | array<string> **or** string | `[]` | Datasets supplied directly — a list or a comma-separated string, so one run-param can drive it (`objects: "${param.objects}"`). |
| `describe` | object / null | — | Step 2: per-dataset field discovery — `get` (templated path), `fields`/`field_name`/`field_type`/`field_nullable` JSONPaths, a `type_map`, and `skip_types`. Omit when the source returns every column by default. |
| `emit.config` | object | — | Step 3: JSON deep-merged into the dataset's source config (e.g. a query built from `${field_names}`). Every string leaf is templated. |
| `emit.table_id` | string / null | — | Sink `table_id` template (e.g. `"raw_${name_snake}"`). |
| `emit.sink_ref` | string / null | `default` | With `fan_out`, the sink template (under `pipeline.sinks`) each dataset routes to. |
| `fan_out` | bool | `false` | **Run-time** fan-out: `faucet run` / `faucet serve` discover the datasets and generate the matrix at trigger time — one generic template syncs any object set passed as a param. `false` ⇒ the block only powers `faucet discover`. |

Template variables available in every emitted string: `${name}` (verbatim),
`${name_snake}`, `${name_lower}`, and — when a `describe` step ran —
`${field_names}` (comma-joined field list).

**Two ways to use it.** *Generate-time* (`faucet discover`, `fan_out: false`)
writes a static matrix you review/commit. *Run-time* (`fan_out: true`) skips
the generate step — register one generic template with `objects` as a param
and it discovers + fans out on every trigger, picking up new fields
automatically:

```yaml
source:
  type: rest
  config:
    base_url: "https://api.example.com"
    auth: { type: token_endpoint, config: { … } }
    async_job:
      submit: { method: POST, url: "/jobs/query", json: { query: "placeholder" } }
      # … poll/fetch …
    discovery:
      fan_out: true
      objects: "${param.objects}"
      describe:
        get: "/objects/${name}/describe"
        fields: "$.fields[*]"
        field_name: "$.name"
        field_type: "$.type"
        field_nullable: "$.nullable"
        type_map: { int: integer, double: number, "*": string }
      emit:
        config:
          async_job: { submit: { json: { query: "SELECT ${field_names} FROM ${name}" } } }
        table_id: "${name_lower}"
        sink_ref: warehouse
# no matrix: — generated live from `objects` at run time
```
```console
$ faucet run pipeline.yaml --param objects="Account,Contact,Lead"   # or "all"
```

The OData block composes with the same fan-out vocabulary (`objects`,
`fan_out`, `emit`) plus a `partition` block for key-range parallel extraction
of large entities:

```yaml
source:
  type: rest
  config:
    base_url: "https://host/data"
    odata:
      version: v4
      fan_out: true
      objects: "${param.objects}"
      emit: { table_id: "raw_${name_snake}", sink_ref: warehouse }
      key_ranges:              # split huge entities into concurrent key ranges (formerly `partition:`)
        objects: [LedgerEntries, Transactions]
        workers: 16            # concurrent range readers (default 4, max 64)
        count: 64              # ranges to tile into (default workers × 4)
```

Each `key_ranges.objects` entity whose `$metadata` declares a single **integer**
key is tiled with `faucet_core::shard::plan_pk_shards` (the same primitive the
SQL sources shard with) and fetched as concurrent `$filter` ranges; entities
without such a key fall back to sequential paging. Ranges are planned per run.
With incremental replication the read persists one bookmark — the largest of
the ranges' bookmarks — once every range finished (the ranges are disjoint
slices of one entity with one replication clock); a range cut short by
`max_pages` or a pagination loop fails an incremental read and persists
nothing for a full refresh. Key ranges are refused together with
`persist_cursor` and with more than one `requests:` entry. The key-bounds probe
fails when its response has no `value` array (an error document served with HTTP
200); only a present, empty array means an empty entity.

When `$metadata` is available, each emitted row's sink patch also carries the
entity's column `schema` from its EDM types, so a typed sink declares real
columns: `Edm.DateTimeOffset` / `Edm.Date` become timestamp / date strings and
`Edm.Decimal` is declared as exact decimal text (`{"type": "string", "format":
"decimal"}`), never a binary float column — the BigQuery sink creates it as
`BIGNUMERIC`, which accepts the decimal values as numbers or text;
`Edm.Double` / `Edm.Single` stay `number`.

### Response-decode pipeline (`decode`)

Consume payloads that aren't plain JSON — including files embedded in a JSON/SOAP
envelope. A `decode:` chain runs over the raw response **body** before record
extraction (replaces `response_format` parsing; requires `pagination: none`):

| Step | Form | Effect |
|------|------|--------|
| `extract` | `{ extract: "$.d.reportBytes" }` | Pull a string field out of a JSON envelope. |
| `base64` | `base64` | Base64-decode the buffer. |
| `gunzip` | `gunzip` | Gzip-decompress (at most 1 GiB decompressed). |
| `unzip` | `{ unzip: { member: "*.csv" } }` | Extract a zip member (glob; the whole archive if omitted). Exactly one file must match — several matches fail with their names. At most 1 GiB decompressed. |
| `parse` | `{ parse: { format: json\|csv\|xlsx\|xml, … } }` | Terminal: parse bytes → records. An `xml` document nested deeper than 256 elements is refused (`XML nesting exceeds 256 levels`), as in the `xml` source. |

```yaml
decode:
  - extract: "$.d.reportBytes"   # base64 XLSX inside a SOAP/JSON envelope
  - base64
  - parse: { format: xlsx, sheet: "Sheet1", header_row: 4 }
```

In `parse: xlsx`, `header_row: 0` selects the first row with content. Positive
values count worksheet rows from zero, including leading blank rows. An empty
worksheet returns no records.

### Async-job pattern (`async_job`)

For bulk/export/report-run APIs (bulk export jobs, report runs, …): submit a
job → poll a status endpoint until terminal → fetch the result → hand it to the
`decode:` pipeline. Requires `pagination: none`.

| Field | Description |
|-------|-------------|
| `submit` | `{ method, url, headers, query, json }` — job-creation request. |
| `job_id` | JSONPath to the job id in the submit response. |
| `poll` | `{ url, method, interval_secs (5), timeout_secs (1800) }` — `${job_id}` substituted. `interval_secs` is the **ceiling** on the poll cadence, not a fixed wait: polling starts at 1s and doubles up to the cap, so a fast job is noticed in ~1s while a long one isn't hammered. A value of `0` is treated as `1`. `async_job` cannot be combined with `requests:` (every entry would submit the same job). |
| `lookback` | Incremental only: re-read margin subtracted from the persisted bookmark (`45s` / `30m` / `6h`, default `5m`) — see below. |
| `status` | `{ path, success: [...], failure: [...] }` — classify the poll response. A value in neither list (or an explicit `null`, a status not set yet) keeps polling; a `path` that matches nothing, or matches an object or array, fails the run at once with an error naming the path and the response's top-level member names (never its values). |
| `fetch` | `{ method, url \| url_from, headers, query, json }` — result download; body flows through `decode:`. Set **exactly one** of `url` (a `${job_id}`-templated path) or `url_from` (a JSONPath into the last poll body — see below). |

```yaml
async_job:
  submit: { method: POST, url: /jobs, json: { query: "SELECT ..." } }
  job_id: "$.id"
  poll:   { url: "/jobs/${job_id}", interval_secs: 5, timeout_secs: 1800 }
  status: { path: "$.state", success: [JobComplete], failure: [Failed, Aborted] }
  fetch:  { url: "/jobs/${job_id}/result" }
decode:
  - parse: { format: csv }
```

#### Resolving the download URL from the poll body (`fetch.url_from`)

Some APIs return the download URL **in the poll response body** rather than at a
deterministic `/{job_id}` path. Set `fetch.url_from` to a JSONPath into the last
(successful) poll response instead of `fetch.url`. Exactly one of `url` /
`url_from` must be set (enforced at config load). The matched value must be a
string; an absolute URL is used verbatim, a relative one is resolved against
`base_url`. Because such links are often one-time/expiring, the URL is fetched
immediately after resolution.

A report-run API is the canonical case — poll until `status: succeeded`, then
download the signed CSV link at `result.url`:

```yaml
async_job:
  submit: { method: POST, url: "/v1/reporting/report_runs", json: { report_type: "..." } }
  job_id: "$.id"
  poll:   { url: "/v1/reporting/report_runs/${job_id}", interval_secs: 5, timeout_secs: 1800 }
  status: { path: "$.status", success: [succeeded], failure: [failed] }
  fetch:  { url_from: "$.result.url" }   # download URL comes from the poll body
decode:
  - parse: { format: csv }
```

#### Result-set continuation (`fetch.locator_*`)

When a job's results span several pages behind a continuation locator (e.g. an `X-Locator` response header), loop the fetch until the locator is absent:

```yaml
async_job:
  # …submit / poll / status…
  fetch:
    url: "/jobs/${job_id}/result"
    locator_header: "X-Locator"   # or locator_body: "$.nextLocator"
    locator_param: "locator"           # sent as ?locator=<value> on each continuation
    records_path: "$.records[*]"
```

Records are appended across pages; the loop stops when the locator header/body is missing, empty, or matches one of `locator_terminal_values` (default `["null"]` — a common bulk-export sentinel). An API that signals completion differently sets its own list, without a code change:

```yaml
    locator_terminal_values: ["EOF", "-1"]   # replaces the default, does not extend it
```

The walk is guarded. A locator equal to an **earlier** one (A→B→A) fails the read: the result went round a loop. A locator equal to the one **just sent** cannot be told from a stalled server, so an incremental job fails on it (it would otherwise store the run-start bookmark for rows never read) and a full-table job ends with a warning and no bookmark; a server that echoes the locator on completion sets `fetch.locator_echo_is_end: true` (a fixed end marker belongs in `locator_terminal_values`). `max_pages` caps the walk too: with locator pages still announced, a full-table job ends with a warning naming the pages read, and an incremental job fails (its bookmark would skip the unread pages). `locator_body` reads the locator from the parsed JSON response, so it needs `response_format: json` and no `decode:` chain (refused at load otherwise; use `locator_header`). The native and Arrow CSV paths cap each CSV line at the HTTP client's response size limit, as the row path does.

#### Routing small objects off the async job (`sync_below_rows`)

A bulk API pays a fixed async floor — job queue plus processing — whatever the
row count; measured at ~14s of a 22s, 701-row run. A synchronous query answers
the same request immediately. Bulk stays right for the large objects it exists
for, so make the choice per run from a cheap count probe rather than from a
guess baked into the config:

```yaml
pagination: { style: none }          # or whatever the *synchronous* read needs
records_path: "$.records[*]"
path: /services/data/v60.0/query
params: { q: "SELECT Id, Name FROM Account" }

async_job:
  # …submit / poll / status / fetch, used for large objects…
  sync_below_rows: 50000
  count:
    url: /services/data/v60.0/query
    query: { q: "SELECT COUNT() FROM Account" }
    count_path: "$.totalSize"
```

Below the threshold the job is **never submitted** — the point is not paying
its latency, which a submitted-then-discarded job would still cost — and the
source's own `path` / `params` / `pagination` describe the read instead. Both
keys are required together: a threshold with no probe can never fire and a
probe with no threshold is never read, so either alone is rejected at config
load. A probe that *fails* is not fatal — it logs and uses the job, which is
always correct, just slower.

#### Incremental replication with `async_job`

Set `replication_method: { type: Incremental }` + `replication_key` and the
source pushes the bookmark down into the job itself: the resumed bookmark is
injected as `WHERE <replication_key> > <bookmark>` into the **statement inside
`submit.json`** (wrapping any existing `WHERE`, before trailing clauses;
subqueries and quoted literals are left alone). `query_path` says where that
statement lives — an RFC 6901 JSON Pointer, default `/query`, so an API whose
body reads `{"request": {"sql": "…"}}` sets `query_path: /request/sql` instead
of losing push-down silently. A statement at the configured path is
**required** for this mode — without one the predicate could never apply, so
the config is rejected at validate time rather than silently exporting
full-table on every run. `replication_bind` is mutually exclusive with
`async_job` (the submit query *is* the bind).

The persisted bookmark is the run's **start time minus `lookback`** (default
5m): using the start time keeps the path streaming-native (no row parsing),
and the margin makes it safe against a client clock running ahead of the
server — the cost is a bounded re-read overlap each run, which an upsert sink
dedups. First run (no bookmark) = full export, as expected. The source
auto-opts into resumability in this mode, so add a `state:` block to persist
the bookmark across runs.

```yaml
replication_method: { type: Incremental }
replication_key: SystemModstamp
async_job:
  submit: { method: POST, url: /jobs, json: { operation: query, query: "SELECT Id FROM Lead" } }
  # …job_id / poll / status / fetch…
  lookback: 15m        # optional; default 5m
  query_path: /query   # optional; where the statement sits in submit.json
```

The same pointer names the dataset for catalog and lineage, so pointing it at
the real statement is what keeps one object per dataset rather than every
object collapsing onto one.

#### GraphQL bulk export jobs (#768)

A GraphQL **bulk export job** is an async job over GraphQL: submit a
`bulkOperationRunQuery` mutation, poll the operation with a `POST` query body
until `COMPLETED`, download the JSONL file at `url`, and split its rows —
child rows (`LineItem`) carry `__parentId` and are interleaved with their
parents (`Order`). Four pieces make that expressible in config:

| Field | Purpose |
|-------|---------|
| `poll.json` | Request body for the poll; `${job_id}` is substituted in every string leaf. |
| `status.error_path` | JSONPath to an error code, named in the error a `FAILED` / `CANCELED` job raises. |
| `submit_errors: { path, retry_on, retry_interval_secs, retry_timeout_secs }` | Messages at `path` (e.g. GraphQL `userErrors`) fail the submit with the server's text; a message containing a `retry_on` substring ("already in progress" — one bulk job per account) is retried every `retry_interval_secs` (30) until `retry_timeout_secs` (900). |
| `incremental.inject: { mode: template, template, format, initial }` | Renders `template` with `${bookmark}` (formatted by `format`: `raw` / `iso8601` / `date` / `epoch_s` / `epoch_ms`) and writes it over every `${faucet.filter}` in `submit.json`. Without a bookmark (first run) it writes `initial` (default empty). `mode: sql` (default) is the `WHERE` injection above. `replication_key` is optional in template mode. |
| `response_format: jsonl` | The result is decoded line by line into pages of `batch_size`; the file is never held whole. |
| `records_route` | Stamps each row with its stream (see below). |

`fetch.url_from` resolving to an explicit `null` (a `COMPLETED` operation that
matched nothing) is an empty result: zero records, a clean run, and the
bookmark still advances. A download refused with `401` / `403` / `404` / `410`
(the signed URL expired) fails the run naming the cause — transient errors are
retried under the normal policy first, and the job is never resubmitted
silently. The bookmark is the job's start time minus `lookback`, as above —
not a row maximum, because child rows carry no `updated_at`.

```yaml
source:
  type: rest
  config:
    base_url: https://api.example.com/admin/api/2026-07
    headers: { X-Access-Token: "${env:API_TOKEN}" }
    response_format: jsonl
    replication_method: { type: Incremental }
    async_job:
      submit:
        method: POST
        url: /graphql.json
        json:
          query: >-
            mutation { bulkOperationRunQuery(query: """
              { orders(query: "${faucet.filter}") { edges { node {
                  id name updatedAt
                  lineItems { edges { node { id sku quantity } } } } } } }
            """) { bulkOperation { id status } userErrors { field message } } }
      job_id: "$.data.bulkOperationRunQuery.bulkOperation.id"
      submit_errors:
        path: "$.data.bulkOperationRunQuery.userErrors[*].message"
        retry_on: ["already in progress"]
      poll:
        method: POST
        url: /graphql.json
        json:
          query: 'query { node(id: "${job_id}") { ... on BulkOperation { status errorCode url } } }'
        interval_secs: 10
        timeout_secs: 7200
      status:
        path: "$.data.node.status"
        success: [COMPLETED]
        failure: [FAILED, CANCELED, EXPIRED]
        error_path: "$.data.node.errorCode"
      fetch: { url_from: "$.data.node.url" }
      incremental:
        inject:
          mode: template
          template: "updated_at:>'${bookmark}'"
          format: iso8601
    records_route:
      by: id_type
      routes:
        Order:    { stream: orders }
        LineItem: { stream: order_line_items, parent_key_as: order_id }
```

**`records_route`** — `by: id_type` (default) keys each row by the object type
in its GID (`gid://<app>/<Type>/<n>` in `id`); a row with no GID of its own
is keyed `child_of:<ParentType>` from `__parentId`. `by: field` keys by a
top-level discriminator (`field: __typename`). Each route names a `stream`,
stamped into `stream_field` (default `_stream`), and optionally
`parent_key_as` — `__parentId` copied into that column so the child stream
joins back (the ordering of parents and children in the file does not
matter). A row of a type no route names is dropped and counted, with a
one-shot warning per type and a run total; `strict: true` fails the run
instead. `only: [stream, …]` emits a subset of the routes on purpose.
`records_route` applies to every read path and requires a JSON or JSONL body.

**One job, several sinks.** An API that runs one bulk job per account at a
time means each stream must not submit its own job. Run the source once in
[topology mode](../../docs/site/src/content/docs/cookbook/topology.md) and fan it out with
a `tee` and one `filter` per stream (`path: _stream, op: eq, value: orders`),
dropping `_stream` before each sink — see the cookbook's "Fan one bulk job out
to several sinks" section.

#### Native byte passthrough (#633)

When the job's result is CSV, the `decode:` pipeline is exactly one
`parse: { format: csv }` step, and the sink can bulk-load NDJSON natively
(e.g. BigQuery with `media_load: true`), the pipeline streams the fetched
bytes straight into the sink as NDJSON — no `Vec<serde_json::Value>` is ever
built, so peak memory stays flat regardless of row count. Negotiated
automatically; any transform, quality/contract/masking pass, DLQ, or
exactly-once delivery falls back to the ordinary record path.

#### Arrow-columnar streaming (#635, `arrow` feature)

The columnar twin of the byte path: the same CSV `async_job` shape, emitted as
Arrow `RecordBatch`es so a columnar sink (BigQuery's Parquet load) receives
typed columns rather than bytes it must re-parse. Negotiated automatically
when both ends are Arrow-native and no `Value`-shaped stage intervenes.

Every column is **`Utf8`** — types are never inferred. Inferring per page
means two pages of one export can disagree about a column's type, which is
exactly why the NDJSON path is pinned to all-STRING. Column names come from
the header row, or `column_<i>` without one, so a batch's schema is
field-for-field what the `Value` path's keys are.

Advertised only when the job's result is CSV, there is no custom `decode:`
chain, and the locator comes from a **header** — a body locator would need
the parsed document this path deliberately never materializes.

### Singer / Meltano metadata

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | string / null | `null` | Human-readable stream name (logging, Singer SCHEMA messages). |
| `primary_keys` | array<string> | `[]` | Fields that uniquely identify a record (Singer `key_properties`). |
| `schema` | JSON / null | `null` | JSON Schema describing each record. When set, it's returned by `infer_schema()` instead of sampling. |
| `schema_sample_size` | int | `100` | Max records sampled when inferring the schema. `0` = sample all available records. |

### Partitions

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `requests` | array<map> | `[]` | Each entry is a context map substituted into `path` placeholders. The stream runs once per entry and concatenates results. Empty = run once with no substitution. With incremental replication (or `window:`), each entry reads from and keeps **its own** bookmark, stored as `{"requests": {"<entry id>": <bookmark>, …}}` (the id is a hash of the entry's values, so no value lands in state). A source with exactly **one** entry stores the same form plus a `"~"` key holding the same value: the marker keeps its position when that entry is edited or renders differently each run (e.g. from `${now.*}`, which changes its id), and a second entry added later never inherits it (the new id matches nothing and `"~"` is read only while the source has one entry). With several entries, an entry that matches no stored position starts from `start_replication_value` and logs a warning; `"~"` is ignored. A plain bookmark stored by an earlier release (or by a one-entry source before this change) is every entry's start with a one-time warning, and the first run rewrites it per entry, even when it reads no new rows (a position is carried forward only from a matching stored value, never invented from `start_replication_value`). Removing an entry drops its position; the lone survivor of a multi-entry config starts fresh. Stored REST state is at schema 1 from this release, so an older release refuses it: rolling back needs a state reset. Formerly `partitions` (still accepted, with a deprecation warning). |
| `request_concurrency` | int / null | `null` | Max `requests` entries fetched concurrently. `null` / `0` / `1` = sequential. Honoured on both the buffering and the streaming read path since #624 (it was inert on the streaming one, which is the path `faucet run` drives). Above 1 the entries' pages **interleave** — each entry keeps its own bookmark, so only page order changes. Formerly `partition_concurrency` (still accepted). |

## Authentication

The `auth` field accepts the project-wide adjacently-tagged `{ type, config }` shape (snake_case discriminators), or a `{ ref: <name> }` pointer into the CLI's top-level shared `auth:` catalog.

| `type` | `config` fields | Description |
|--------|-----------------|-------------|
| `none` | *(none)* | No authentication. |
| `bearer` | `token` | Bearer token in the `Authorization` header. |
| `basic` | `username`, `password` | HTTP Basic authentication. |
| `api_key` | `header`, `value` | API key sent in a custom request header. |
| `api_key_query` | `param`, `value` | API key sent as a query parameter (e.g. `?api_key=secret`). |
| `oauth2` | `token_url`, `client_id`, `client_secret`, `scopes`, `expiry_ratio` | OAuth2 client-credentials flow with token caching. |
| `token_endpoint` | `url`, `method`, `body`, `encoding` (`json` default / `form`), `token_path`, `expiry_path`, `expiry_ratio` | Fetch a token from an arbitrary HTTP endpoint (JSONPath-extracted). `encoding: form` sends the body `application/x-www-form-urlencoded` — what RFC 6749 token endpoints require. |
| `custom` | `headers` (map<string,string>) | Arbitrary headers attached to every request. |

**`oauth2` / `token_endpoint` notes:** `expiry_ratio` is the fraction of the token lifetime after which the cached token is proactively refreshed — must be in `(0.0, 1.0]`, defaults to `0.9`. For `token_endpoint`, `token_path` is the JSONPath to the token string and `expiry_path` (optional) is the JSONPath to the expiry in seconds; when absent the token is cached indefinitely. A cached token that the API later rejects with **401 Unauthorized** (a server-side expiry the time-based cache can't see, including the cached-indefinitely case) is invalidated and the request is retried once with a freshly-fetched token, so a long run doesn't abort mid-way.

### Mutual TLS (client certificates)

For APIs that require the client to present a certificate (mutual TLS, common on payroll and banking APIs),
add a `tls:` block. The identity is attached to the source's HTTP client, so it's
presented on **every** request — data pages *and* any inline token-endpoint call.
Requires the crate's `mtls` feature (`cargo add faucet-source-rest --features mtls`,
or `cargo install faucet-cli --features mtls`); a `tls:` block on a build without
it is a load-time error.

```yaml
config:
  base_url: https://api.eu.example.com
  tls:
    client_cert: ${file:./cert.pem}   # PEM cert chain (inline / ${file:} / ${secret:})
    client_key:  ${file:./key.pem}    # PEM PKCS#8 private key
    # min_version: "1.2"              # optional: "1.2" | "1.3"
```

| Field | Description |
|-------|-------------|
| `client_cert` + `client_key` | PEM certificate chain + PKCS#8 key (supply together). |
| `client_identity_pkcs12` + `pkcs12_password` | Path to a `.p12`/`.pfx` bundle — an alternative to the PEM pair. |
| `min_version` | Minimum TLS version, `"1.2"` or `"1.3"` (optional). |

Supply **either** the PEM pair **or** the PKCS#12 file. Key material never appears
in logs or errors. A token minted by a shared `auth: { ref }` provider uses that
provider's own client and does **not** present this certificate — use inline auth
for mTLS endpoints.

```yaml
# Bearer
auth:
  type: bearer
  config:
    token: ${env:GITHUB_TOKEN}
```

```yaml
# API key header
auth:
  type: api_key
  config:
    header: X-API-Key
    value: ${env:API_KEY}
```

```yaml
# OAuth2 client credentials
auth:
  type: oauth2
  config:
    token_url: https://auth.example.com/oauth/token
    client_id: ${env:CLIENT_ID}
    client_secret: ${env:CLIENT_SECRET}
    scopes: ["read:events"]
    expiry_ratio: 0.9
```

```yaml
# Shared provider from the top-level auth: catalog
auth: { ref: my_idp }
```

## Examples

### Cursor-paginated API with bearer auth

```yaml
source:
  type: rest
  config:
    base_url: https://api.example.com
    path: /v2/contacts
    auth:
      type: bearer
      config:
        token: ${env:API_TOKEN}
    pagination:
      type: Cursor
      next_token_path: $.meta.next_cursor
      param_name: cursor
    records_path: $.data[*]
    max_pages: 50
```

### OAuth2 + incremental replication with a persisted bookmark

```yaml
version: 1
name: events_incremental
pipeline:
  source:
    type: rest
    config:
      base_url: https://api.example.com
      path: /v1/events
      auth:
        type: oauth2
        config:
          token_url: https://auth.example.com/oauth/token
          client_id: ${env:CLIENT_ID}
          client_secret: ${env:CLIENT_SECRET}
          scopes: ["read:events"]
          expiry_ratio: 0.9
      pagination:
        type: Offset
        offset_param: offset
        limit_param: limit
        limit: 100
        total_path: $.total
      records_path: $.events[*]
      replication_method:
        type: Incremental
      replication_key: updated_at
      start_replication_value: "2026-01-01T00:00:00Z"
      state_key: events_stream
  sink:
    type: file
    config:
      path: ./out/events.jsonl
  state:
    type: file
    config:
      path: ./state.json
```

### Multi-partition concurrent fetch

```yaml
source:
  type: rest
  config:
    base_url: https://api.example.com
    path: /orgs/{org_id}/members
    auth:
      type: bearer
      config:
        token: ${env:API_TOKEN}
    records_path: $.members[*]
    requests:
      - { org_id: acme }
      - { org_id: globex }
      - { org_id: initech }
    request_concurrency: 3
```

### Tolerating a `429` and capping retries

```yaml
source:
  type: rest
  config:
    base_url: https://api.example.com
    path: /v1/comments
    auth:
      type: api_key
      config:
        header: X-API-Key
        value: ${env:API_KEY}
    pagination:
      type: LinkHeader
    records_path: $.items[*]
    timeout: 60
    max_retries: 5
    retry_backoff: 2
    tolerated_http_errors: [429]
```

## Pagination

The `pagination` field selects a `PaginationStyle` (tagged by `type`). `max_pages` is an optional cap across all styles; a capped pass persists no bookmark that would skip unread pages, and an incremental pass it cuts short fails unless `assume_ordered` is set.

| Style (`type`) | Fields | Stops when |
|----------------|--------|------------|
| `None` | — | After the first page. |
| `Cursor` | `next_token_path`, `param_name` | Next-token JSONPath is null/absent, or the cursor just used comes back (an earlier one fails the run; see below). |
| `CursorInBody` | `next_token_path`, `body_cursor_field` | POST-search endpoints: the next-page cursor is read from the response body and written **into the request JSON body** at `body_cursor_field` (rather than a query param). The cursor goes back with the JSON type the server gave it (a number stays a number, a boolean a boolean; a stored numeric bookmark resumes typed too); query-parameter styles send its text. Stops when the cursor is null/absent or the one just used comes back. E.g. a CRM `POST …/search` — `$.paging.next.after` → `after`. A JSON Pointer (`/variables/after`) targets a nested location (a new key of an existing object, or an existing value). |
| `LinkHeader` | — | No `rel="next"` in the `Link` response header, or the link just followed comes back. |
| `NextLinkInBody` | `next_link_path` | Next-page URL is absent, null, empty, or the one just followed. |
| `PageNumber` | `param_name`, `start_page`, `page_size`, `page_size_param` | A zero-record page, or the same records as the previous page (content-stagnation detection for APIs that clamp out-of-range pages); a repeat of an earlier, non-adjacent page fails the run. |
| `Offset` | `offset_param`, `limit_param`, `limit`, `total_path`, `rows_path`, `stop_when_short` *(optional)* | A zero-record page or offset reaches `total` (via `total_path`); a page identical to the previous one fails the run unless `allow_repeated_pages`. Without `total_path` a short page does **not** stop paging — the server may cap `limit` — so the walk ends on the empty page after it; set `stop_when_short: true` for a server that never caps a page but rejects an offset past the end (`400`/`416`). The offset advances by the records received, or by the matches of `rows_path` (required when `records_path` fans out to nested children or `record_ancestors` is set). |

A cursor or link equal to the one just used (or a next link pointing back at
the URL just fetched) is the server's end-of-feed echo and ends paging
normally. One equal to an **earlier** cursor or link of the same pass (a
server alternating A→B→A) means paging went round a loop and the pages behind
it were never read, so the run **fails** — whether the pass is incremental or a
full refresh. The one exception is an incremental pass declared
`assume_ordered` with a `replication_bind`: it keeps the largest key read,
since the unread rows sort after it and the next run starts there. Errors and
logs show a repeated cursor or link by length and hash, never its text. A page identical to the **previous** one means different things by style. For
`Offset` / `OffsetInBody` it **fails the run**: the server may ignore the offset
or clamp it to its last page (every row may already have been read), or two
pages carry identical projected records (a parent whose child array is empty),
so rows may be unread. A `total_path` ends paging on the server's own count
without duplicates, and a `rows_path` fingerprints the upstream rows instead of
the projected records; try those first. For `PageNumber` it is a clamp-to-last-page
echo: the repeat is dropped and paging stops, but the pass is classed as
truncated, so an incremental pass keeps no record-derived bookmark over it and a
full-table pass ends without one. A page identical to an **earlier**,
non-adjacent page fails the run, since the server is cycling or two pages hold
identical records and rows may be unread. For a feed whose pages can
legitimately repeat (a sparse report returning `[{"count": 0}]` on several
pages), set `allow_repeated_pages: true` together with `max_pages`: the repeat
is paged past (for `Offset` / `OffsetInBody` including the adjacent one), the
cap bounds a server that cycles, and duplicate rows are accepted (a server that
clamps the offset is read up to `max_pages` times, duplicating its last page).
The flag does not change the `PageNumber` echo rule.

An HTTP **`204 No Content`** (or any 2xx with an empty body) is treated as an empty page, so a feed that ends with a `204` after its last data page (e.g. `$top`/`$skip` paging) terminates cleanly rather than erroring.

## Streaming & batching

`RestStream` overrides `Source::stream_pages`, fetching the next HTTP page on demand and yielding it as a `StreamPage`. `Pipeline::run` writes each page to the sink as it arrives, so peak memory is bounded at one page no matter how large the feed. The bookmark is carried on the final page (incremental mode) so the state store advances only after the sink confirms the full run.

The inherent `stream_pages()` method (yielding `Vec<Value>` pages, no per-page bookmark) remains for direct callers, alongside the eager `fetch_all()` / `fetch_all_incremental()` helpers.

## Resume & state

This source supports resumable runs. Set `state_key` and configure a `state:` block (or call `Pipeline::with_state_store` from Rust). On each run the pipeline:

1. loads the previously persisted bookmark and applies it via `apply_start_bookmark` (overriding `start_replication_value`);
2. fetches only records at or after the bookmark (`replication_method: Incremental` + `replication_key`; inclusive, so rows sharing the bookmark's value are never skipped);
3. persists the new bookmark **only after the sink confirms** the batch — so a crash mid-run re-fetches rather than skips.

`state_key` must satisfy `faucet_core::state::validate_state_key`. See the second [example](#oauth2--incremental-replication-with-a-persisted-bookmark) above.

## Config loading & schema introspection

Configs load from YAML/JSON files or environment variables:

```rust
use faucet_core::config::{load_json, load_env_file};
use faucet_source_rest::RestStreamConfig;

// From a JSON file:
let config: RestStreamConfig = load_json("config.json")?;

// From a .env file + environment (REST_ prefix):
let config: RestStreamConfig = load_env_file(".env", "REST")?;
```

Example `.env`:

```env
REST_BASE_URL=https://api.github.com
REST_PATH=/repos/faucet-hq/faucet-stream/issues
REST_METHOD=GET
REST_MAX_PAGES=10
REST_TIMEOUT=30
REST_MAX_RETRIES=3
REST_RETRY_BACKOFF=1
REST_SCHEMA_SAMPLE_SIZE=100
```

Inspect the full JSON Schema with:

```bash
faucet schema source rest
```

## Library usage

```rust
use faucet_source_rest::{RestStream, RestStreamConfig, Auth, PaginationStyle};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = RestStreamConfig::new("https://api.example.com", "/v2/contacts")
        .auth(Auth::Bearer { token: "your-api-token".into() })
        .pagination(PaginationStyle::Cursor {
            next_token_path: "$.meta.next_cursor".into(),
            param_name: "cursor".into(),
        })
        .records_path("$.data[*]")
        .max_pages(50);

    let stream = RestStream::new(config)?;          // validates auth at construction
    let contacts = stream.fetch_all().await?;
    println!("fetched {} records", contacts.len());
    Ok(())
}
```

Inherent helper methods on `RestStream`:

| Method | Returns | Description |
|--------|---------|-------------|
| `RestStream::new(config)` | `Result<Self, FaucetError>` | Build the stream; validates auth at construction time. |
| `fetch_all()` | `Result<Vec<Value>, _>` | Fetch all records across all pages and partitions. |
| `fetch_all_as::<T>()` | `Result<Vec<T>, _>` | Fetch and deserialize into typed structs. |
| `fetch_all_incremental()` | `Result<(Vec<Value>, Option<Value>), _>` | Fetch with incremental replication; returns records + the **bookmark the page stream would store** (window end, persisted cursor, `advance_from` position, the per-entry form for `requests:`), including the refusal of a truncated incremental pass. |
| `infer_schema()` | `Result<Value, _>` | Infer a JSON Schema from sampled records (or return the configured `schema`). |

Attach transforms by wrapping the source with [`faucet_core::TransformingSource`](https://docs.rs/faucet-core/latest/faucet_core/struct.TransformingSource.html).

## How it works

1. `new()` resolves the auth method and builds the `reqwest` client **once**, reusing it for every request.
2. For each `requests` entry, `{key}` placeholders in `path` are substituted from the context map; with `request_concurrency > 1`, entries run concurrently and their pages interleave.
3. Each page request is wrapped in the retry layer: transient failures back off exponentially with jitter (capped at 60 s); `429` honours `Retry-After`.
4. Records are extracted from the response body via `records_path` (JSONPath); the pagination style decides the next request and when to stop.
5. In `Incremental` mode, records at or before the bookmark are filtered out and the max replication-key value becomes the new bookmark, carried on the final page.

## Lineage dataset URI

`https://<base_url><path>` (credentials stripped) — e.g. `https://api.example.com/v1/users`.

## Feature flags

| Feature | Default | Description |
|---------|---------|-------------|
| `transform-flatten` | yes | `Flatten` record transform. |
| `transform-rename-keys` | yes | `RenameKeys` regex-based transform. |
| `transform-keys-case` | yes | `KeysCase` transform (snake / camel / pascal / kebab / screaming_snake / dot). |
| `transform-select` | no | `Select` transform (keep listed top-level fields). |
| `transform-drop` | no | `Drop` transform (remove listed top-level fields). |
| `transform-set` | no | `Set` transform (insert/overwrite constants). |
| `transform-rename-field` | no | `RenameField` transform (exact-name rename). |
| `transform-cast` | no | `Cast` transform (per-field type coercion with `on_error` policy). |
| `transform-redact` | no | `Redact` transform (mask listed field values). |
| `transform-value-case` | no | `ValueCase` transform (lower / upper / trim string values). |
| `transform-spell-symbols` | no | `SpellSymbols` transform (spell out `%`, `#`, `$`, … in keys). |
| `transforms` | no | Enable every transform feature. |

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| `401` / `403` on every page | Wrong or missing credentials. Verify the `auth` block; for `bearer`/`api_key`, confirm the token/header value is set (e.g. `${env:GITHUB_TOKEN}` is exported). |
| Auth validation fails at `RestStream::new` | An auth field is malformed — e.g. `expiry_ratio` outside `(0.0, 1.0]`, or an empty required field. Fix the value; auth is validated at construction, not first request. |
| Pagination stops after one page | `pagination` left as the default `None`. Set the style your API uses (`LinkHeader`, `Cursor`, `Offset`, …). |
| Pagination stalls / never advances | The cursor/link token repeated, or the response body was identical twice — loop detection halted it. Check `next_token_path` / `next_link_path` points at the *next* token, not the current one. |
| Records come back empty but the API has data | `records_path` doesn't match the response shape. Test your JSONPath against a real body (e.g. `$.data[*]` vs `$.items[*]`); when unset, the whole body is treated as the record set. |
| Run ends early after a transient `5xx`/`429` mid-pagination | A `tolerated_http_errors` code only short-circuits the **first** request. Mid-stream it errors instead of silently truncating — raise `max_retries` / `retry_backoff` rather than tolerating the code. |
| `FaucetError::Json` on a non-empty body | The response wasn't valid JSON (HTML error page, gateway response). Empty/`204` bodies are fine; a non-empty non-JSON body fails loudly by design. |
| Incremental run re-fetches everything | No `state_key` + `state:` block, so the bookmark isn't persisted; or `replication_method` is still `FullTable`. Set both, plus `replication_key`. |
| Rate-limited despite retries | The API returns `429` without `Retry-After`, or limits are stricter than backoff. Add `request_delay` to space requests, and/or lower `request_concurrency`. |

## See also

- [Connector catalog & capability matrix](https://faucet-hq.github.io/faucet-stream/reference/connectors/)
- [Authentication cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/auth/)
- [Pagination cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/pagination/)
- [Resumable state & bookmarks](https://faucet-hq.github.io/faucet-stream/cookbook/state/)
- [Config-file grammar](https://faucet-hq.github.io/faucet-stream/reference/config/)
- Related crates: [`faucet-source-graphql`](https://crates.io/crates/faucet-source-graphql), [`faucet-source-xml`](https://crates.io/crates/faucet-source-xml), [`faucet-sink-http`](https://crates.io/crates/faucet-sink-http), [`faucet-auth`](https://crates.io/crates/faucet-auth).

## Capabilities

The crate exports `DESCRIPTOR` (RFC 0013), which answers from the config alone:

- **discover** when a `discovery:` recipe or an `odata:` block is set;
- **native** (NDJSON byte passthrough) for an `async_job` with `response_format: csv` and no `decode:` steps;
- **columnar** (Arrow, `arrow` feature) for the same shape when the fetch locator rides a header, not `locator_body`.

Nothing else (no exactly-once replay, no sharding). `faucet list --json` prints the declaration.

## Timeouts, cancellation and redirects

Every request runs through the pipeline's `CallContext` (#880): each attempt is
bounded by `timeout` (no per-attempt limit when it is `null`; a `timeout` above 300 s is honoured), the run's cancel token
stops an in-flight request or backoff, and any caller deadline ends the call.
`max_retries` / `retry_backoff` (or an injected `resilience:` policy) and the
"a `429` waits its `Retry-After` without using a retry, at most ten in a row"
rule are unchanged. Buffered responses are capped at 1 GiB.
Redirects are followed by `faucet_core::http::Client`: a redirect to another
origin keeps only standard request headers (`Accept`, `Accept-Encoding`,
`Content-Type`, `User-Agent`, `Range`, the conditional `If-*` headers,
`Prefer`, `OData-Version`, `Traceparent`, …; the full list is
`faucet_core::http::CROSS_ORIGIN_SAFE_HEADERS`; this crate's older, shorter
`url_util::CROSS_ORIGIN_SAFE_HEADERS` is deprecated). `Authorization`, cookies,
inline auth headers, a shared provider's credential, a flow provider's header
placements, async-job `submit` / `poll` / `fetch` headers and every configured
`headers:` entry stay with the origin they were set for, and a request body is
never replayed to another origin. A redirect to `base_url`'s own origin or to a
`trusted_hosts` entry over the same scheme keeps every header; an https→http
hop never does. A target that needed a dropped header answers `401` / `403`,
which fails the run like any other `4xx` — add the host to `trusted_hosts` or
point the config at the final host. Such a rejection from another origin that
is not a `trusted_hosts` entry does not refresh the source's token or
re-authenticate its shared provider: the credential was never sent there. A
rejection from a trusted host does, as from `base_url` itself.

## How it is built

The source runs on the family-neutral source driver (RFC 0014): `RestDriver`
implements `faucet_core::driver::SourceDriver` — `read` streams the HTTP pages
(pagination, partitions, key-range tiles, async jobs, bookmarks),
`resume_from` restores the bookmark, `fetch` keeps the buffered
`fetch_all` path, and the native-bytes (`read_native`), columnar
(`read_columnar`) and discovery primitives keep the CSV async-job passthrough,
the Arrow path and OData / recipe discovery. `RestStream` wraps it in a
`DriverSource`. The driver keeps its own call slot — each request layers the
per-call retry budget (429 / `Retry-After` included) over the run's context —
so the run's call context and round-trip recorder are forwarded to it. The
public type, its builder and convenience methods, and the config are
unchanged.

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.
