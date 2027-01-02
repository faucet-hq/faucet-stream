# faucet-source-xml

[![Crates.io](https://img.shields.io/crates/v/faucet-source-xml.svg)](https://crates.io/crates/faucet-source-xml)
[![Docs.rs](https://docs.rs/faucet-source-xml/badge.svg)](https://docs.rs/faucet-source-xml)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-source-xml.svg)](https://github.com/faucet-hq/faucet-stream#license)

A config-driven **XML / SOAP API source** for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. It fetches an XML (or SOAP) HTTP endpoint, converts the response to JSON, pulls the repeating record element out by a dot-separated element path, and streams the records page-by-page into any faucet-stream sink — a file, a database, a warehouse, a queue — with one declarative config and no glue code.

Reach for it when the upstream system only speaks XML or SOAP: legacy enterprise web services, RSS/Atom-style feeds, government data portals, or any HTTP endpoint that returns `application/xml`. The parser is event-driven (streaming `quick-xml`), so peak memory stays bounded by `batch_size` even for large documents.

## Feature highlights

- **Automatic XML → JSON conversion** — every response is parsed into a `serde_json::Value` tree; attributes, text nodes, and repeated elements all map to predictable JSON shapes. Attribute values and text are unescaped (`&amp;` → `&`, `&#65;` → `A`); text split by CDATA or comments is joined as written and trimmed once. An undefined entity (`&nbsp;`) or a repeated attribute name fails the page rather than dropping the value.
- **Element-path record extraction** — `records_element_path` walks a dot-separated path (e.g. `Envelope.Body.GetUsersResponse.Users.User`) to the repeating element and emits one record per match. A single element collapses to one record; a repeated element fans out to many. A response that lacks the records' container (the path minus its last segment) — usually an error document served with HTTP 200 — fails the run unless `allow_missing_records_path: true`; an empty container is an ordinary empty page.
- **First-class SOAP** — a `soap:` block assembles the envelope, injects the version-correct headers (SOAPAction for 1.1, `Content-Type` action param for 1.2), resolves `records_element_path` relative to `Envelope.Body`, and surfaces SOAP `<Fault>` responses as errors. Or drop down to the raw-envelope path (`method: POST` + `body`) any time.
- **Three pagination styles** — page-number, offset/limit and body-cursor, each with a built-in loop guard so a misbehaving endpoint can't spin forever (a page or cursor that repeats an earlier one fails the run); `max_pages` is a hard cap across all of them.
- **Pluggable authentication** — `none`, `bearer`, `basic`, or fully custom headers — inline or via a shared provider from the CLI `auth:` catalog (OAuth2 token reuse across matrix rows).
- **Retry with backoff** — transient HTTP failures (5xx / connection resets) are retried up to **3 attempts** with exponential backoff (base 500 ms) via the shared `faucet_core::execute_with_retry`.
- **Bounded-memory streaming** — `Source::stream_pages` accumulates matched subtrees and yields a `StreamPage` every `batch_size` records; `batch_size: 0` drains the whole document into one page.
- **Client built once** — the `reqwest` client is constructed in `new()` and reused for every request and every page.

## Installation

```bash
# As a library:
cargo add faucet-source-xml

# In the CLI (opt-in connector feature):
cargo install faucet-cli --features source-xml
```

Or pull it in through the umbrella crate:

```bash
cargo add faucet-stream --features source-xml
```

`source-xml` is **not** in the CLI default build — enable it explicitly via the feature flag above.

## Quick start

```yaml
# pipeline.yaml — faucet run pipeline.yaml
version: 1
pipeline:
  source:
    type: xml
    config:
      base_url: https://api.example.com
      path: /users.xml
      method: GET
      records_element_path: Response.Users.User
  sink:
    type: file
    config:
      path: ./users.jsonl
```

```bash
faucet run pipeline.yaml
```

## Configuration reference

### Core

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `base_url` | string | — *(required)* | Base URL of the API. |
| `path` | string | — *(required)* | Request path appended to `base_url`. A `{key}` placeholder (from a parent row or partition) and a `${parent.field}` fan-out token embedded in the path are filled percent-encoded, so a value holding `/`, `?` or `#` stays inside its segment; a value of `.` or `..` fails the request. A path that is exactly one fan-out token takes the value raw. |
| `method` | string | `GET` | HTTP method, any case (`post` works). Use `POST` for SOAP. |
| `body` | string | *(unset)* | Optional **raw** request body — a hand-written SOAP envelope for `POST`. Mutually exclusive with `soap.body_inner`. |
| `soap` | `SoapConfig` | *(unset)* | First-class SOAP ergonomics — see [SOAP](#soap). Sugar over the raw `body` path. |
| `records_element_path` | string | *(unset)* | Dot-separated path to the repeating element in the converted JSON (e.g. `Envelope.Body.GetUsersResponse.Users.User`). When unset, the whole converted document is emitted as one record. With a `soap:` block and `path_relative_to_body` (the default), it is resolved relative to `Envelope.Body` — you write `GetUsersResponse.Users.User`. |
| `query_params` | map<string,string> | `{}` | Query parameters added to every request (in addition to pagination params). |

### Authentication

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `auth` | `XmlAuth` *(inline `{type,config}`)* or `{ ref: <name> }` | `{ type: none }` | Authentication — see [Authentication](#authentication). |

### Pagination

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `pagination` | `XmlPagination` | *(unset)* | Pagination strategy — see [Pagination](#pagination). When unset, exactly one request is made. |
| `max_pages` | int | *(unset)* | Hard cap on pages fetched, across either pagination style. |
| `allow_repeated_pages` | bool | `false` | Page past repeated pages instead of failing the run — for feeds whose pages can legitimately repeat. Requires `max_pages` (refused at load otherwise). For `Offset` it covers an adjacent identical page and an earlier, non-adjacent one, and accepts duplicate rows (a clamping server is read up to `max_pages` times); it does not change the `PageNumber` adjacent echo, and a body cursor repeating an earlier one always fails. |
| `allow_missing_records_path` | bool | `false` | Accept a response without the records' container as an empty page, for an API that omits it on an empty result. By default such a response fails the run. |

### Batching

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `batch_size` | int | `1000` | Records per emitted `StreamPage`. The event-driven parser buffers matched subtrees and yields whenever the buffer reaches this size. **`0` = no batching**: the document is drained end-to-end and the entire result set is emitted in a single page. Validated against `MAX_BATCH_SIZE` (1,000,000). |
| `timeout` | int / null | `30` | Per-request timeout in seconds — a stalled peer fails the request (so retries and resilience act) instead of hanging the run. `null` disables it. |
| `connect_timeout` | int / null | `10` | Timeout for establishing a connection, in seconds. `null` disables it. |

> `headers` exists on the Rust config struct for programmatic use but is `#[serde(skip)]` — it is **not** settable from YAML/JSON. Use `Custom` auth (or `query_params`) to attach request headers from config.

## Authentication

`auth` accepts either an **inline** `{ type, config }` block or a `{ ref: <name> }` pointer to a shared provider declared in the CLI's top-level `auth:` catalog. When the server rejects a shared provider's token (for example one revoked mid-run), the source names the token it actually sent to the provider, which refreshes it once (rows sharing the provider share that one refresh), and the request is retried once; a second rejection is returned. Inline variants:

| `type` | `config` | Description |
|--------|----------|-------------|
| `none` | *(none)* | No authentication (default). |
| `bearer` | `{ token: <string> }` | `Authorization: Bearer <token>`. |
| `basic` | `{ username, password }` | HTTP Basic authentication. |
| `custom` | `{ headers: { <name>: <value>, … } }` | Arbitrary headers attached to every request — SOAPAction, API keys, content-type overrides, etc. |

```yaml
# Bearer token (read from the environment)
auth:
  type: bearer
  config:
    token: ${env:FEED_TOKEN}
```

### Mutual TLS (client certificates)

For endpoints that require a client certificate, add a `tls:` block (requires the
crate's `mtls` feature). Supply a PEM pair (`client_cert` + `client_key`) or a
PKCS#12 file (`client_identity_pkcs12` + `pkcs12_password`), optionally with
`min_version: "1.2" | "1.3"`. The certificate is presented on every request. See
the [`faucet-source-rest` README](../rest/README.md#mutual-tls-client-certificates)
for the full field reference.

```yaml
# HTTP Basic
auth:
  type: basic
  config:
    username: admin
    password: ${env:XML_PASSWORD}
```

```yaml
# Custom headers — e.g. SOAPAction + an API key
auth:
  type: custom
  config:
    headers:
      SOAPAction: "http://example.com/orders/GetOrders"
      X-API-Key: ${env:API_KEY}
```

```yaml
# Shared provider from the top-level auth: catalog (OAuth2 token reused across rows)
auth: { ref: my_idp }
```

## Examples

### REST XML API with page-number pagination

```yaml
version: 1
pipeline:
  source:
    type: xml
    config:
      base_url: https://api.example.com
      path: /api/products.xml
      records_element_path: Products.Product
      pagination:
        type: PageNumber
        param_name: page
        start_page: 1
        page_size: 50
        page_size_param: per_page
      max_pages: 20
  sink:
    type: file
    config:
      path: ./products.jsonl
```

### SOAP service with Basic auth (first-class `soap:` block)

```yaml
version: 1
pipeline:
  source:
    type: xml
    config:
      base_url: https://soap.example.com
      path: /ws
      method: POST
      auth:
        type: basic
        config:
          username: admin
          password: ${env:SOAP_PASSWORD}
      soap:
        version: "1.1"                # "1.1" (default) or "1.2"
        action: http://example.com/orders/GetOrders
        body_inner: '<GetOrders xmlns="http://example.com/orders"/>'
      # Resolved relative to Envelope.Body by default:
      records_element_path: GetOrdersResponse.Orders.Order
  sink:
    type: postgres
    config:
      connection_url: ${env:DATABASE_URL}
      table: orders
```

### Offset-paginated feed → MongoDB (Bearer auth)

```yaml
version: 1
name: xml_to_mongodb
pipeline:
  source:
    type: xml
    config:
      base_url: https://feeds.example.com
      path: /catalog
      method: GET
      auth:
        type: bearer
        config:
          token: ${env:FEED_TOKEN}
      query_params:
        format: xml
      records_element_path: catalog.products.product
      pagination:
        type: Offset
        offset_param: offset
        limit_param: limit
        limit: 250
  sink:
    type: mongodb
    config:
      connection_uri: mongodb://localhost:27017
      database: warehouse
      collection: catalog_items
      batch_size: 1000
```

Runnable copies of the last two shapes live in [`cli/examples/xml_to_mongodb.yaml`](https://github.com/faucet-hq/faucet-stream/blob/main/cli/examples/xml_to_mongodb.yaml) and [`cli/examples/xml_to_s3.yaml`](https://github.com/faucet-hq/faucet-stream/blob/main/cli/examples/xml_to_s3.yaml).

## SOAP

The optional `soap:` block is **sugar over the XML-over-HTTP request/response path** — it is *not* a WSDL client. When present, the source:

1. **assembles the request envelope** from `version` (the namespace), any declared `namespaces` (prefix → URI on the envelope element), and `body_inner` (placed inside `<soap:Body>`);
2. **injects the version-correct headers**, regardless of the `auth` variant (so real bearer / basic auth stays free):
   - **1.1** → `SOAPAction: "<action>"` header **and** `Content-Type: text/xml; charset=utf-8`;
   - **1.2** → `Content-Type: application/soap+xml; charset=utf-8; action="<action>"` and **no** `SOAPAction` header;
3. **resolves `records_element_path` relative to `Envelope.Body`** when `path_relative_to_body` (default) — you write `GetUsersResponse.Users.User`. `Envelope`, `Body` and every path segment match whatever namespace prefix the server uses (`soap:Envelope`, `ns1:GetUsersResponse`; an exact key wins). A success response with no `Envelope`/`Body`, or whose body lacks the path's first element (the operation's response wrapper), fails the run instead of returning zero records; an absent inner element is an empty result;
4. **surfaces a SOAP `<Fault>`** as `FaucetError::Source` when `fault_as_error` (default); set it `false` to emit zero records (logged once) instead.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `version` | `"1.1"` \| `"1.2"` | `"1.1"` | SOAP protocol version — selects the envelope namespace and the header shape. |
| `action` | string | *(unset)* | SOAP action. For 1.1 → `SOAPAction` header; for 1.2 → `action` param on `Content-Type`. Omit for actionless operations. |
| `body_inner` | string | *(unset)* | XML fragment placed inside `<soap:Body>` (typically the operation element). Mutually exclusive with the top-level `body`. |
| `namespaces` | map<string,string> | `{}` | Extra `prefix → URI` declarations added to the envelope element. The `soap` prefix is reserved. |
| `path_relative_to_body` | bool | `true` | Auto-prepend `Envelope.Body.` to `records_element_path`. Set `false` to pass a fully-qualified path from the document root. |
| `fault_as_error` | bool | `true` | Raise an error on a SOAP `<Fault>`; when `false`, emit zero records instead. |

> **Load-time validation.** Setting both the top-level `body` and `soap.body_inner` is rejected as ambiguous, and a `soap:` block with `method: GET` is rejected (SOAP is a POST protocol). Both surface as `FaucetError::Config` before any request is made.

### Manual alternative — a raw SOAP envelope

The `soap:` block is optional sugar. You can always hand-write the whole envelope as a raw `body` and target the fully-qualified path (namespace prefixes preserved). This is the pre-`soap:` behavior and is unchanged:

```yaml
version: 1
pipeline:
  source:
    type: xml
    config:
      base_url: https://soap.example.com
      path: /ws
      method: POST
      auth:
        type: custom
        config:
          headers:
            SOAPAction: '"http://example.com/orders/GetOrders"'
      body: |
        <?xml version="1.0"?>
        <soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/">
          <soapenv:Body>
            <GetOrders xmlns="http://example.com/orders"/>
          </soapenv:Body>
        </soapenv:Envelope>
      records_element_path: soapenv:Envelope.soapenv:Body.GetOrdersResponse.Orders.Order
  sink:
    type: file
    config:
      path: ./orders.jsonl
```

## Pagination

| Style (`type`) | Fields | Stops when |
|----------------|--------|------------|
| `PageNumber` | `param_name`, `start_page`, `page_size` *(optional)*, `page_size_param` *(optional)*, `stop_when_short` *(optional)* | A page returns zero records, or a loop is detected. A short page does not stop paging — the server may clamp `page_size` to its own maximum — unless `stop_when_short: true` (with `page_size`), for a server that never clamps but rejects a page past the end. |
| `Offset` | `offset_param`, `limit_param`, `limit`, `stop_when_short` *(optional)* | A page returns zero records, or a loop is detected. The offset advances by the records received, so a server that clamps `limit` is still read in full. `stop_when_short: true` also stops on a page shorter than `limit`, for a server that never clamps but rejects an offset past the end. |
| `BodyCursor` | `next_token_path`, `next_body` | The continuation token is absent/empty, or is the token just used. A token equal to an **earlier** one fails the run (the pages behind the loop were never read). |

Repeated pages. For `Offset` paging a page identical to the **previous** page
fails the run: the server may ignore the offset or clamp it to its last page
(every row may already have been read), or two pages carry identical records, so
rows may be unread. XML has no total or row-count path, so there is no
non-duplicating remedy: set `stop_when_short` if pages are always full except
the last, or drop pagination. A short page that `stop_when_short` ends is never
treated as a repeat. For `PageNumber` paging a repeat of the previous page ends
paging with a warning and a `faucet_source_page_echo_stops_total` count (a
clamp-to-last-page echo is a legitimate end, but a server that ignores the page
parameter looks identical, and XML has no bookmark to withhold, so that run ends
green after page one). A page identical to an **earlier**, non-adjacent page
fails the run in both styles. `allow_repeated_pages: true` (with `max_pages`)
pages past repeats for `Offset`: it accepts duplicate rows, and a clamping server
is read up to `max_pages` times, duplicating its last page; it does not change
the `PageNumber` adjacent echo. `BodyCursor` paging does not fingerprint pages at
all: identical pages under advancing tokens are all read.

`max_pages` caps the total number of pages for all styles. With no `pagination` block, exactly one request is made. Every style — including `BodyCursor` and a `decode:` pipeline — emits each HTTP response's records as it arrives, so memory stays bounded by one response plus `batch_size`.

Values substituted into a request body — `{field}` parent-record values, `${name}` captured login values, `${next_token}`, and the CLI's fan-out tokens (`${parent.field}` in `body` / `soap.body_inner`) — are XML-escaped (`A&B Ltd` is sent as `A&amp;B Ltd`) and never re-scanned for placeholders.

### Body-cursor pagination (`BodyCursor`, #544)

For stateful XML/SOAP APIs that page with a `readMore`/`resultId` handle carried in the request **body** (an XML gateway's `readByQuery` / `readMore` pair). Each response's continuation token is read via a dot-path (`next_token_path`), and the next request's body is replaced with `next_body` (with `${next_token}` substituted):

```yaml
source:
  type: xml
  config:
    method: POST
    base_url: https://xml-gateway.example.com
    path: /ia/xml/xmlgw.phtml
    body: "<readByQuery><object>GLDETAIL</object><pagesize>1000</pagesize></readByQuery>"
    records_element_path: response.operation.result.data.gldetail
    pagination:
      type: BodyCursor
      next_token_path: response.operation.result.resultId
      next_body: "<readMore><resultId>${next_token}</resultId></readMore>"
```

## Response decode pipeline (`decode:`, #540)

A declarative chain applied to the raw response body **before** record extraction, so the source can consume payloads that aren't plain XML records — including a file embedded in a SOAP envelope. Steps compose left-to-right; the terminal `parse` step turns the bytes into records (when `decode:` is set, records come from it instead of `records_element_path`).

| Step | Effect |
|---|---|
| `extract: "<dot.path>"` | Element text at the dot-path (namespace-insensitive, trailing-match) becomes the buffer. |
| `base64` / `gunzip` | Decode base64 text / gzip-decompress the buffer (at most 1 GiB decompressed). |
| `unzip: { member: "*.csv" }` | Select a member from a zip archive. The glob (or, without `member`, the archive) must match exactly one file; several matches fail with their names. At most 1 GiB decompressed. |
| `parse: { format: csv\|xlsx\|xml\|json, header_row, delimiter, has_headers, sheet, records_path }` | Parse the bytes into records. An invalid `records_path` JSONPath fails at config load. CSV/Excel rows are keyed by header name: empty Excel header cells, and several empty CSV header cells, are named `column_<i>` by position, and a header name that still repeats fails the read. For XLSX, `header_row: 0` selects the first row with content and positive offsets count from the start of the worksheet, including leading blank rows. An empty worksheet returns no records. |

Example — a SOAP `runReport` report service returns a base64-encoded XLSX inside `<reportBytes>`:

```yaml
source:
  type: xml
  config:
    method: POST
    base_url: https://fusion.example.com
    path: /xmlpserver/services/v2/ReportService
    soap: { version: "1.1", action: runReport, body_inner: "<v2:runReport>…</v2:runReport>" }
    decode:
      - extract: "runReportResponse.runReportReturn.reportBytes"
      - base64
      - parse: { format: xlsx, header_row: 4 }
```

XLSX parsing requires the crate's **`excel`** feature (CLI: `--features source-xml-excel`); CSV/gzip/zip/base64 are always available.

## Streaming & batching

The source overrides `Source::stream_pages`. The XML response is parsed with an event-driven `quick-xml` reader: only the subtree matching `records_element_path` is materialized, accumulated into a buffer, and yielded as a `StreamPage` whenever the buffer reaches `batch_size`. Each response body is read whole before parsing, so peak memory is one response (bounded by the client's response-size cap) plus its records; size the API's page (`page_size` / pagination) rather than `batch_size` to bound it. With `batch_size: 0`, the whole document is drained and emitted in a single page — handy for small lookup payloads or for sinks (SQL `COPY`, BigQuery load jobs) that prefer one large request to many small ones.

This is a one-shot fetch source: each run re-requests the endpoint and has no incremental bookmark / resume support. For incremental loads, encode a watermark in `query_params` or the request `body` (e.g. a `since=${now.date}` param) and drive it from a matrix context or `${now.*}` token.

## Config loading & schema introspection

Load from YAML/JSON files, environment variables, or a `.env` file via the helpers in `faucet_core::config`:

```rust
use faucet_core::config::{load_json, load_env_file};
use faucet_source_xml::XmlStreamConfig;

let config: XmlStreamConfig = load_json("config.json")?;
let config: XmlStreamConfig = load_env_file(".env", "XML")?;
```

Inspect the full JSON Schema with:

```bash
faucet schema source xml
```

## Library usage

```rust
use faucet_core::Source;
use faucet_source_xml::{XmlStream, XmlStreamConfig, XmlAuth, XmlPagination};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let config = XmlStreamConfig::new("https://feeds.example.com", "/catalog")
    .auth(XmlAuth::Bearer { token: std::env::var("FEED_TOKEN")? })
    .query_param("format", "xml")
    .records_element_path("catalog.products.product")
    .pagination(XmlPagination::Offset {
        offset_param: "offset".into(),
        limit_param: "limit".into(),
        limit: 250,
        stop_when_short: false,
    })
    .with_batch_size(500);

let records = XmlStream::new(config).fetch_all().await?;
println!("fetched {} records", records.len());
# Ok(())
# }
```

To wire it into a pipeline, hand the `XmlStream` to `faucet_core::Pipeline` (batch) or `faucet_core::run_stream` (streaming) alongside any `Sink`. For shared-token reuse across many sources, build a `faucet_core::AuthProvider` once and inject it with `XmlStream::with_auth_provider(provider)`.

## How it works

1. `new()` builds the `reqwest` client **once** and stores it on the struct.
2. Each page issues one request (`base_url + path` with `query_params` + the pagination param), retried up to **3 times** with exponential backoff (base 500 ms) on transient failures via `faucet_core::execute_with_retry`. Non-cloneable request bodies are not retried (surfaced as `FaucetError::Source`). When driven by the CLI, a pipeline-level [`resilience:`](https://faucet-hq.github.io/faucet-stream/cookbook/resilience/) block replaces these built-in retry defaults with one shared policy — XML honors the policy's `max_attempts`, `base`, `max`, `jitter`, and `retry_on` in full.
3. The response is converted XML → JSON and `records_element_path` is walked to find the repeating element.
4. Records are buffered and yielded as `StreamPage`s of `batch_size`; pagination advances until the stop condition or `max_pages`.

## Lineage dataset URI

`<base_url><path>` with any embedded credentials stripped — e.g. `https://soap.example.com/svc`.

## Feature flags

This crate has no optional features of its own. Enable it in the CLI / umbrella crate via the `source-xml` feature.

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| Zero records returned, no error | `records_element_path` doesn't match the converted JSON. Inspect the response (the converter maps attributes and text nodes); fix the dot-path to the *repeating* element, or drop it to emit the whole document as one record. |
| Only one record when you expected many | The path points at a single element rather than the repeated parent's child. Point at the repeating element itself (e.g. `…Users.User`, not `…Users`). |
| `401` / `403` | Auth missing or wrong. Set the right `auth` variant; for SOAP endpoints that gate on `SOAPAction`, add it via `custom` headers. |
| `FaucetError::Source: request is not cloneable for retry` | A streaming/non-cloneable request body can't be retried. Pass the SOAP envelope as a plain `body` string (the default), which is cloneable. |
| Persistent `5xx` after retries | The source retries transient failures **3 times** with backoff before failing. A persistent 5xx is upstream — check the service; raising your own request timeout won't help. |
| Pagination never stops / fetches too much | Set `max_pages` as a hard cap. Paging stops on an empty page or an identical repeated page; an API that never returns an empty page past the end needs `max_pages`. |
| Headers set in code aren't sent from YAML | `headers` is `#[serde(skip)]` and not configurable from YAML/JSON. Use `custom` auth (or `query_params`) to attach headers from config. |
| Malformed XML / parse error | The body isn't well-formed XML (often an HTML error page returned with a 200). Verify the endpoint and that auth/headers select the XML representation (e.g. `Accept: application/xml`). |
| `XML nesting exceeds 256 levels` | The response nests elements deeper than `MAX_XML_DEPTH` (256), which no real feed does — it is refused rather than built into a value deep enough to overflow the stack. Applies to the record path, full-document mode and the `decode:` pipeline's `parse: xml` step. |

## See also

- [Connector reference](https://faucet-hq.github.io/faucet-stream/reference/connectors/) — capability matrix.
- [Authentication cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/auth/) — inline vs shared `auth:` providers.
- [Pagination cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/pagination/).
- [`faucet-source-rest`](https://crates.io/crates/faucet-source-rest) — the JSON/REST sibling source.
- [`faucet-source-graphql`](https://crates.io/crates/faucet-source-graphql) — GraphQL source.

## Capabilities

The crate exports `DESCRIPTOR` (RFC 0013). It declares no optional source capabilities: no exactly-once replay, discovery, sharding, columnar or native path. `faucet list --json` prints the declaration.

## Timeouts, cancellation and redirects

Every request runs through the pipeline's `CallContext` (#880): each attempt is
bounded by `timeout` (no per-attempt limit when it is `null`; a `timeout` above 300 s is honoured), the run's cancel token stops an
in-flight request or backoff, and the retry policy is unchanged. Responses are
read with a 1 GiB cap.
Redirects are followed by `faucet_core::http::Client`: a hop to another
origin keeps only standard request headers (`faucet_core::http::CROSS_ORIGIN_SAFE_HEADERS`): `Authorization`, cookies and every other header stay behind, and a request
body is never replayed to another origin.

## How it is built

The source runs on the family-neutral source driver (RFC 0014): `XmlDriver`
implements `faucet_core::driver::SourceDriver` — `read` streams the response
records page by page (event-driven parse, pagination, SOAP), and `fetch` keeps
the buffered all-at-once path — and `XmlStream` wraps it in a `DriverSource`,
which owns the run's call context and hands it to every request (op label
`request`, with this source's retry policy as its local default). The public
type and config are unchanged.

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.

## Observability

Metrics emitted by this source are labelled `connector="xml"`.

- `faucet_source_roundtrips_total{op="request"}` — one per HTTP request, retries included (#638).
- `faucet_source_throttled_total` — `429` responses received; `faucet_source_throttle_wait_seconds` — the backoff actually slept after each; `faucet_source_retries_total{class}` — every retry by class (#734). The totals also appear on the run's usage record (`throttled 2× · waited 1.2 s` in `faucet run` / `faucet usage`). After a `429` (or a `503` with `Retry-After`) the source sleeps the server's `Retry-After` (seconds or an HTTP date), else the retry policy's backoff — a few seconds by default, where the REST source assumes 60 s for a bare `429`, so lengthen `resilience.retry` for an API that rate-limits without `Retry-After`; a stated wait over 3600 s fails the run instead.
