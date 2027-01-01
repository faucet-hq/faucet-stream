# faucet-source-clickhouse

ClickHouse query **source** for the
[`faucet-stream`](https://crates.io/crates/faucet-stream) ecosystem.

Talks to ClickHouse over its
[HTTP interface](https://clickhouse.com/docs/en/interfaces/http) using
[`reqwest`](https://crates.io/crates/reqwest): runs a SQL `SELECT`, requests the
`JSONCompactEachRowWithNamesAndTypes` output format, and streams the response
body straight into `StreamPage`s. Response bytes are line-buffered and decoded incrementally, so
memory stays bounded (`batch_size` records per page) regardless of how large the
result set is. A single response line larger than the HTTP client's response
limit (1 GiB) fails the read with a `ResponseTooLarge` error.

## Configuration

```yaml
source:
  kind: clickhouse
  config:
    # Endpoint — either `url` OR `host` (+ optional `http_port` / `tls`).
    url: http://localhost:8123
    # host: localhost
    # http_port: 8123
    # tls: false
    database: default
    user: default          # optional; sent as X-ClickHouse-User
    password: ${env:CH_PASSWORD}   # optional; sent as X-ClickHouse-Key
    read_timeout_secs: 300         # optional; time to the first response byte, default 300
    query: SELECT id, email, updated_at FROM events
    batch_size: 1000       # records per StreamPage; 0 = whole result as one page
```

Do **not** append a `FORMAT` clause to `query` — the source sets the output
format via the request settings.

### Exact numbers

The source asks the server to quote every 64-bit-and-wider integer and every
decimal (`output_format_json_quote_64bit_integers=1`,
`output_format_json_quote_decimals=1`) and decodes each cell by its column
type, so nothing is rounded through a float and the result does not depend on
the server's defaults:

| ClickHouse type | JSON |
|---|---|
| `Int8` … `Int64`, `UInt8` … `UInt64` (incl. `Nullable`/`LowCardinality`) | exact number |
| `Int128`, `Int256`, `UInt128`, `UInt256`, `Decimal(P, S)` | exact decimal string |
| everything else | as ClickHouse renders it |

An integer incremental cursor therefore orders numerically, and a decimal or
wide-integer cursor (a string) is compared by value, not as text.

### Authentication

`connection.read_timeout_secs` (default `300`) bounds how long a request waits for its response to make progress: for a query, the time to the first result block and the gap between bytes after it. A query that computes longer before returning anything (a large `GROUP BY`) needs a larger value; pair it with a ClickHouse `max_execution_time` setting so the server aborts first. `null` removes the client-side bound (the run's deadline and cancellation still apply).

Username + password (ClickHouse native HTTP auth), sent as the
`X-ClickHouse-User` / `X-ClickHouse-Key` headers (never URL query parameters, so
credentials do not leak into request logs).

## Incremental replication

Set `replication` to read only the rows not yet delivered, in cursor order.
The source wraps the query as
`SELECT * FROM (<query>) AS q WHERE q."<column>" >= <bookmark> ORDER BY q."<column>"`,
so ClickHouse filters and orders by the cursor; `initial_value` is the
inclusive lower bound for the first run.

```yaml
    replication:
      type: incremental
      column: updated_at
      initial_value: "1970-01-01T00:00:00Z"
    query: SELECT * FROM events
```

**Rows that share a cursor value are never skipped.** The bookmark stores the
last cursor value **and** a 128-bit fingerprint of every row already emitted at
it — `{"value": "...", "boundary": ["<fingerprint>", ...]}`. The next read
re-reads that value with `>=` and drops only the rows it already emitted, so a
row inserted later in the same second (a `DateTime` has one-second
resolution), an async-insert flush or a lagging replica's rows at the boundary
are delivered. Above 10,000 rows at one value the set is dropped and the value
is re-read in full: duplicates, never loss. Every page carries the bookmark
after its last row, so a crash replays at most one page. A bare bookmark stored
by an earlier release reads as that value with an empty boundary (its rows are
re-delivered once). Rows whose cursor is `NULL` are never read.

**Single-precision cursors.** When the bookmark is a non-integer number, the
source first describes the query. If the cursor column is `Float32` (also inside `Nullable` / `LowCardinality`), the bookmark
is replaced by its exact single-precision value (sent as `reinterpretAsFloat64(toUInt64(<bits>))`, never as decimal text), in the outer filter
and in every `@bookmark`: the stored `0.7` sits above the column's
`0.699999988…` when compared as a double, which would skip the rows at the
bookmark. The value comes from
[`faucet_core::fidelity::f32_cursor_bound`](https://docs.rs/faucet-core/latest/faucet_core/fidelity/fn.f32_cursor_bound.html):
it is never above the bookmark, so a wrong describe costs a re-read row, never
a lost one. A failed describe, or a `column` that names no column or two of
them, fails the read. Integer, decimal, text and timestamp cursors are not
described and are compared exactly as before.
A `BFloat16` cursor is refused with a config error: cast it to `Float32` in
the query.

`DateTime` / `DateTime64` values are emitted as RFC 3339 in UTC
(`2024-01-01T04:30:00Z`, the `date_time_output_format=iso` setting), so a
non-UTC column zone never shifts them. ClickHouse will not compare a
`DateTime` column with an RFC 3339 string literal, so the source binds such a
bookmark as `parseDateTime64BestEffort('…', 9)`; a `String` column holding
RFC 3339 text refuses that, and the read is retried with the bookmark as
text. Write `initial_value` in the same RFC 3339 form. Float `NaN` / `±Inf`
have no JSON number and are emitted as a `null` counted in the run summary
(`non_finite`); a `Decimal` keeps its declared scale (`1.50`).

To apply the cursor further inside the query (a CTE, a join), write the
literal `@bookmark` token there with `>=` — for a `DateTime` cursor,
`WHERE updated_at >= parseDateTime64BestEffort(@bookmark)`. It is substituted
as an injection-safe SQL literal. A `> @bookmark` is refused at load time
because it would skip rows that share the bookmark value.

In a matrix child, reference parent-record values with `${parent.field}`
tokens; they are substituted as injection-safe SQL literals. Library callers
pass the same values as `{key}` tokens through `fetch_with_context`.

## Dataset discovery / sharding

Not supported in v1.

A query that returns two columns with one name (a join's `id`) is refused with `ClickHouse query returns two columns named "id"`: a record keeps one value per name, so one column would be lost. Alias them (`SELECT a.id AS a_id, b.id AS b_id …`).

## Capabilities

A plain query source: no exactly-once, discovery or sharding. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

The query request and every read of its streamed response run through the
pipeline's `CallContext` (#880): the run's cancel token stops an in-flight
request or a stalled read, any caller deadline ends it, and the query is metered
as a `query` round trip. Requests go through `faucet_core::http::Client`, so a
redirect to another origin drops the credentials. The HTTP client's connect /
idle-read timeouts are unchanged; nothing is retried.

## License

Licensed under either of Apache License, Version 2.0 or MIT license at your
option.
