# faucet-sink-dynamodb

Amazon DynamoDB sink for [faucet-stream](https://github.com/faucet-hq/faucet-stream).

```yaml
sink:
  type: dynamodb
  config:
    table_name: orders
    region: us-east-1
    write_mode: upsert
    key: [pk, sk]
    delete_marker: { field: __op, values: [d] }
```

## Configuration

| Field | Default | Meaning |
|-------|---------|---------|
| `table_name` | — | Target table (must exist) |
| `region` | SDK chain | AWS region |
| `endpoint_url` | — | DynamoDB Local / LocalStack / VPC endpoint |
| `credentials` | `default` | `{ type, config }` — see `faucet-common-dynamodb` |
| `write_mode` | `append` | `append`, `upsert` or `delete` |
| `key` | `[]` | Required for `upsert` / `delete`; must equal the table's key schema |
| `delete_marker` | — | Upsert only: rows whose `field` matches one of `values` are deleted; the field is stripped from written items |
| `batch_size` | `25` | Items per `BatchWriteItem` (1–25; `0` = 25) |
| `concurrency` | `4` | Concurrent requests |
| `condition_expression` | — | Applied to every put/delete (e.g. `attribute_not_exists(pk)`) |
| `expression_attribute_names` / `expression_attribute_values` | `{}` | For `condition_expression` |
| `on_condition_failure` | `skip` | `skip` (treat as already applied) or `fail` (row error → DLQ) |
| `retry` | `{max_retries: 8, initial_backoff_ms: 100, max_backoff_ms: 10000}` | Throttle / unprocessed-item retry |
| `value_format` | `plain` | `plain` JSON or `typed` DynamoDB attribute JSON (see below) |

## Write modes

`PutItem` replaces a whole item, so `append` and `upsert` both write puts;
`delete` writes `DeleteItem`s with only the key attributes. Every mode dedups
the page by the table key, last write wins — `BatchWriteItem` rejects a request
that names one key twice, and sequential puts converge to the last anyway. With a
`condition_expression` nothing is coalesced (see Conditional writes).
Key attributes are written as the table's declared type (from `DescribeTable`):
a `B` key accepts the base64 string the DynamoDB source emits, an `N` key a JSON
number or a decimal string (exact, as the source emits numbers beyond `f64`), an
`S` key a string; any other value fails its row before anything is sent. So a
table-to-table copy keeps binary and high-precision keys. Non-key attributes keep
their JSON type (`S` / `N` / `L` / `M`).

**Lossless copies (`value_format: typed`).** Plain JSON has no set, binary or
arbitrary-precision number, so with the default `plain` format a non-key set
is written back as a list (`L`), a binary as a base64 string (`S`) and a number
the source had to emit as a decimal string as `S`. Set `value_format: typed` on
both the DynamoDB source and this sink and records carry DynamoDB's attribute
JSON (`{"pk": {"S": "a"}, "tags": {"SS": ["x"]}, "blob": {"B": "AQ=="}}`),
written exactly as given. In `typed` mode every attribute must be a typed
value — a plain value fails its row — key attributes must carry the table's
declared type (`S` / `N` / `B`), and a `delete_marker` field must be `{"S": "d"}`.
In `plain` mode it must be a plain string: a map such as `{"S": "d"}` is data,
never a marker.
`overwrite` is not supported (no atomic table swap). `dedups_by_key()` is true
for `upsert` / `delete` with a `key`, so `delivery: exactly_once` is satisfied by
the keyed-upsert mechanism.

## Batching, retries and the DLQ

Requests carry at most 25 items and 16 MB; items over 400 KB are rejected
locally. `UnprocessedItems` are resent with jittered backoff until the retry
budget is spent; throttled or transient request failures retry the same way.

`write_batch_partial` reports per-row outcomes for the DLQ: non-object records,
rows missing a key attribute, oversized items, items DynamoDB rejects as invalid
(a `ValidationException` on a batch falls back to item-by-item writes so only the
bad rows fail), items still unprocessed after the budget, and — with
`on_condition_failure: fail` — failed conditions. A request-level failure (missing
table, access denied, retries exhausted) is the outer error.

## Conditional writes

`BatchWriteItem` cannot carry conditions, so with `condition_expression` set the
sink writes item by item (still `concurrency`-bounded). A failed condition is
skipped by default, which makes re-delivery idempotent with conditions like
`attribute_not_exists(pk)` or `attribute_not_exists(pk) OR #v < :v`.

A conditional page is not coalesced: a condition is judged against the item
the previous write left, so rows of one key run strictly in page order (as two
pages would), while different keys run concurrently. A failed condition does not
stop the rest of its key's rows; each row has its own outcome.

A skipped row (failed condition under `skip`) is reported as skipped, not as
written, in the row accounting.

A conditional write is retried only by the sink's own retry loop (the AWS SDK's
built-in retries are turned off for it), so the sink always knows when an
earlier attempt's outcome was unknown: a transport failure, an unreadable reply,
or an internal server error. A condition that then fails on a retry may have
been failed by that earlier attempt itself, and a read-back cannot tell (an
absent key or an equal item proves nothing about which write produced it). The
row therefore always fails, under `skip` as well as `fail`: "the condition failed
after an attempt whose outcome was unknown". It is never inferred to be applied.

## Preflight

`check()` runs `DescribeTable` and, for keyed modes, verifies `key` matches the
table key schema. Nothing is written.

## Capabilities

Declares `write_mode: append | upsert | delete` and keyed upsert; it dedups by key only when the config sets `write_mode: upsert|delete` with a `key`. No idempotent writes, cleanup or schema evolution. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every request runs through the pipeline's `CallContext` (#880): each attempt is
bounded by the default 300 s call timeout and any caller deadline, and metered as
a round trip (`batch_write`, `write`, `describe_table`). The unprocessed-item and
throttle retry (the `retry:` block) is unchanged; its backoffs wait through the
same context, so a deadline ends them and the rows not yet confirmed fail.

## How it is built

The sink runs on the family-neutral sink driver (RFC 0014): `DynamoDbDriver`
implements `faucet_core::driver::SinkDriver` — read the table key schema,
plan a page into put / delete operations, send `BatchWriteItem` chunks with
the unprocessed-item retry (or item-by-item conditional writes) — and
`DynamoDbSink` wraps it in a `DriverSink`, which derives the capabilities
(append / upsert / delete) and serves the plain, reported and per-row write
paths with row accounting. Every request is a call through the run's call
context with the same op labels as before (`describe_table`, `batch_write`,
`write`). The public type and config are unchanged.

## Caller configs under `faucet serve`

A config submitted to `faucet serve` by a caller may not authenticate with the server's own identity unless the server runs with `--allow-host-credentials` (never for a tenant). For this connector that means:

- `credentials` of type `default`, `profile`, `assume_role` or `web_identity` (or no `credentials`) uses the server's identity: name keys with `access_key` instead.
- A missing `region` counts too when the server's environment names none (`AWS_REGION` / `AWS_DEFAULT_REGION`), since the SDK would ask the instance metadata service.
- Emulators such as LocalStack still need some `access_key` pair and a `region`.

The same check runs when the client is built, so a refused config fails with a config error naming the field.

## License

MIT OR Apache-2.0
