# faucet-sink-kinesis

AWS Kinesis Data Streams **sink** connector for
[faucet-stream](https://github.com/faucet-hq/faucet-stream): batched
`PutRecords` writes with configurable partition-key derivation, bounded
concurrent in-flight requests, per-entry partial-failure retry, and
DLQ-routable per-record outcomes.

```yaml
sink:
  type: kinesis
  config:
    stream_name: events
    region: us-east-1
    partition_key: { type: field, name: user_id }
```

## Configuration

| Field | Default | Notes |
|-------|---------|-------|
| `stream_name` | — | Required. |
| `region` / `endpoint_url` / `credentials` | SDK defaults | Same shapes as the source — see `faucet-common-kinesis`. |
| `partition_key` | `{ type: random }` | See strategies below. |
| `explicit_hash_key` | `{ type: none }` | `field` / `jsonpath` override — must resolve to a decimal integer in `[0, 2^128)`. |
| `value_format` | `json` | `json` (serialize the record) \| `string` (record must be a JSON string) \| `bytes` (record must be a base64 string). |
| `batch_size` | `500` | Entries per `PutRecords` request (hard API cap: 500). The house `batch_size: 0` "no batching" sentinel does **not** apply — `0` is rejected at config load, since a whole-page request cannot exceed the 500-entry API cap. |
| `max_record_size_bytes` | `1048576` | Per-record cap (data + partition key; Kinesis hard limit 1 MiB). Oversized records fail per-record, never sent. |
| `max_request_bytes` | `5242880` | Per-request cap (Kinesis hard limit 5 MiB); batches re-chunk to it. |
| `concurrency` | `4` | Bounded in-flight `PutRecords` requests. |
| `retry` | `{}` | Per-entry partial-failure retry, grouped: `max_attempts` (`5`), `initial_backoff_ms` (`100`), `max_backoff_ms` (`30000`). The flat `retry_max_attempts` / `retry_initial_backoff_ms` / `retry_max_backoff_ms` keys are still accepted (**deprecated** since #654) and are superseded wholesale when `retry:` is present. |

## Partition-key strategies

| `type` | Behavior |
|--------|----------|
| `random` | UUID v4 per record — uniform spread, no ordering guarantees. |
| `field` | Top-level field value, stringified. Missing / null / container values fail **per-record** (DLQ-routable). |
| `jsonpath` | Dot path (`a.b.c`, object keys only), stringified. |
| `hash` | Dot-path value MD5-hashed — even spread over hot keys. |
| `static` | One constant key → one shard (rarely what you want). |

Keys must be 1–256 characters (per-record error otherwise). A page is split
into `concurrency` lanes by key, each lane's `PutRecords` requests run one after
another, so **one key is never in two requests at once**, and once a key's
record fails for good its later records in subsequent requests fail too ("not
sent") rather than overtaking it. Kinesis does **not** order the entries inside
one request: after a partial failure only the entries Kinesis reported failed
are sent again, and the entries it accepted are final (never reopened or
resent). If a failed entry is accepted on a resend after a later entry of the
same key, the key's order is inverted; this logs a warning and increments
`faucet_sink_order_inversions_total{connector="kinesis"}`. An explicit hash key
must be a decimal integer below 2^128.

## Retries and unknown outcomes

`PutRecords` is not idempotent, so a request is resent only when it provably
did not take effect. The sink builds its client with the AWS SDK's own retry
layer turned **off** (`faucet_common_kinesis::build_client_for_sink`), so the
sink is the only place a request is resent. Disabling the SDK layer also removes
its clock-skew and expired-credential retry; the sink resends the expiry codes
itself.

| Outcome | Examples | Action |
|---|---|---|
| **Refused** | access denied, stream not found, validation, KMS access errors | Never resent. Row error `kinesis: PutRecords ... refused: <code>`. |
| **Not applied** | HTTP 429, `ProvisionedThroughputExceededException` / `LimitExceededException` / `KMSThrottlingException` / `ThrottlingException`, `ExpiredTokenException` / `RequestExpired` / clock skew, per-entry failures in a 200 response, a connection that could never be established (refused, host or network unreachable, address not available, DNS failure) | Resent (only the failed entries), up to `retry.max_attempts`. |
| **Unknown** | a response timeout, a reset or EOF after the body was written, any 5xx (500, 502, 503, 504, `InternalFailure`), an unreadable response, a TLS error, the SDK connect timeout | **Never resent.** Row error `kinesis: PutRecords ... outcome unknown after N attempt(s): ...; the records may have been written and are not re-sent`. |

An unknown-outcome row that reaches the DLQ can duplicate on a DLQ replay.
Unknown rows are counted in `faucet_sink_unknown_outcome_rows_total{connector="kinesis"}`.

## Failure semantics

- **Per-entry `PutRecords` rejections** (throughput, internal errors) are
  retried with backoff up to `retry.max_attempts`; on exhaustion those records
  come back as `Err` rows from `write_batch_partial` — the pipeline's `dlq:`
  router quarantines them.
- **A request that fails as a whole** is classified as above. When some rows
  were already confirmed (an earlier request of the page, an earlier lane, or
  the accepted entries of a partial response) the confirmed rows keep their
  `Ok` outcome and only the still-open rows fail; the outer error is returned
  only when no row anywhere was confirmed, and the pipeline's `on_batch_error`
  policy decides.
- **Delivery is at-least-once** at the run level: a replayed page can
  double-write. An ambiguous request is never resent inside the run. Key
  downstream consumers on an idempotency field when replays must converge.

## Batch atomicity

What a failed write leaves behind (#737): **best-effort** — PutRecords requests run concurrently and retry per entry. `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Declares `write_mode: append` only; no idempotent writes. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every `PutRecords` runs through the pipeline's `CallContext` (#880): each
attempt is bounded by the default 300 s call timeout and any caller deadline,
and metered as a `put` round trip. The per-entry partial-failure retry and its
backoff (the `retry:` block) apply to the *not applied* outcomes only; the
backoff waits through the same context, so a deadline ends it.

## How it is built

The sink runs on the messaging family driver (RFC 0014): `KinesisDriver`
implements `faucet_core::driver::MessageDriver` — encode a record (payload,
partition key, explicit hash key, `max_record_size_bytes`) and publish a page's
records (per-key lanes in parallel, size-aware `PutRecords` chunks, per-entry
retry, a failed key failing its later records) — and `MessageSinkDriver`
reports each row and serves the plain, reported and per-row write paths. The
driver makes its own `put` calls (`publish_is_one_call` is `false`), so the
round-trip labels and retry behaviour are unchanged. The public type and
config are unchanged.

## Caller configs under `faucet serve`

A config submitted to `faucet serve` by a caller may not authenticate with the server's own identity unless the server runs with `--allow-host-credentials` (never for a tenant). For this connector that means:

- `credentials` of type `default`, `profile`, `assume_role` or `web_identity` (or no `credentials`) uses the server's identity: name keys with `access_key` instead.
- A missing `region` counts too when the server's environment names none (`AWS_REGION` / `AWS_DEFAULT_REGION`), since the SDK would ask the instance metadata service.
- Emulators such as LocalStack still need some `access_key` pair and a `region`.

The same check runs when the client is built, so a refused config fails with a config error naming the field.

## License

MIT OR Apache-2.0
