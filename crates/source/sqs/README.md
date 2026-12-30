# faucet-source-sqs

AWS SQS **source** connector for
[faucet-stream](https://github.com/faucet-hq/faucet-stream): long-polls
`ReceiveMessage`, buffers up to `batch_size` messages, and emits them page by
page with bounded memory. It terminates on `idle_timeout_secs` and/or
`max_messages`.

```yaml
source:
  type: sqs
  config:
    queue_url: https://sqs.us-east-1.amazonaws.com/123456789012/events
    region: us-east-1
    idle_timeout_secs: 30      # at least one termination knob is required
    wait_time_seconds: 10
    batch_size: 1000
```

## Configuration

| Field | Default | Notes |
|-------|---------|-------|
| `queue_url` | — | Required. Full SQS queue URL. |
| `region` | SDK default chain | |
| `endpoint_url` | — | LocalStack / VPC endpoint override. |
| `credentials` | `{ type: default }` | `default` \| `profile` \| `access_key` \| `assume_role` \| `web_identity` — see `faucet-common-sqs`. |
| `idle_timeout_secs` / `max_messages` | — | **At least one is required** so a batch run terminates. |
| `wait_time_seconds` | `10` | Long-poll wait per `ReceiveMessage` (0–20). |
| `batch_size` | `1000` | Records per emitted page. `0` = one page for the whole drain. |
| `include_metadata` | `false` | Wrap each record as `{message_id, attributes, payload}` — the SQS `MessageId` for downstream deduplication of redeliveries, and the message attributes (requested only when this is on). |
| `visibility_extension_secs` | `60` | Visibility timeout requested on every receive and renewed (every third of the window) on every message received but not yet deleted, even when the queue's own timeout is shorter, so a slow page is not redelivered into the same run. `0` disables renewal (3–43200 otherwise). |

Each `ReceiveMessage` call requests up to 10 messages (the SQS API cap),
capped further so it never over-reads past `max_messages`. With
`wait_time_seconds: 0` an empty receive is followed by a short pause rather
than an immediate retry.

**FIFO queues** (`.fifo`) hand out nothing more from a message group while its
earlier messages are in flight, so the source emits — and, once written,
deletes — a page after every receive instead of waiting for `batch_size`
messages; a single-group queue drains completely.

## Record shape

Each message body is emitted as its **parsed JSON value** when the body is
valid JSON, otherwise as a JSON **string** of the raw body:

```json
{ "order_id": 42, "status": "shipped" }
```
```json
"a plain, non-JSON body"
```

## Delivery semantics

Each page's receipt handles are deleted (via `DeleteMessageBatch`) **after** the
page has been written downstream — the deletes for a page are issued once the
pipeline comes back for the next page, so nothing is removed from the queue
before it has been persisted. Delivery is therefore **at-least-once**: a sink
error, an abort, or a crash between the write and the delete leaves the messages
in the queue, and they are redelivered once the visibility window elapses.

Every page carries an informational `{queue, consumed}` bookmark so the pipeline
flushes a buffering sink (file, object-store, Parquet) **before** it resumes the
source — which is when that page is deleted. It is not a resume position: the
queue itself is the cursor. Key downstream consumers on a message field (e.g. an upsert sink)
when replays must converge.

While a message is held — its page being assembled or written — the source
renews its visibility timeout to `visibility_extension_secs`, so a slow page is
not redelivered into the same run. With renewal off (`0`), set the queue's
visibility timeout comfortably above the time it takes to assemble and write
one page.

A renewal request that succeeds can still refuse individual messages (an
invalid or expired receipt handle means the message became visible again and
may be redelivered and processed twice). Those per-entry failures are no longer
ignored: each renewal tick logs one warning with the count, the first codes and
whether any was the sender's fault, and increments
`faucet_source_lease_renewal_failures_total{connector="sqs"}`. Held handles are
not resurrected; the later delete of such a handle fails per entry and is
logged.

**Buffered reads (`fetch_all`) defer settlement.** Nothing is deleted until the
whole read has succeeded, so an error on a later receive returns the error with
no message deleted (SQS redelivers them). A buffered read of a **FIFO** queue is
refused with a `Config` error: the broker withholds a message group until
earlier messages are settled, and settling per page would lose messages on a
later error. Use `stream_pages` (the pipeline path). Library callers that
buffered a FIFO queue must switch.

**Idle window.** `idle_timeout_secs` restarts when the pipeline resumes the
source after a page, not when the last message arrived, so a slow sink cannot use
up the window. The long-poll wait of each receive is capped to what is left of
the idle window (at least one second), so idle termination overshoots by at most
a second instead of a whole `wait_time_seconds`.

## LocalStack

```yaml
config:
  endpoint_url: http://localhost:4566
  region: us-east-1
  credentials: { type: access_key, config: { access_key_id: test, secret_access_key: test } }
```

## Capabilities

Declares no optional capabilities (no exactly-once, discovery, sharding or lag). `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every SQS request — `ReceiveMessage`, `DeleteMessageBatch`, the visibility
renewals — runs through the pipeline's `CallContext` (#880): each is bounded by
the default 300 s call timeout and any caller deadline, the run's cancel token
stops an in-flight receive and the empty-poll pause, and each is metered as a
round trip (`receive`, `delete`, `visibility`). The AWS SDK's own retry is
unchanged.

## How it is built

The source implements `faucet_core::Source` directly rather than the
messaging family's `MessageConsumer` (RFC 0014). Its delete-after-write
semantics match `MessageSourceDriver`, but the rest does not: a page is
assembled from several 10-message receives up to `batch_size`, a FIFO queue
emits a page after every receive, idleness is a time window
(`idle_timeout_secs`) measured from the last message, held receipt handles
have their visibility extended, and every page carries the bookmark
`{queue, consumed}`. `MessageSourceDriver` emits one receive per page, ends
on consecutive empty receives and bookmarks `{consumed}`, so it would change
those semantics.

## Caller configs under `faucet serve`

A config submitted to `faucet serve` by a caller may not authenticate with the server's own identity unless the server runs with `--allow-host-credentials` (never for a tenant). For this connector that means:

- `credentials` of type `default`, `profile`, `assume_role` or `web_identity` (or no `credentials`) uses the server's identity: name keys with `access_key` instead.
- A missing `region` counts too when the server's environment names none (`AWS_REGION` / `AWS_DEFAULT_REGION`), since the SDK would ask the instance metadata service.
- Emulators such as LocalStack still need some `access_key` pair and a `region`.

The same check runs when the client is built, so a refused config fails with a config error naming the field.

## License

MIT OR Apache-2.0
