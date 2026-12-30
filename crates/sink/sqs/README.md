# faucet-sink-sqs

AWS SQS **sink** connector for
[faucet-stream](https://github.com/faucet-hq/faucet-stream): batched
`SendMessageBatch` writes with bounded request concurrency, per-entry
partial-failure retry, and optional FIFO routing.

```yaml
sink:
  type: sqs
  config:
    queue_url: https://sqs.us-east-1.amazonaws.com/123456789012/events
    region: us-east-1
    batch_size: 10
```

FIFO queue:

```yaml
sink:
  type: sqs
  config:
    queue_url: https://sqs.us-east-1.amazonaws.com/123456789012/events.fifo
    region: us-east-1
    message_group_id: orders
    message_deduplication_id_field: order_id   # a record field used as the dedup id
```

## Configuration

| Field | Default | Notes |
|-------|---------|-------|
| `queue_url` | — | Required. Full SQS queue URL. |
| `region` | SDK default chain | |
| `endpoint_url` | — | LocalStack / VPC endpoint override. |
| `credentials` | `{ type: default }` | `default` \| `profile` \| `access_key` \| `assume_role` \| `web_identity` — see `faucet-common-sqs`. |
| `message_group_id` | — | Applied to every message. Required (validated) for a FIFO queue — a `queue_url` ending in `.fifo`. |
| `message_deduplication_id_field` | — | Record field whose stringified value is the `MessageDeduplicationId`. Missing / non-scalar → per-record failure (DLQ-routable). A FIFO queue needs this or the queue's `ContentBasedDeduplication`; `faucet doctor` fails the queue probe when it has neither. |
| `fifo_batch` | `false` | FIFO queues only: send several messages of the group per request (default: one message per request, so a retry cannot reorder a group). `batch_size` is ignored on a FIFO queue unless this is `true`. |
| `hold_failed_groups` | `true` | FIFO queues only: after a definitive failure, send nothing more of that message group for the life of the sink. With the sink's single static group this holds the whole sink; see above. |
| `batch_size` | `10` | Entries per `SendMessageBatch` (1–10, the API cap). The house `batch_size: 0` "no batching" sentinel does **not** apply — `0` is rejected at config load, since a whole-page request cannot exceed the 10-entry API cap. |
| `concurrency` | `4` | Bounded concurrent in-flight requests. A FIFO queue always sends one request at a time, so a group's messages arrive in order. |
| `retry` | `{}` | Per-record partial-failure retry, grouped: `max_attempts` (`5`), `initial_backoff_ms` (`100`), `max_backoff_ms` (`30000`). The flat `retry_max_attempts` / `retry_initial_backoff_ms` / `retry_max_backoff_ms` keys are still accepted (**deprecated** since #654) and are superseded wholesale when `retry:` is present. |

Each record is serialized to a JSON string as the message body. A body over
1 MiB (the SQS limit) fails per-record (never sent); a queue whose
`MaximumMessageSize` is lower rejects the entry per row. Requests are
re-chunked to both the 10-entry and 1 MiB request ceilings, and re-split to
256 KiB requests when a service still enforcing the older request limit
refuses a batch as too long. Each such part keeps its own outcome: a part that
fails fails only its messages, and on a FIFO queue a group with a failed
message sends nothing more.

### Retries and unknown outcomes

`SendMessageBatch` is not idempotent on a standard queue, so a request is
resent only when it provably did not take effect. The sink builds its client
with the AWS SDK's own retry layer turned **off**
(`faucet_common_sqs::build_client_for_sink`), so the sink is the only place a
request is resent. This also removes the SDK's clock-skew and
expired-credential retry; the sink resends the expiry codes itself.

| Outcome | Examples | Action |
|---|---|---|
| **Refused** | access denied, queue not found, validation, sender faults, other 4xx | Never resent. Row error `... refused: <code>`. |
| **Not applied** | HTTP 429, `RequestThrottled` / `ThrottlingException` / `Throttling` / `KmsThrottled`, `ExpiredToken` / `RequestExpired` / clock skew, per-entry failures that are not sender faults, a connection that could never be established (refused, unreachable, DNS failure) | Resent (only the failed entries), up to `retry.max_attempts`. |
| **Unknown** | a timeout, a reset or EOF after the body was written, any 5xx, an unreadable response, a TLS error | **Never resent**, on any queue type. |

On a **standard queue** an unknown outcome fails that request's messages per
row (`... outcome unknown ... not re-sent`) and is DLQ-routable; a row that
reaches the DLQ can duplicate on a replay. On a **FIFO queue** an unknown
outcome fails the whole page with `FaucetError::OutcomeUnknown`: nothing is
dead-lettered (even under `on_batch_error: dlq_all`), the bookmark does not
advance, and the next run resends the page, where FIFO de-duplication collapses
a copy that already landed. A FIFO queue therefore needs
`message_deduplication_id_field` or queue-level content-based deduplication
(`faucet doctor` and SQS reject messages otherwise).

A request that fails for good is reported on each of its entries that SQS has
not already answered: the outcomes of the requests that landed are kept, and so
are the entries SQS confirmed or rejected in an earlier attempt of the same
request (an accepted entry is never reopened or sent again). A request cut short
by the run's deadline or a cancel fails its open entries with that timeout or
cancel.

### FIFO queues: order, `fifo_batch` and held groups

- **One message per request.** A request never carries two messages of one
  group, so a resend cannot reorder the group. `batch_size` is ignored on a FIFO
  queue (one INFO log at start). SQS FIFO then allows about 300 requests per
  second per queue instead of 3 000 batched messages per second. Set
  `fifo_batch: true` to send several messages per request again: a transient
  per-entry failure then resends only the failed message, after later ones SQS
  accepted, which inverts the group's order (logged and counted in
  `faucet_sink_order_inversions_total{connector="sqs"}`).
- **A failed group stays held (`hold_failed_groups`, default `true`).** Once a
  message fails definitively (a sender fault, a refused request, retries
  exhausted) nothing more of its message group is sent for the life of the sink,
  so a later page cannot overtake the message a DLQ will replay. Held rows fail
  with "not sent — an earlier message of its FIFO group failed". **This sink has
  one static `message_group_id`, so the held group is the whole sink: after one
  poison message with a DLQ configured, every later message of the run is
  dead-lettered and the run can still finish green.** The first hold logs a
  warning, each page with held rows logs one, and
  `faucet_sink_held_total{connector="sqs",reason}` counts held rows. Set
  `hold_failed_groups: false` to restore per-write-call holdback. An unknown
  outcome never holds a group (it fails the page instead).

## Delivery semantics

**At-least-once** at the run level: a replayed page can duplicate messages. A
request whose outcome is unknown is never resent inside the run (see above). On
a FIFO queue, set `message_deduplication_id_field` (or enable content-based
dedup on the queue) so a replayed page within the 5-minute dedup window
converges. This is an append-only
sink — it advertises no idempotent-write or keyed-dedup capability, so the
pipeline correctly refuses `delivery: exactly_once`.

Partial failures come back per-record: with a DLQ configured, individual
rejected messages are routed to the DLQ while the rest of the page proceeds.

## LocalStack

```yaml
config:
  endpoint_url: http://localhost:4566
  region: us-east-1
  credentials: { type: access_key, config: { access_key_id: test, secret_access_key: test } }
```

## Batch atomicity

What a failed write leaves behind (#737): **best-effort** — SendMessageBatch requests run concurrently and retry per entry. `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Declares `write_mode: append` only; no idempotent writes. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every `SendMessageBatch` runs through the pipeline's `CallContext` (#880): each
attempt is bounded by the default 300 s call timeout and any caller deadline, and
metered as a `put` round trip. The per-entry partial-failure retry and its
backoff (`max_attempts`, `initial_backoff_ms`, `max_backoff_ms`) are unchanged;
the backoff waits through the same context, so a deadline ends it.

## How it is built

The sink runs on the messaging family driver (RFC 0014): `SqsDriver`
implements `faucet_core::driver::MessageDriver` — encode a record (JSON body,
the 1 MiB limit, the FIFO group and deduplication id) and publish a page's
messages (size-aware `SendMessageBatch` chunks, bounded concurrency or one
request at a time on a FIFO queue, per-entry retry) — and `MessageSinkDriver`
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
