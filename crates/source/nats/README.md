# faucet-source-nats

A [NATS](https://nats.io) source for [`faucet-stream`](https://crates.io/crates/faucet-stream).

Subscribes to a subject (core NATS, with `*`/`>` wildcards and optional queue
groups) or pulls from a durable JetStream consumer, drains until `max_messages`
or `idle_timeout_secs` fires, and yields each message payload as a JSON record —
by default valid JSON passes through and other UTF-8 text becomes a JSON string;
`value_format: bytes` base64-encodes binary payloads. A payload the format
cannot represent (binary under the default) fails the run rather than being
altered.

Core NATS is fire-and-forget — at-most-once: a message published while the
source is not subscribed is never seen — so runs carry **no bookmark** and are
not resumable/exactly-once. In JetStream mode each page's messages are
**acked after the page is written and flushed**, giving at-least-once delivery:
every JetStream page carries an informational `{stream, consumer, consumed}`
bookmark so the pipeline flushes a buffering sink before the page is acked, and
held messages get in-progress acks every `progress_interval_secs` so a slow page
is not redelivered into the same run. JetStream messages are pulled in explicit
batches sized to what the page and the run still need, so `max_messages` never
leaves a prefetched tail leased and unacked until `ack_wait`, and a page never
exceeds the consumer's `max_ack_pending` (which would stall the run on its own
unacked page). The final page's acks are flushed before the run ends.

**Requirements and guarantees (#1168):**

- The JetStream consumer must have `ack_policy: explicit`. Under `none` a message
  settles on delivery and under `all` one ack settles earlier deliveries (other
  workers' too on a shared pull consumer), defeating ack-after-write; the read is
  refused with a `Config` error before the first pull. A single-reader `all`
  consumer, which used to work, is refused as well: recreate it as `explicit`.
- A pull window that ends empty yields what is buffered as a partial page (the
  pull window is capped at 500 ms), so two readers sharing a consumer whose
  `max_ack_pending` is below the sum of their page sizes do not stall holding
  partial pages until `ack_wait`. Pages can therefore be smaller than
  `batch_size` on a slow stream. A trickle of one message per window is not
  flushed early: only an empty window is.
- `idle_timeout_secs` restarts when the pipeline resumes the source after a
  page, not when the last message arrived, so a slow sink cannot consume the
  idle window.
- A core subscription ends cleanly only on `max_messages`, `idle_timeout_secs` or cancellation. If it ends on its own, the connection is gone for good (the client spent its 60 reconnect attempts): the messages already received are delivered as a last page, then the run fails with an error naming the subject, instead of finishing green with fewer messages.
- `faucet doctor` (`check`) never subscribes or pulls: it connects, flushes and,
  for JetStream, reads the stream and consumer info and the ack policy. Core NATS
  has no side-effect-free read probe, so its subscribe probe is reported as
  skipped.
- A buffered `fetch_all` defers settlement: JetStream messages are acked only
  after every page was collected, so a later error returns the error with nothing
  acked (the messages are redelivered). Holding messages un-acked is bounded by
  the consumer's `max_ack_pending`: when a buffered read reaches it while the
  consumer still has messages to deliver, the read fails with a typed error
  ("stalled with N message(s) still pending") instead of ending short; use
  `stream_pages` (the pipeline path) or raise the limit. A read that holds
  exactly `max_ack_pending` messages and has nothing left to deliver succeeds.

## Configuration

The shared connection surface (`servers` / `auth` / `tls` / `name` — see
[`faucet-common-nats`](https://crates.io/crates/faucet-common-nats)) is flattened
in alongside these fields. `tls` is `true` or a block with a private CA
(`ca_cert_path` / `ca_cert_pem`), a client certificate (`client_cert_path` +
`client_key_path`) and `insecure_skip_verify`:

| field               | type             | default | description                                                        |
|---------------------|------------------|---------|--------------------------------------------------------------------|
| `subject`           | `String`         | —       | subject to subscribe to (`*`/`>` wildcards). Required.             |
| `queue_group`       | `Option<String>` | —       | core-NATS queue group for load-balanced subscriptions. A member takes messages away from the group's other members (core NATS never redelivers), so such a source is treated like a queue consumer: preview, `plan --live`, `run --limit` / `--dry-run`, `fan_out` rows, `write_mode: overwrite` and output-replacing sinks refuse it. |
| `jetstream_stream`  | `Option<String>` | —       | JetStream stream name (enables JetStream mode).                    |
| `jetstream_consumer`| `Option<String>` | —       | durable pull-consumer name; required with `jetstream_stream`.      |
| `max_messages`      | `Option<usize>`  | —       | stop after this many messages (> 0).                               |
| `idle_timeout_secs` | `Option<u64>`    | —       | stop after this many seconds with no new message (> 0).            |
| `batch_size`        | `usize`          | `1000`  | records per emitted page (`0` = one page for the whole run window).|
| `progress_interval_secs` | `u64`       | `10`    | JetStream only: in-progress ack (`+WPI`) every N s for every message pulled but not yet acked, so a slow page is not redelivered into the same run. JetStream messages are pulled in explicit
batches sized to what the page and the run still need, so `max_messages` never
leaves a prefetched tail leased and unacked until `ack_wait`, and a page never
exceeds the consumer's `max_ack_pending` (which would stall the run on its own
unacked page). The final page's acks are flushed before the run ends. Keep it below the consumer's `ack_wait`. `0` disables. |
| `value_format`      | `auto` \| `json` \| `string` \| `bytes` | `auto` | how a payload becomes a record: `auto` (JSON, else UTF-8 text), `json` (must parse), `string` (UTF-8 text), `bytes` (base64). Non-UTF-8 under `auto` / `string` fails the run. |
| `on_decode_error`   | `fail` \| `skip` | `fail` | what a payload `value_format` cannot decode does: `fail` the run, or `skip` it with a warning (a JetStream message is terminated so it is not redelivered and cannot wedge later runs). |
| `include_metadata`  | `bool`           | `false` | wrap each record as `{subject, sequence, message_id, payload}` — the JetStream stream sequence (`null` in core mode) and the `Nats-Msg-Id` header — so a downstream consumer can deduplicate redeliveries. |

At least one of `max_messages` / `idle_timeout_secs` must be set so the run
terminates.

## Example (core NATS)

```yaml
version: 1
pipeline:
  source:
    kind: nats
    config:
      servers: ["nats://127.0.0.1:4222"]
      subject: "events.>"
      idle_timeout_secs: 5
      batch_size: 500
  sink:
    kind: stdout
    config: {}
```

## Example (JetStream durable consumer)

```yaml
pipeline:
  source:
    kind: nats
    config:
      servers: ["nats://127.0.0.1:4222"]
      subject: "orders.>"
      jetstream_stream: ORDERS
      jetstream_consumer: faucet-worker
      max_messages: 10000
      idle_timeout_secs: 10
```

## Capabilities

Declares no optional capabilities (no exactly-once, discovery, sharding or lag). `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

The connect, the JetStream stream/consumer lookups and pulls, the core subscription and its polls, and the page acks run through the pipeline's `CallContext` (#880): the run's deadline and cancel token end a hung connect or an idle wait promptly with an error (the pipeline has already stopped reading and flushed what it took). Each call counts as one round trip (`connect`, `query`, `pull`, `subscribe`, `ack`) in `faucet_source_roundtrips_total`. Nothing is retried; an unacked message is redelivered by the server.

## How it is built

The source implements `faucet_core::Source` directly rather than the
messaging family's `MessageConsumer` (RFC 0014). Core NATS is fire-and-forget
and its pages carry no bookmark, while JetStream pages carry
`{stream, consumer, consumed}`, acks are best-effort and flushed, an
undecodable message is terminated (or skipped under the decode policy),
in-progress acks keep held messages leased, a page never exceeds the
consumer's `max_ack_pending`, and idleness is a time window.
`MessageSourceDriver` always bookmarks `{consumed}`, propagates an ack failure
and ends on consecutive empty receives, so it would change those semantics.

## License

Licensed under either of Apache-2.0 or MIT at your option.

The source installs no signal handler: a run stops at its terminators or when
the pipeline is cancelled.
