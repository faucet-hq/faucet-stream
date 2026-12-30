# faucet-sink-rabbitmq

A [RabbitMQ](https://www.rabbitmq.com) (AMQP 0.9.1) sink for
[`faucet-stream`](https://crates.io/crates/faucet-stream), built on the
pure-Rust [`lapin`](https://crates.io/crates/lapin) client.

Publishes each record as one message to an exchange (the default exchange
unless configured) with a static, per-field, or JSONPath-derived routing key.
Each chunk of `batch_size` messages is published back-to-back and then its
publisher confirms are awaited together, so throughput stays high while every
write is broker-acknowledged before it returns.

## Delivery and errors

- **Publisher confirms** (`confirm: true`, default): a write returns only after
  the broker has acknowledged every message.
- **`mandatory: true`** (default): a message no queue is bound to receive is
  returned by the broker instead of being confirmed and dropped. Through
  `write_batch_partial` it becomes that row's error, so the pipeline routes it
  to the `dlq:`; without a DLQ the batch fails. Takes effect with
  `confirm: true`; set `mandatory: false` to publish to an exchange that may
  legitimately have no bindings. **Upgrade note:** `mandatory` used to default
  to `false`, silently dropping unroutable messages; a config publishing to a
  fanout/topic exchange that is sometimes unbound now gets row errors (DLQ'd, or
  a failed batch) unless it sets `mandatory: false`.
- Per-row problems — a routing key that resolves to nothing / null / a
  container / more than 255 bytes, a record that does not fit `value_format`, a
  broker `nack` — are row errors too. A channel-level failure (e.g. publishing
  to a missing exchange) fails the batch; the next write reconnects.

Append-only: it does not advertise idempotent writes, upsert, or schema
evolution.

## Configuration

The shared connection surface (see
[`faucet-common-rabbitmq`](https://crates.io/crates/faucet-common-rabbitmq)) is
flattened in alongside these fields:

| field                  | type                    | default | description |
|------------------------|-------------------------|---------|-------------|
| `exchange`             | `String`                | `""`    | exchange to publish to (`""` = default exchange: routing key = queue name) |
| `exchange_kind`        | `Option<…>`             | —       | `direct`/`fanout`/`topic`/`headers` — declare `exchange` (durable) before publishing |
| `routing_key`          | `Option<String>`        | —       | static routing key |
| `routing_key_field`    | `Option<String>`        | —       | top-level record field holding the routing key |
| `routing_key_jsonpath` | `Option<String>`        | —       | JSONPath whose first match is the routing key |
| `value_format`         | `json`/`string`/`bytes` | `json`  | body encoding (`string` needs string records, `bytes` base64 strings) |
| `persistent`           | `bool`                  | `true`  | delivery mode 2 (persisted on durable queues) |
| `mandatory`            | `bool`                  | `true`  | return unroutable messages as row errors (takes effect with `confirm`; ignored without it) |
| `publish_timeout_secs` | `u64`                   | `60`    | absolute bound on one publish batch: enqueueing its messages and awaiting their confirms — a broker resource alarm blocks publishers indefinitely. On expiry the rows not yet confirmed fail with a typed `timeout` error (a `resilience.poison` policy resubmits them, otherwise they go to the DLQ) and rows the broker already confirmed, in this batch or an earlier one, keep their outcome. Rows are decided as their confirms arrive; one failed confirm never stops the rest of the batch from being read. **An expired row is an unknown outcome**: the broker may still confirm it later, so a DLQ replay can duplicate it. |
| `confirm`              | `bool`                  | `true`  | wait for publisher confirms |
| `batch_size`           | `usize`                 | `1000`  | messages published before awaiting their confirms (`0` = whole batch) |

Exactly one of `routing_key` / `routing_key_field` / `routing_key_jsonpath` is
required. Messages carry a `content_type` matching `value_format`.

With `routing_key_field` or `routing_key_jsonpath` the record data chooses the
routing key, so on the default exchange (`exchange: ""`) a record can route to
any queue the connection may publish to. Use a named exchange with explicit
bindings, or a static `routing_key`, when record data is not trusted to pick
the destination.

## Example

```yaml
version: 1
pipeline:
  source:
    type: file
    config:
      path: ./orders.csv
  sink:
    type: rabbitmq
    config:
      url: "amqp://guest:guest@127.0.0.1:5672/%2f"
      exchange: events
      exchange_kind: topic
      routing_key_field: event_type
      mandatory: true
  dlq:
    type: file
    config:
      path: ./out/unroutable.jsonl
```

## Preflight (`faucet doctor`)

`check()` connects and passively checks the exchange — nothing is published. A
missing exchange is a skip when `exchange_kind` is set (it is declared on the
first write) and a failure otherwise.

## TLS

Enable the `tls` feature (CLI: `rabbitmq-tls`) and set `tls.enabled: true` or
use an `amqps://` url.

## Batch atomicity

What a failed write leaves behind (#737): **best-effort** — publishes and confirms run per group. `on_batch_error: dlq_all`
is refused on a best-effort configuration unless the `dlq:` block sets
`allow_duplicates_on_dlq_all: true` (a DLQ replay would write the rows that
already landed a second time). See
[batch atomicity](https://faucet-hq.github.io/faucet-stream/cookbook/dlq/#batch-atomicity-and-dlq_all).

## Capabilities

Declares `write_mode: append` only; no idempotent writes. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Opening the channel has its own bound: after `connect_timeout_secs` for the TCP/TLS/AMQP connect, `create_channel`, `confirm_select` and the exchange declare get one more `connect_timeout_secs` window together, so setup takes at most twice `connect_timeout_secs` and never hangs. The connect and each publish group run through the pipeline's `CallContext` (#880): the run's deadline ends them promptly, `publish_timeout_secs` still bounds each group, and the rows of a group cut short fail per row (DLQ-routable). Each counts as one round trip (`connect`, `publish`) in `faucet_sink_roundtrips_total`. The sink never re-publishes itself.

## How it is built

The sink runs on the messaging family driver (RFC 0014): `RabbitMqDriver`
implements `faucet_core::driver::MessageDriver` — resolve the routing key and
encode a record, then publish a page's messages (open or reopen the channel,
publish each `batch_size` chunk and await its confirms under
`publish_timeout_secs`) — and `MessageSinkDriver` reports each row and serves
the plain, reported and per-row write paths. The driver opens the channel and
bounds its chunks itself (`publish_is_one_call` is `false`), so a page whose
rows all fail to route never connects, and the `connect` / `publish` round
trips are unchanged. The public type and config are unchanged.

## License

Licensed under either of Apache-2.0 or MIT at your option.
