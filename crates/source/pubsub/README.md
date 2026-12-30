# faucet-source-pubsub

Google Cloud Pub/Sub **source** connector for
[faucet-stream](https://github.com/faucet-hq/faucet-stream). Streams
messages from a subscription, emits one record per message, and acks messages
only once the pipeline has durably written them.

## Configuration

```yaml
source:
  kind: pubsub
  config:
    subscription: orders-sub          # required (short id, not the full path)
    project_id: my-gcp-project        # required for real Pub/Sub
    # emulator_host: "localhost:8085" # or set PUBSUB_EMULATOR_HOST
    credentials: { type: application_default }
    value_format: json                # json | string | bytes  (default json)
    attributes_key: __attributes      # JSON key for the message attribute map
    max_messages_per_pull: 100        # 1..=1000 (default 100)
    idle_termination_secs: 30         # stop after N idle seconds
    max_messages: 100000              # or stop after N messages
    batch_size: 1000                  # records per page (0 = one page per drain)
    on_decode_error: fail             # fail | skip | raw  (default fail)
    ack_deadline_extension_secs: 60   # 10..=600, 0 = no renewal (default 60)
```

`on_decode_error` handles a payload that does not decode under `value_format`:
`fail` stops the run (the message stays unacked, so the next run fails at it
again), `skip` acks it as soon as the pull that received it is processed (it carries no record, so nothing has to become durable first, and a redelivery would only be skipped again) and emits nothing, `raw` emits it with the
payload base64-encoded under `data` and the error under `decode_error`.

At least one of `idle_termination_secs` / `max_messages` **must** be set so a
batch run terminates (mirrors the Kafka / Kinesis sources). A pull never asks
for more than the run still needs, so `max_messages` leaves no pulled tail
leased until its ack deadline; when the idle window closes while a pull is in
flight, a response that still arrives is nacked for immediate redelivery.

An explicit `emulator_host` points this client at the emulator without
touching the process environment (other pipelines in the same `faucet serve`
keep talking to real Pub/Sub); the `PUBSUB_EMULATOR_HOST` variable is still
honoured when the field is unset. Every RPC has a deadline and the gRPC
connection sends keepalive pings, so a silently dropped connection fails the
run instead of hanging it.

### Credentials

`{ type, config }` shape, same as every faucet connector:

- `{ type: application_default }` — ADC (env, gcloud, metadata server).
- `{ type: service_account_json_file, config: { path } }`
- `{ type: service_account_json_inline, config: { json } }` — pair with
  `${secret:…}` / `${env:…}`.
- `{ type: anonymous }` — for the emulator.

## Emitted record shape

```json
{
  "data": { ... },                 // decoded per value_format
  "__attributes": { "k": "v" },    // key configurable via attributes_key
  "message_id": "123456789",
  "ordering_key": "order-42",      // omitted when empty
  "publish_time_millis": 1716700000123
}
```

`value_format`: `json` parses the payload as JSON; `string` decodes UTF-8 into a
JSON string; `bytes` base64-encodes the raw payload.

## Delivery semantics — at-least-once

Messages are acked at **durable page boundaries**: a page's messages are acked
only after the pipeline has written that page to the sink and persisted its
bookmark. A crash between the sink write and the ack redelivers those messages
on the next run — never data loss, but duplicates are possible. Pair with an
upsert sink keyed on `message_id` when replays must converge. Acks go out as one
`Acknowledge` RPC per 500 messages.

While a message is held — its page being assembled or written — the source
renews its ack deadline to `ack_deadline_extension_secs` (every 5 s), so a page
that outlives the subscription's ack deadline is not redelivered into the same
run.

**Exactly-once delivery is not supported** — Pub/Sub offers no primitive that
composes with faucet's atomic-watermark model. The bookmark this source
persists is informational only (a cumulative count + last `message_id`); on
resume the subscription redelivers whatever was never acked.

## Testing

Unit tests are fully offline. Integration tests (`tests/integration.rs`)
require the Pub/Sub emulator and are skipped unless `PUBSUB_EMULATOR_HOST` is
set:

```bash
gcloud beta emulators pubsub start --host-port=localhost:8085 &
export PUBSUB_EMULATOR_HOST=localhost:8085
cargo test -p faucet-source-pubsub
```

License: MIT OR Apache-2.0.

## Capabilities

Declares no optional capabilities (no exactly-once, discovery, sharding or lag). `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every pull runs through the pipeline's `CallContext` (#880): the run's cancel
token stops an in-flight pull (its task is aborted, so nothing it leased is
lost — unacked messages redeliver), any caller deadline ends it, and pulls,
acks, nacks and lease renewals are metered as round trips (`pull`, `ack`,
`nack`, `renew`). Acks, nacks and renewals never take the cancel token: they
are how a page already made durable leaves the subscription. The client's own
RPC deadlines are unchanged.

## How it is built

The source implements `faucet_core::Source` directly rather than the
messaging family's `MessageConsumer` (RFC 0014). Its ack-after-write semantics
match `MessageSourceDriver`, but the rest does not: messages that arrive
after the run stops are nacked for prompt redelivery, held messages have
their ack deadlines extended, acks and nacks are best-effort (a failed ack is
logged, the message redelivers), idleness is a time window, and the
cumulative bookmark has its own shape and state key. `MessageSourceDriver`
has no nack, propagates an ack failure and bookmarks `{consumed}`, so it
would change those semantics.

## Caller configs under `faucet serve`

A config submitted to `faucet serve` by a caller may not authenticate with the server's own identity unless the server runs with `--allow-host-credentials` (never for a tenant). For this connector, `credentials` of type `application_default` (the default) uses the server's identity: name a service-account key (file or inline) instead. A config with `emulator_host` set uses none. The same check runs when the client is built. A caller's key (inline or in a file) must be a service-account key (`type: service_account`); `authorized_user` and `external_account` credentials are refused, and the key's `token_uri` must pass the server's URL rules (`--allow-url-host` / `--allow-url-scheme`, never a link-local or metadata address).
