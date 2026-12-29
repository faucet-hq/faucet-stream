# faucet-sink-singer

> **Support tier: Tier-2 / experimental.** Best-effort — correctness bugs are
> fixed, but breadth of testing and upstream-drift tracking are not guaranteed.

A [Singer](https://www.singer.io/) target bridge sink for
[faucet-stream](https://github.com/faucet-hq/faucet-stream). It runs an
existing Singer **target** executable and feeds it faucet records as a Singer
stream — so a target you depend on keeps working while the rest of a Meltano
project moves to faucet. Together with
[`faucet-source-singer`](../../source/singer) (the tap bridge), a Meltano
pipeline can be migrated one side at a time.

## Honest trade-offs

- **It reintroduces a runtime dependency.** Most Singer targets are Python; a
  pipeline using this sink needs that interpreter (and the target) installed.
  Use a native faucet sink when one exists.
- **Throughput is Singer-class.** Records cross a process boundary as
  newline-delimited JSON.
- **At-least-once.** A bookmark is saved only after the target confirms, so a
  crash re-sends the unconfirmed records — the Singer contract. Pair with a
  target that merges on `key_properties` (`write_mode: upsert`) to absorb the
  replay.
- **Stopping on Windows.** On Unix the target gets `SIGTERM` and a grace period
  before it is killed. Windows has no `SIGTERM`, so the target gets the same grace
  period to exit on its own and is then terminated. `target_command` must be
  something Windows can launch directly: an `.exe` (pip's console-script
  launchers are) or a `.cmd`/`.bat` named with its extension.

## What the target receives

| Message | When |
|---|---|
| `SCHEMA` | First page a target process sees, and again whenever an inferred schema widens (a new field, a new type, a field turning nullable). The schema is `schema` if set, else the pipeline's `contract:` (the `faucet` CLI converts it to JSON Schema), else inferred from the records. `key_properties` = `key` under `write_mode: upsert` (override with `key_properties`). |
| `RECORD` | One per record. Records must be JSON objects. Under `write_mode: overwrite` each carries `version`. |
| `STATE` | At every pipeline flush: `{"faucet_flush": {"stream": …, "seq": N}}` — the flush marker. |
| `ACTIVATE_VERSION` | After a successful `write_mode: overwrite` run. |

## Durability — `flush_on`

The pipeline persists a bookmark only after the sink's `flush` returns, and
`flush` returns only after the target has confirmed everything written so far:

- **`exit` (default)** — the sink sends the flush `STATE`, closes the target's
  stdin and waits for it to exit `0` **and** to have echoed the flush marker;
  the next page starts a fresh target (and a fresh `SCHEMA`). Most targets
  (including Meltano SDK targets and `target-jsonl`) drain and echo `STATE` at
  end of input. A target that exits `0` without echoing the marker may not have
  read its input, so the flush fails. The marker carries a per-process nonce:
  an echo for another stream, a sequence never sent or an older process never
  confirms.
- **`exit_unverified`** — like `exit`, but a clean exit alone confirms the
  flush. For a target known never to echo `STATE`; records can be lost with a
  green run if it exits without reading its input. `faucet validate` warns.
- **`state`** — one long-lived target; the sink sends the flush `STATE` and
  waits for the target to echo it back (the Singer "everything before this
  state is persisted" signal). For targets that echo `STATE` as soon as the
  preceding records are persisted. A target that never echoes fails the flush
  after `flush_timeout_secs` with a hint to use `exit`.

A flush happens whenever a source page carries a bookmark and at the end of the
run.

## Back-pressure

Records are encoded into a fixed 64 KiB buffer and written to the target's
stdin pipe, awaiting the pipe on every write: a slow target stalls the pipeline
rather than records piling up in memory. The target's stdout is drained
continuously (only the newest echoed `STATE` is kept), so a chatty target never
blocks either.

## Failures

A target that exits non-zero, closes its stdin, or does not confirm in time
fails the write or flush with its last 20 stderr lines. Every string value of
`target_config` is scrubbed from that text (`***`), and values under
secret-looking keys (`password`, `token`, `secret`, `key`, …) are registered
with the `faucet` CLI's log redactor. Once a target has failed while holding
unconfirmed records, every later write and flush on that sink fails too — no
bookmark can advance past records that were lost.

## Overwrite

`write_mode: overwrite` uses Singer table versions: every record carries the
run's `version` (a millisecond timestamp shared by every writer of a run — the
run clock, but never earlier than the wall clock when the run starts, so a
rerun with a past `--clock` still activates a newer version), and after a
fully successful run the sink starts the target once more to send
`ACTIVATE_VERSION` preceded by `SCHEMA` — the configured schema (or the
contract's), else the widest schema the run's writers sent, since targets
refuse `ACTIVATE_VERSION` for a stream they were never sent a `SCHEMA` for (an
empty `SCHEMA` is never sent: a run that wrote no record sends
`ACTIVATE_VERSION` alone) — telling the target to make that version live and
discard rows from earlier versions. A failed or cancelled run sends no
`ACTIVATE_VERSION`, so the previous version stays live (and the next
successful overwrite discards the failed run's rows). How a target applies
versions is target-specific.

`write_mode: delete` and `delete_marker` are rejected — Singer has no delete
message. Upsert is passed to the target as `key_properties`; the merge itself
is the target's job, so faucet does not treat this sink as key-deduplicating
(`delivery: exactly_once` is not available).

## Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `target_command` | string | — (required) | Target executable on `PATH` or an absolute path |
| `args` | string[] | `[]` | Extra args appended after faucet's `--config <file>` |
| `target_config` | object | `{}` | The target's config — written to a private (0600) temp file passed as `--config` |
| `env` | map | `{}` | Extra environment variables for the target, set on top of `inherit_env` |
| `inherit_env` | bool \| string[] | `true` | Which of faucet's environment variables the target sees — see [Environment](#environment--inherit_env) |
| `stream` | string | row id / pipeline name (`faucet` for library callers) | Singer stream name |
| `schema` | object | contract, else inferred | JSON Schema for the `SCHEMA` message |
| `key_properties` | string[] | `key` under upsert | `SCHEMA` `key_properties` |
| `flush_on` | `exit` \| `state` \| `exit_unverified` | `exit` | See [Durability](#durability--flush_on) |
| `flush_timeout_secs` | int | `600` | Max wait for the echo / exit at a flush, and for one write to a target that stopped reading its stdin (the target is then terminated and its stderr tail reported) |
| `write_mode` | `append` \| `upsert` \| `overwrite` | `append` | See above |
| `key` | string[] | `[]` | Upsert key (becomes `key_properties`) |

Stream naming in the `faucet` CLI: when `stream` is unset the matrix row id is
used (a single-row config uses the pipeline `name`); a Template Hub sink
template sets it per stream with `stream: "${stream}"`.

```yaml
version: 1
name: people
pipeline:
  source:
    type: file
    config: { path: ./people.csv }
  sink:
    type: singer
    config:
      target_command: target-jsonl
      target_config:
        destination_path: ./out
        do_timestamp_file: false
```

## Environment — `inherit_env`

The target runs as a child of faucet and, by default, sees faucet's whole
environment plus `env`. That includes whatever credentials faucet itself holds
there (cloud keys, vault tokens, a `faucet serve` server's secrets). To keep
them away from the target:

```yaml
inherit_env: false                 # only PATH, HOME, LANG, LC_ALL, TMPDIR
inherit_env: [TARGET_PASSWORD]     # that baseline plus the listed variables
```

`env` is applied on top either way.

## Library use

```rust,no_run
use faucet_core::Pipeline;
use faucet_sink_singer::{SingerSink, SingerSinkConfig};
# async fn run(source: &dyn faucet_core::Source) -> Result<(), faucet_core::FaucetError> {
let mut cfg = SingerSinkConfig::new("target-jsonl");
cfg.stream = Some("people".into());
cfg.target_config = serde_json::json!({ "destination_path": "./out" });
let sink = SingerSink::new(cfg)?;
Pipeline::new(source, &sink).run().await?;
# Ok(()) }
```

## Preflight (`faucet doctor`)

`check()` verifies the target executable resolves and its config can be written
to a private temp file. It does not run the target — Singer targets have no
side-effect-free probe mode.

## Capabilities

The crate exports `DESCRIPTOR` (RFC 0013): write modes `append`, `upsert` and `overwrite`. `upsert` hands `key` to the external target as `key_properties`, which faucet cannot vouch for, so the sink does **not** claim the keyed-upsert guarantee (`delivery: exactly_once` cannot rely on it) and never reports key deduplication. `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

Every page written to the target and every wait for its confirmation run
through the pipeline's `CallContext` (#880), once: any caller deadline ends the
wait, the target is stopped, and — as for any other target failure — a page
not yet confirmed fails the run. Spawning the target does not block the
runtime: a transient `Text file busy` retry waits through the same context.
`flush_timeout_secs` and the stdin write timeout are unchanged.

## How it is built

The sink runs on the family-neutral sink driver (RFC 0014): `SingerDriver`
implements `faucet_core::driver::SinkDriver` — spawn the target, send
`SCHEMA` / `RECORD` lines, confirm at flush — and `StagingDriver` for
`write_mode: overwrite`: stage fixes the run's table version, publish
confirms the records and sends `ACTIVATE_VERSION`, discard stops the target
without activating. The overwrite leaves no staging object, so the staging
probe answers "unknown". `SingerSink` wraps it in a `DriverSink`, which
derives the capabilities (lowering the keyed-upsert guarantee to
at-least-once, since the target owns convergence) and serves the write paths
with row accounting. Every write and confirmation is a call through the
run's call context (op labels `write`, `confirm`). The public type and config
are unchanged.

## License

Licensed under either of Apache-2.0 or MIT at your option.
