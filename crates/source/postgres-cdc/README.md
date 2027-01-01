# faucet-source-postgres-cdc

[![Crates.io](https://img.shields.io/crates/v/faucet-source-postgres-cdc.svg)](https://crates.io/crates/faucet-source-postgres-cdc)
[![Docs.rs](https://docs.rs/faucet-source-postgres-cdc/badge.svg)](https://docs.rs/faucet-source-postgres-cdc)
[![MSRV](https://img.shields.io/badge/dynamic/toml?url=https%3A%2F%2Fraw.githubusercontent.com%2Ffaucet-hq%2Ffaucet-stream%2Fmain%2FCargo.toml&query=%24.workspace.package%5B%27rust-version%27%5D&label=MSRV&color=blue)](../../../Cargo.toml)
[![License](https://img.shields.io/crates/l/faucet-source-postgres-cdc.svg)](https://github.com/faucet-hq/faucet-stream#license)

PostgreSQL **change-data-capture (CDC)** source for the [faucet-stream](https://github.com/faucet-hq/faucet-stream) ecosystem. Subscribes to a Postgres logical-replication slot via the built-in `pgoutput` plugin and emits each row-level change — `INSERT` / `UPDATE` / `DELETE` / `TRUNCATE` — as a JSON change event, in transaction order.

Reach for it when you want to stream live mutations out of an operational Postgres database into any faucet-stream sink — a warehouse, a queue, a search index, a file — without polling, triggers, or touching the application. Replication position is persisted to any `faucet-core` `StateStore`, so pipelines resume exactly where they left off across restarts: no gap, no loss.

## Feature highlights

- **Real CDC, not polling** — reads the write-ahead log directly through logical replication; no `updated_at` columns, triggers, or query load on the source tables.
- **Transactionally consistent** — each transaction is buffered in memory and flushed to the sink only on `COMMIT`, so a sink never sees half a transaction.
- **Resumable across restarts** — the connector overrides `state_key()` / `apply_start_bookmark()`; the durable LSN bookmark survives process crashes and restarts.
- **Effectively-once delivery** — `supports_exactly_once()` is `true`; pair with an idempotent sink (`postgres`, `mysql`, `mssql`, `sqlite`, `iceberg`, `bigquery`, `kafka`, `snowflake`, `redis`, `mongodb`, `spanner`, `databricks`, `oracle`) under `delivery: exactly_once`.
- **Snapshot → CDC handoff** — implements `capture_resume_position()` so `faucet replicate` can bulk-snapshot a table and hand off to CDC with no gap and no duplicate.
- **Crash-safe WAL feedback** — the advertised `confirmed_flush_lsn` advances *only* from a durably-persisted bookmark, so Postgres never recycles WAL for changes the consumer hasn't committed.
- **TLS-capable** — `prefer` / `require` / `verify_ca` / `verify_full` modes for the replication connection (the default `from_url` honours the connection URL's `sslmode`).
- **Type-aware decoding** — booleans, integers, floats (`NaN`/`Infinity` as a counted `null`), `numeric` and `money` (exact precision), `bytea` (base64), `json`/`jsonb`, and 1-D scalar arrays decode to native JSON; everything else is preserved as raw Postgres text.
- **OOM and WAL safety valves** — `max_staged_records` bounds a single in-progress transaction; `idle_timeout`, `max_messages` and `max_cycle_duration` (default 5 minutes, so a cycle ends even under steady writes) bound a fetch cycle.

## Installation

```bash
# As a library:
cargo add faucet-source-postgres-cdc

# In the CLI (opt-in connector feature):
cargo install faucet-cli --features source-postgres-cdc
```

## Postgres setup (one-time)

**PostgreSQL 14 or newer is required**: the replication stream is opened with
the pgoutput `messages` option, which PostgreSQL 13 and older reject.
`faucet doctor` reports the server version as a `server_version` probe.

Logical replication is off by default and requires a server restart to enable. Run this once as a superuser before pointing faucet at the database:

```sql
-- 1. Enable logical decoding (requires a Postgres restart afterwards).
ALTER SYSTEM SET wal_level = 'logical';
ALTER SYSTEM SET max_replication_slots = 4;   -- ≥ number of concurrent slots
ALTER SYSTEM SET max_wal_senders     = 4;     -- ≥ number of concurrent streams
-- → restart Postgres now

-- 2. The connecting role must have the REPLICATION attribute.
ALTER ROLE faucet WITH REPLICATION;

-- 3. Create a publication selecting the tables you want to capture.
--    (faucet does NOT create publications — that is a DBA concern.)
CREATE PUBLICATION faucet_pub FOR TABLE public.users, public.orders;
-- or:  CREATE PUBLICATION faucet_pub FOR ALL TABLES;

-- 4. RECOMMENDED: capture a full row pre-image on UPDATE/DELETE.
--    Without this, `before` is null on UPDATE and a DELETE carries only
--    the primary-key columns.
ALTER TABLE public.users  REPLICA IDENTITY FULL;
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

The **replication slot** is created automatically on first run when `create_slot_if_missing: true` (the default). The **publication** must already exist — faucet never creates one.

> `REPLICA IDENTITY FULL` writes the whole old row into the WAL on every update/delete, increasing WAL volume. The default (`DEFAULT` = primary key only) is fine if you don't need the `before` image of changed columns.

## Quick start

```yaml
# pipeline.yaml — faucet run pipeline.yaml
version: 1
pipeline:
  source:
    type: postgres-cdc
    config:
      connection_url: postgres://faucet:faucet@localhost:5432/appdb
      slot_name: faucet_slot
      publication_name: faucet_pub
      create_slot_if_missing: true
      idle_timeout: 30
  sink:
    type: file
    config:
      path: ./changes.jsonl
      if_exists: append
  state:
    type: file
    config:
      path: ./state
```

```bash
faucet run pipeline.yaml
```

Each fetch cycle drains pending changes and stops once the stream has been idle for `idle_timeout` seconds, or at the first transaction boundary after `max_cycle_duration` (default 300 s). The slot's `confirmed_flush_lsn` advances at the start of the next cycle, from the bookmark this one persisted — so the bound is what keeps a busy primary's `pg_wal` from growing without limit. A cycle in which the published tables see no commits still records the server's sent position (from its keepalives) as the bookmark, so write traffic on unpublished tables does not pin WAL either. Re-running resumes from the persisted bookmark. `faucet mirror` starts the next cycle straight away; under `faucet schedule` the next tick resumes from the bookmark; a one-shot `faucet run` (or a `faucet serve` run) ends when the cycle does. For a continuously-running mirror use `faucet mirror`.

## Configuration reference

### Core

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `connection_url` | string | — *(required)* | Postgres connection URL. The crate internally upgrades it to `replication=database` — you do **not** add that yourself. Percent-encoded user, password and database name are decoded (`p%40ss` is `p@ss`), and `?user=` / `?password=` / `?dbname=` query parameters are honoured; `?host=` / `?hostaddr=` / `?port=` are refused (name them in the URL authority), as are TLS parameters other than `sslmode` / `sslrootcert` / `sslcert` / `sslkey` (and their `ssl-mode` / `ssl-root-cert` / `ssl-ca` / `ssl-cert` / `ssl-key` spellings). Redacted in logs/`Debug`. Under `faucet serve`, credentials, host, port, database and certificates come from the URL only: `PGPASSWORD`, the password file (`~/.pgpass` / `PGPASSFILE`), `PGHOST`, `PGPORT`, `PGDATABASE` and `PGAPPNAME` are not read; a URL with no user is refused while `PGUSER` is set, as is one with no client certificate while `PGSSLCERT` / `PGSSLKEY` is set, no root certificate while `PGSSLROOTCERT` is set, or no `options` while `PGOPTIONS` is set (`PGSSLMODE` still applies). Elsewhere (`faucet run`, a library) the `PG*` variables and the password file fill what the URL leaves out, as with libpq. |
| `slot_name` | string | — *(required)* | Logical replication slot. Must match `[a-z0-9_]{1,63}` (lowercase letters, digits, underscores; ≤ 63 chars). |
| `publication_name` | string | — *(required)* | Existing publication that selects which tables are replicated. |
| `create_slot_if_missing` | bool | `true` | Create the slot as a logical/`pgoutput` slot on first connect if it doesn't exist. |
| `slot_type` | enum | `permanent` | Only `permanent` is accepted. `temporary` is **refused at config load**: a temporary slot is dropped with the session that creates it, before replication can start on its own connection. See [Slot lifecycle](#slot-lifecycle). |
| `start_lsn` | string? | `null` | One-time starting-LSN override (e.g. `"0/16A4F88"`). Ignored when a state-store bookmark exists — the bookmark wins. With neither set, replication starts from the slot's `confirmed_flush_lsn`. |
| `proto_version` | u32 | `1` | pgoutput protocol version. Only `1` is supported in this release (`validate` rejects anything else). |

### Reliability & flow control

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `idle_timeout` | seconds | `30` | Stop the current fetch cycle after this long with no new replication message. Must be `> 0`. |
| `max_messages` | usize? | `null` | Optional cap on change events drained per fetch call. Checked **after each COMMIT**, never mid-transaction — a transaction larger than the cap still emits atomically. |
| `max_cycle_duration` | seconds | `300` | End the fetch cycle at the first transaction boundary after this long, even while changes keep arriving, so the next cycle advances the slot. `0` = no bound (a cycle then ends only on `idle_timeout` / `max_messages`; under steady writes it never ends and the slot pins WAL). |
| `max_staged_records` | usize? | `1000000` | Max change records buffered for a **single in-progress transaction** before the run aborts with a typed `FaucetError::Source`. `null` = unbounded. The OOM safety valve for huge bulk transactions — see [Transactional consistency](#transactional-consistency). In a config submitted to `faucet serve` it may be 1 to 1,000,000; `null` and `0` are refused. |
| `status_update_interval` | seconds | `10` | Standby Status Update (keepalive) cadence. Must be **strictly less than** `idle_timeout` and well under the server's `wal_sender_timeout` (default 60 s). |
| `tcp_keepalive` | seconds | `60` | Accepted for compatibility and **ignored**: the replication client sets no socket keepalive (a non-default value logs a warning). A dead replication connection is detected through `status_update_interval` and the server's `wal_sender_timeout`. |
| `max_buffered_events` | usize | `100000` | Replication events read ahead while the pipeline writes a page, so status updates keep flowing and a long sink write does not hit `wal_sender_timeout`. Past this many buffered events reading pauses until the pipeline catches up. |
| `max_buffered_bytes` | usize | `268435456` | Byte bound (decoded change data) on the same read-ahead buffer; reading pauses at whichever limit is reached first. This memory is in addition to `max_staged_records` — lower it for tables with very wide rows. |
| `on_slot_mismatch` | `fail` \| `warn` | `fail` | What a run that **resumes from a durable bookmark** does when the replication slot no longer matches it: the slot is missing (it would be silently recreated at the current LSN, skipping the changes in between) or its `confirmed_flush_lsn` is ahead of the bookmark (the changes between cannot be replayed from this slot). `fail` raises an error naming the slot and both positions — re-snapshot the destination if the slot was dropped or replaced. `warn` logs it and continues from the slot; use it only after restoring the state store from a backup while the destination and the slot are intact. A `slot_type: temporary` slot is recreated at the current position each run, so under `fail` its resume is accepted only when the bookmark is at or past that position and refused (naming the temporary slot) when behind; use `slot_type: permanent` for resumable runs, or `warn` to accept the gap. Not applied to a first run, a `start_lsn` override, or `faucet mirror`'s position capture, which creates the slot. |
| `slot_acquire_retries` | u32 | `10` | Retries when the slot is still **active** (held by a not-yet-released prior connection) on a rapid restart. The pre-stream slot advance retries, and `START_REPLICATION` is held until `pg_replication_slots.active` is false, with exponential backoff (250 ms, doubling, capped at 4 s). `0` = fail fast. |
| `batch_size` | usize | `1000` | Records per page. Committed transactions are coalesced into one page until it holds `batch_size` records or `status_update_interval` passes; a transaction is never split, so one larger than `batch_size` still emits as one page. A commit with no captured rows only moves the bookmark. **`0` = no batching**: accumulate every transaction in the run window into a single trailing page (for tests/snapshot-style runs only). |

### TLS (`tls`)

| `mode` | Extra config | Description |
|--------|--------------|-------------|
| `from_url` | *(none)* | **Default.** Use the `sslmode` / `sslrootcert` of `connection_url` for both the control-plane and the replication connection (`allow` / `prefer` map to `prefer`). Without an `sslmode` the connection is plaintext and a warning is logged. |
| `disable` | *(none)* | Plaintext. Credentials and WAL travel unencrypted (a warning is logged). |
| `prefer` | *(none)* | TLS when the server offers it, plaintext otherwise; the certificate is not verified (open to downgrade). An explicit mode beside a URL `sslmode=prefer` wins. |
| `require` | *(none)* | Require TLS, but do not verify the server certificate. |
| `verify_ca` | `ca_path?` | Require TLS and verify the certificate chain against `ca_path` (or the system roots when omitted). |
| `verify_full` | `ca_path?` | Require TLS and verify both the certificate chain **and** the hostname. |

```yaml
# Verify the full chain + hostname against a custom CA bundle
tls:
  mode: verify_full
  ca_path: /etc/ssl/certs/rds-ca.pem
```

> Use `verify_full` (or `?sslmode=verify-full` in the URL) in any production / cross-network deployment — `disable` sends database credentials and all WAL data in the clear, and `require` does not authenticate the server. An explicit `tls.mode` that contradicts the URL's `sslmode` is refused at startup. `check()` (`faucet doctor`) connects with the same TLS policy as replication.

## Output record schema

Every change event is one JSON object:

```json
{
  "op":     "insert",
  "schema": "public",
  "table":  "users",
  "lsn":    "0/16A4F88",
  "ts_ms":  1779019200000,
  "before": null,
  "after":  { "id": 42, "name": "Ada", "email": "ada@example.com" }
}
```

| Field | Description |
|-------|-------------|
| `op` | One of `insert` / `update` / `delete` / `truncate`. |
| `schema` | Source schema name (e.g. `public`). |
| `table` | Source table name. For a change to a partitioned table this is the **leaf partition** pgoutput reports (unless the publication sets `publish_via_partition_root = true`). |
| `partition_root` | Present only on a change to a leaf partition: the partitioned table it belongs to, as `schema.table` (e.g. `public.parted`). A multi-table `faucet mirror` routes the change by it, because discovery lists the partitioned table rather than its partitions. |
| `lsn` | The `commit_lsn` of the enclosing transaction. |
| `ts_ms` | Unix-epoch milliseconds, derived from the COMMIT timestamp. |
| `before` | Row image **before** the change. Always present on `delete`; present on `update` only when the table is `REPLICA IDENTITY FULL`; otherwise `null`. |
| `after` | Row image **after** the change. Present on `insert` and `update`; `null` on `delete` and `truncate`. |

- A `truncate` emits one record per truncated relation with `before = after = null`.
- **Unchanged TOAST:** Postgres elides large out-of-line values whose stored copy wasn't rewritten. Such columns are dropped from `before`/`after` and their names are recorded in `before.__unchanged_toast__` / `after.__unchanged_toast__` (a JSON array of column names) — meaning "this row image is partial: these columns still hold their previous value at the source."

  `__unchanged_toast__` is a **reserved key that is part of the emitted record**: it is an ordinary field in the row image of the raw envelope, so a consumer reading the envelope sees it. The `cdc_unwrap` transform is the exception: it strips the marker from the flat row (for both updates and deletes), because it is envelope metadata rather than a column and would otherwise reach an upsert sink as a literal `__unchanged_toast__` column. You therefore don't need a `drop` transform after `cdc_unwrap`.

  **A partial update row must not reach an upsert sink as-is**: MongoDB / Elasticsearch replace the whole document, and the SQL sinks bind `NULL` for a column another row in the page carries — either way the elided value is lost. So `cdc_unwrap` fills each elided column from the `before` image (which carries it under `REPLICA IDENTITY FULL`) and, when the `before` image has no copy (the default replica identity), **fails the run** naming the table and columns (`on_partial_row: fail`, the default). Mirror a table with large `text`/`jsonb`/`bytea` columns with `ALTER TABLE … REPLICA IDENTITY FULL`. That only affects WAL written afterwards: a partial update already captured keeps failing every rerun (the position does not advance past a failed page), so get past it with `on_partial_row: pass` for one run — an upsert sink then replaces or nulls the elided columns of those rows — or by dropping the slot and resnapshotting. Set `on_partial_row: pass` only when the sink appends (a change log) or merges column-wise. To inspect partial rows, read the envelope without `cdc_unwrap`. The name is exported as `faucet_source_postgres_cdc::stream::UNCHANGED_TOAST_FIELD` for programmatic consumers.

### Column type mapping

Values arrive in Postgres text form and are decoded by column type OID:

| Postgres type | JSON |
|---|---|
| `bool` | `true` / `false` |
| `int2` / `int4` / `int8` | number |
| `float4` / `float8` (finite) | number |
| `float4` / `float8` `NaN` / `±Infinity` | a `null` counted in the run summary (`non_finite`) |
| `numeric` | string (exact precision; `NaN` / `±Infinity` a counted `null`) |
| `money` | string, the exact amount (`"1234.50"`), whatever the server's `lc_monetary` locale — the number of fractional digits the locale prints is read from the server once per run (`SELECT 1::money`), so a three-digit currency such as KWD (`1.234`) is not mistaken for a thousands separator |
| `json` / `jsonb` | the document, a number a JSON value cannot hold exactly kept as a string of its digits |
| `bytea` | base64 string |
| `json` / `jsonb` | parsed JSON value |
| 1-D arrays of the above scalar types (`int4[]`, `text[]`, `uuid[]`, …) | JSON array, decoded element-by-element (`NULL` elements → `null`) |
| `date`, `timestamp`, `timestamptz` | string, spelled as the `postgres` query source spells it: `timestamptz` as RFC 3339 in UTC with six fraction digits (`…T12:34:56.000000Z`), `timestamp` as `…T12:34:56.000000`, `date` as `YYYY-MM-DD`; `infinity`, BC dates and years past 9999 keep the server's text. A non-ISO `DateStyle` fails the run |
| `time` | string, `HH:MM:SS.ffffff` as the query source spells it (`24:00:00` stays `24:00:00`) |
| `uuid` and anything else | string (raw Postgres text) |

Multi-dimensional arrays, ranges, composites, and enums fall back to the raw Postgres array/text string.

## Examples

### CDC → Postgres mirror, effectively-once + upsert

Stream changes into a target table with idempotent upserts. Pair with the `cdc_unwrap` transform so the envelope's `op` becomes a normalized `__op` marker the upsert sink can act on.

```yaml
version: 1
delivery: exactly_once          # CDC source + idempotent sink + state, no DLQ
pipeline:
  source:
    type: postgres-cdc
    config:
      connection_url: ${env:SOURCE_PG_URL}
      slot_name: mirror_slot
      publication_name: mirror_pub
      tls: { mode: require }
  transforms:
    - type: cdc_unwrap          # flatten {op,before,after} → row + __op
  sink:
    type: postgres
    config:
      connection_url: ${env:TARGET_PG_URL}
      table: users
      auto_map: true
      write_mode: upsert
      key: [id]
      delete_marker: { field: __op, values: ["d"] }
  state:
    type: postgres
    config:
      connection_url: ${env:STATE_PG_URL}
```

### Bound a large bulk transaction

Protect the process from an OOM when a single `UPDATE`/`COPY` touches millions of rows.

```yaml
source:
  type: postgres-cdc
  config:
    connection_url: postgres://faucet:faucet@db:5432/appdb
    slot_name: faucet_slot
    publication_name: faucet_pub
    max_staged_records: 500000   # abort cleanly instead of OOM-killing
    idle_timeout: 60
```

## Streaming & batching

The source overrides `Source::stream_pages` and coalesces committed transactions into pages of up to `batch_size` records (or until `status_update_interval` passes), each carrying `bookmark` = the `end_lsn` of its last transaction. The pipeline persists that bookmark to the state store after the sink flushes, so one flush and one state write cover many small transactions. Transactions are never split across pages — a transaction whose record count exceeds `batch_size` still emits as a single page.

`batch_size: 0` is the "no batching" sentinel: every committed transaction in the run window is accumulated into a single trailing page emitted at the end with the last transaction's `end_lsn` as its bookmark. Only useful for tests or snapshot-style runs.

## Resume & state

The connector overrides `state_key()` and `apply_start_bookmark()` for durable, resumable replication:

- **State key:** `postgres-cdc:<slot_name>` (e.g. `postgres-cdc:faucet_slot`). One bookmark per slot.
- **Bookmark:** the `end_lsn` (the position just past the COMMIT) of the last transaction on the page, persisted by the pipeline only **after the sink confirms** the batch flushed.
- **On resume:** `apply_start_bookmark` receives that LSN and advances the slot's `confirmed_flush_lsn` to it before streaming continues.

Configure any `faucet-core` `StateStore` — `file`, `memory`, [`faucet-state-postgres`](https://crates.io/crates/faucet-state-postgres), or [`faucet-state-redis`](https://crates.io/crates/faucet-state-redis). **A `state:` block is required** — `faucet run` / `validate` refuse a postgres-cdc row without one, because the slot's `confirmed_flush_lsn` only advances from a persisted bookmark (without one every run replays from the slot's start and WAL is retained indefinitely). A `memory` store is accepted with a warning: it only advances within one `faucet schedule` / `serve` process.

## Effectively-once delivery

`supports_exactly_once()` returns `true`, so this source qualifies for `delivery: exactly_once`. With that mode the pipeline assigns a monotonic per-transaction commit token; the sink commits the records and the token in one atomic unit, and on resume skips any transaction whose token is already committed — so a crash between sink-flush and bookmark-write can never double-apply.

The CLI enforces the full effectively-once gate at config-load time (`faucet validate` catches all four):

1. **Source** supports effectively-once — `postgres-cdc` does. ✅
2. **Sink** supports idempotent writes — one of `postgres` / `mysql` / `mssql` / `sqlite` / `iceberg` / `bigquery` / `kafka` / `snowflake` / `redis` / `mongodb` / `spanner` / `databricks` / `oracle`.
3. A **`state:`** block is configured.
4. **No `dlq:`** block (DLQ and effectively-once are mutually exclusive in this version).

Without `delivery: exactly_once` the source still delivers **at-least-once**: Postgres redelivers everything after the most recent durably-persisted `confirmed_flush_lsn` on the next `START_REPLICATION`, so a crash replays the most recent transaction rather than losing it. Make sinks idempotent or tolerant of duplicates at transaction boundaries.

## Transactional consistency

The connector buffers each transaction in full and flushes to the sink only on `COMMIT`. Partial transactions (a `BEGIN` with no `COMMIT` before `idle_timeout` / `max_messages`) are dropped and redelivered after the next `START_REPLICATION`. This keeps the output transactionally consistent — at the cost of needing each transaction to fit in one fetch cycle and in memory.

A single bulk `UPDATE`/`DELETE`/`COPY` of millions of rows therefore holds every decoded row as a `serde_json::Value` in RAM at once. `max_staged_records` (default 1,000,000) bounds it; size it to your available memory: when an in-progress transaction exceeds it, the run aborts with a typed `FaucetError::Source` instead of being OOM-killed.

The decoder **fails fast** (`FaucetError::Source`, which the pipeline restarts from the durable bookmark) rather than silently dropping data on a protocol desync — a `COMMIT` without a `BEGIN`, a second `BEGIN` while a transaction is still staged, or an unrecognised replication event. A relation whose column set changes mid-stream (an `ALTER TABLE`) is logged at `warn`; subsequent rows decode against the new descriptor.

## Slot lifecycle

| `slot_type` | Survives disconnect? | WAL retention | Cross-run resume? | Use for |
|-------------|----------------------|---------------|-------------------|---------|
| `permanent` *(default)* | Yes | Pins WAL until consumed or dropped | Yes | Production pipelines, snapshot→CDC handoff. |

A **permanent** slot keeps pinning WAL even when no consumer is connected — an abandoned slot fills `pg_wal` and can take the whole instance down. Decommission an unused pipeline by calling `PostgresCdcSource::drop_slot()` (or dropping it via `SELECT pg_drop_replication_slot('faucet_slot');` in `psql`). Permanent-slot creation logs a loud warning so the WAL-retention obligation is hard to miss. `slot_type: temporary` is refused at config load (the slot would be dropped with the control session before replication started); for a throwaway run, use a permanent slot and drop it afterwards.

## Snapshot → CDC handoff

This source implements `capture_resume_position()`: it ensures the slot exists, reads the slot's position (`confirmed_flush_lsn`, else `restart_lsn`, else the server's current WAL LSN for a slot that reports none yet) as a resume bookmark, and consumes no changes. The `faucet replicate` command uses it to anchor the CDC stream at-or-before a bulk snapshot of the table, so the combined snapshot + CDC result is a gap-free, duplicate-free mirror when paired with a `write_mode: upsert` sink.

Capture uses the permanent slot (`slot_type: temporary` is refused at config load), so WAL is retained across the snapshot. See the [replication cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/replication/) for the full handoff model.

## Crash-safe WAL feedback (durability)

The advertised `confirmed_flush_lsn` is advanced **only** from a durably-persisted bookmark (via `apply_start_bookmark`) — never from decoded WAL at commit-decode time, and never from a keepalive's `wal_end`. This guarantees Postgres is never told to recycle WAL for changes the consumer hasn't durably persisted, so a crash can never lose committed data (it replays instead).

The tradeoff: within a single long-running fetch cycle the flush LSN does not advance, so Postgres retains all WAL produced during the cycle until the next run resumes from the persisted bookmark. Run frequently enough (or keep fetch cycles short) that WAL retention stays within your disk budget.

## Config loading & schema

Load config from YAML/JSON or environment. Inspect the full JSON Schema with:

```bash
faucet schema source postgres-cdc
```

## Library usage

```rust,no_run
use std::sync::Arc;
use faucet_core::{Pipeline, state::FileStateStore};
use faucet_source_postgres_cdc::{PostgresCdcSource, PostgresCdcSourceConfig};

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let cfg: PostgresCdcSourceConfig = serde_json::from_value(serde_json::json!({
    "connection_url": "postgres://faucet:faucet@localhost:5432/appdb",
    "slot_name": "faucet_slot",
    "publication_name": "faucet_pub",
    "idle_timeout": 30,
}))?;

let source = PostgresCdcSource::new(cfg).await?;

// Pair with any Sink + a durable StateStore for resumable runs.
let state = Arc::new(FileStateStore::new("./state"));
// let pipeline = Pipeline::new(source, my_sink).with_state_store(state);
// pipeline.run().await?;
# let _ = (source, state);
# Ok(())
# }
```

## How it works

Built on the [`pgwire-replication`](https://crates.io/crates/pgwire-replication) crate for the logical-replication wire protocol; the `pgoutput` payload bytes are decoded by a hand-rolled decoder in this crate so the output record shape stays under our control. The `sqlx` Postgres driver handles slot lifecycle (create / advance / drop) and the slot-position probe. Standby Status Updates are sent every `status_update_interval` to keep the connection alive and report the flush position. A replication connection is opened at the start of each fetch cycle and closed when the cycle ends.

## Lineage dataset URI

`postgres://<host>:<port>/<db>?publication=<publication_name>`, built from the parsed connection: the port defaults to `5432`, the database is the effective one (`?dbname=` wins over the path, `postgres` when neither is set), and credentials and every other connection parameter are left out — e.g. `postgres://host:5432/app?publication=faucet_pub`.

## Feature flags

This crate has no optional features of its own; enable it in the CLI/umbrella via the `source-postgres-cdc` feature.

## Troubleshooting / FAQ

| Symptom | Likely cause & fix |
|---------|--------------------|
| `FaucetError::Config: slot_name … must contain only [a-z0-9_]` | Slot names allow only lowercase letters, digits, and underscores, ≤ 63 chars. Rename the slot. |
| `wal_level` / "logical decoding requires wal_level >= logical" | Run `ALTER SYSTEM SET wal_level = 'logical';` and **restart Postgres**. |
| `must be superuser or replication role` | The connecting role lacks `REPLICATION`. Run `ALTER ROLE <user> WITH REPLICATION;`. |
| `publication "…" does not exist` | faucet doesn't create publications. `CREATE PUBLICATION … FOR TABLE …;` first. |
| `replication slot … is active for PID …` on restart | A prior connection hasn't released the slot yet. The source retries (`slot_acquire_retries`, default 10, exp. backoff). Raise it, or wait for the old backend to exit. |
| `before` is `null` on UPDATE / DELETE carries only the key | The table isn't `REPLICA IDENTITY FULL`. Run `ALTER TABLE … REPLICA IDENTITY FULL;` to capture the full pre-image. |
| Replication connection dropped after ~60 s of silence | `status_update_interval` ≥ the server's `wal_sender_timeout`. Keep it well below (default 10 s vs 60 s). |
| Process OOM-killed during a bulk load | A giant single transaction is buffered in full. Set `max_staged_records` sized to your RAM. |
| `pg_wal` keeps growing / disk fills | A permanent slot is pinning WAL (no consumer, or fetch cycles too long). Run the pipeline more often, shorten cycles, or drop the slot via `PostgresCdcSource::drop_slot()` / `pg_drop_replication_slot(...)`. |
| Pipeline doesn't resume / replays everything | A `memory` state store across separate runs. Use `file`/`postgres`/`redis` state. |
| `proto_version must be 1` | Only pgoutput protocol v1 is supported. Remove the `proto_version` override or set it to `1`. |
| Initial changes missing | The slot is created on first fetch — changes made **before** it exists aren't replicated. Create the slot (or do a warm-up fetch) before applying writes. |
| `exactly_once` rejected by `faucet validate` | The sink isn't idempotent, no `state:` block, or a `dlq:` block is present. See [Effectively-once delivery](#effectively-once-delivery). |

## See also

- [Connector reference](https://faucet-hq.github.io/faucet-stream/reference/connectors/) · [Replication cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/replication/) · [State & resume cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/state/) · [Upsert cookbook](https://faucet-hq.github.io/faucet-stream/cookbook/upsert/)
- [faucet-source-postgres](https://crates.io/crates/faucet-source-postgres) (query-mode snapshots, not CDC) · [faucet-state-postgres](https://crates.io/crates/faucet-state-postgres) (pair as a `StateStore`) · `cli/examples/postgres_cdc_to_jsonl.yaml`

## Source lag

`Source::lag` (#733) reports **bytes**: `pg_current_wal_lsn()` minus the furthest of the slot's `confirmed_flush_lsn` and the position this run has reached. A slot that does not exist reports no lag. The query reads `pg_replication_slots` — readable by the replication role. The pipeline polls it on the first page, at most every
15 s after, and when the run ends, exporting `faucet_source_lag_*{pipeline,row,connector}`;
`faucet status --probe` and `faucet doctor` ask it from the stored bookmark,
and `sla.max_lag_*` thresholds turn it into an SLA. A failing lag query is
logged once and reported as no lag — it never fails a run.

## Capabilities

Declares `exactly_once` (deterministic replay from the LSN bookmark) and `reports_lag` (slot lag in bytes). `faucet list --json` prints the declaration.

## Timeouts, cancellation and retries

The replication connect, the slot calls (create, advance, start, drop), the catalog reads and the replication stream run through the pipeline's `CallContext` (#880): the run's deadline and cancel token end a hung connect or an idle stream promptly with an error (the pipeline has already stopped reading and flushed what it took), and the backoff between `slot is active` retries (`slot_acquire_retries`) ends early too. Each call counts as one round trip (`connect`, `slot`, `start`, `query`) in `faucet_source_roundtrips_total`. The slot's `confirmed_flush_lsn` still moves only from a persisted bookmark.

## License

Licensed under either of [Apache License, Version 2.0](https://www.apache.org/licenses/LICENSE-2.0) or [MIT license](https://opensource.org/licenses/MIT) at your option.

## Read-ahead bounds

`max_buffered_events` (1 to `usize::MAX >> 4`) and `max_buffered_bytes` (1 to `u32::MAX`) are validated. Under `faucet serve`, a caller-submitted config is held to 100,000 events and 256 MiB (`x-faucet-caller-max`).
