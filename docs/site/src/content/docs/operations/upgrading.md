---
title: "Upgrading faucet safely"
description: "A resumable pipeline keeps its position between runs — a replication bookmark, a CDC position (a Postgres LSN, a MySQL binlog file/offset, a MongoDB resume token), an…"
---

A resumable pipeline keeps its position between runs — a replication
bookmark, a CDC position (a Postgres LSN, a MySQL binlog file/offset, a
MongoDB resume token), an exactly-once watermark — in its `state:` store.
That position outlives the release that wrote it, so every upgrade reads state
an older faucet wrote. If the new release misread it, the pipeline would
restart from the beginning (duplicating everything downstream) or skip a range
(losing it), and the run would still be green.

faucet makes that boundary explicit: every stored position is **versioned**,
and a value the running release cannot read is **refused, never guessed**.

## What is stored

Each bookmark is written inside an envelope that names the connector owning
its shape and that connector's shape version:

```json
{
  "faucet_state": 1,
  "owner": "postgres-cdc",
  "schema": 0,
  "data": { "last_lsn": "0/16B3748" }
}
```

- `faucet_state` — the envelope version.
- `owner` — the source kind whose shape `data` is.
- `schema` — that source's bookmark-shape version. It only changes when a
  release changes the shape, and that release ships a migration.
- `data` — the bookmark itself; under `delivery: exactly_once` the
  exactly-once wrapper (`{"__faucet_eo": 1, "bookmark": …, "seq": …}`) with the
  bookmark inside it.

## What happens on the first run after an upgrade

| Stored value | What the run does |
|---|---|
| a bare value from a release before versioning | reads it as schema 0 of the row's source — no rewrite needed first — and stores it in the envelope at the next bookmark |
| an envelope at the source's current schema | reads it as-is |
| an envelope at an **older** schema | the source migrates it forward, then resumes; the migrated value replaces the old one at the next bookmark |
| an envelope at a **newer** schema (a downgrade), a newer `faucet_state`, or another `owner` | **refuses**, before anything is read from the source |

A refusal is a typed `StateIncompatible` error naming the key, what was found
and what was expected:

```text
state 'orders::cdc' is incompatible: found 'postgres-cdc' state schema 2,
expected 'postgres-cdc' state schema 1 or older — it was written by a newer
faucet or by a different source; run the release that wrote it, or reset the
row (`faucet state reset`) after confirming where it should resume
```

Migrations are pure: nothing is written until the next page's bookmark, so a
crash between reading and writing leaves the old value valid and the next run
migrates it again.

## Before you upgrade

```bash
faucet migrate --state orders.yaml --check   # exit 0 = every key is current
faucet state show orders.yaml                # owner / schema / status per key
faucet doctor orders.yaml                    # a `state` probe per row
```

`faucet migrate --state` rewrites every row's bookmark into the current
envelope and schema ahead of the first run (`--check` only reports, and exits
non-zero when a key needs work; `--row` narrows it to one row). A key it cannot
read is listed with the reason and left untouched.

## Downgrading

A newer release may write a newer schema for a source. Rolling back past that
release makes the older binary refuse the state instead of misreading it. Keep
a `faucet state export` from before the upgrade if a rollback is possible:

```bash
faucet state export orders.yaml -o before-upgrade.json
# … upgrade, run, decide to roll back …
faucet state import orders.yaml before-upgrade.json --overwrite --yes
```

### The `faucet serve` history database

The run-history database (`--history`) carries a schema version and the
oldest version that can still read it. An upgraded server migrates it in
place at startup (adding columns, never dropping any). A migration that only
adds leaves the readable floor alone, so an older server can be rolled back
onto the database; only a migration an older server cannot read past raises
the floor, and then the older server refuses to start and names both
versions. The stamps only ever rise, so an older member of a rolling upgrade
never lowers them. Take a backup before upgrading a server so a rollback
has something to restore — see [Backing up the server database](/faucet-stream/operations/backup/).

Run-history schema v11 installs a database check for new tenant runs. Upgrade
tenant submission and administration endpoints together. Let tenant deletions
finish and stop legacy tenant administration and background writers, including
schedule and feed services and startup notification resealing, before the
migration. Once the first upgraded server migrates the database, older workers
can finish existing runs. Their tenant submissions and writing DLQ replays fail
until those servers are upgraded. Rolling back the binary alone does not
restore tenant submission on a v11 database.

### Registered pipeline templates without a `name:`

A pipeline template registered without a `name:` now runs under its template
id (state keys `{id}::{row}`). Earlier releases ran it as `serve` (on a
server) or `pipeline` (`faucet template run`), so every unnamed template
shared one namespace. After the upgrade such a template starts from an empty
bookmark: give it the old `name:` (`serve` or `pipeline`) in a new version to
keep reading its old state, or move the keys with `faucet state export` /
`import`.

## Clusters (`faucet serve --cluster`)

Members of one cluster share the state store, and during a rolling upgrade
old and new members run side by side. Every member advertises the newest state
format it reads; while any live member predates versioning, the others keep
writing bare values it can read, and refuse to run a pipeline whose source
bookmark shape is past schema 0 (an old member would misread it). Once the
last old member is gone, the envelope is written again. Nothing to configure.

Execution pools (#957) follow the same rule: every member advertises the pools
it serves, and a member that advertises none (a release without pools) would
claim any pending run. While one is live, a submission to a pool other than
`default` is refused with `422` naming that member; `default` runs are
unaffected. Finish the upgrade before starting replicas with `--pool`, and do
not roll a replica back below that release while runs in other pools are
pending. The run-history schema moves to version 7 (an added `pool` column);
the previous release still reads it.

Run and shard leases are written on the history database's clock from the
release that advertises `db_clock_leases`. Until every member runs it, a run or
shard owned by a member without it (whose lease came from that member's own
clock) gets one extra lease TTL before a new member reclaims it, so a dead old
member's runs fail over up to `--lease-ttl-secs` later during the upgrade. An
old member reclaiming a new member's run still compares on its own clock, as
before; that lasts only until the upgrade finishes. The run-history schema
moves to version 10 (an added `clock_offset_ms` column); version 9 binaries
still read it.

From the same release a sharded run is split in one owner-fenced transaction.
A release before it splits without the fence, so during a rolling upgrade a run
whose split is retried by an old member after a new one already split it (a
stalled coordinator whose run was reclaimed) can still get shard rows from two
plans. It needs a coordinator stalled for longer than the lease TTL, and ends
when no old member is left.

## Guarantee and how it is tested

- A golden fixture of every source's released bookmark shapes — bare, in the
  envelope, and inside the exactly-once wrapper — is checked by CI on every
  change (`crates/source/*/tests/state_compat.rs`,
  `crates/conformance/tests/compat_state_format.rs`). A fixture is never edited
  to make a test pass; a shape change ships a migration instead.
- The reliability suite drives a real `Pipeline::run` from a legacy bookmark
  through a migration and asserts it resumes with no gap and no duplicate
  (`reliability_state_migration.rs`), and asserts a newer schema or another
  owner is refused before the source is read.
- `mongodb-cdc` shipped the first real migration (schema 0 → 1: the
  invalidate flag became explicit); its integration test resumes a pipeline
  from a released schema-0 bookmark against a live replica set.
- `rest` moved to schema 1: an incremental (or windowed) source with several
  `requests:` entries keeps a bookmark per entry (`{"requests": {...}}`), and
  a schema-0 bookmark becomes every entry's start. An older release refuses
  every REST bookmark written at schema 1, so rolling back needs
  `faucet state reset` for those rows. Frozen fixtures:
  `crates/source/rest/tests/fixtures/requests-bookmark-*.json`.
