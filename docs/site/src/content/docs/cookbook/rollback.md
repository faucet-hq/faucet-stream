---
title: "Undoing a run (faucet rollback)"
description: "A load that should not have happened — a bad deploy, a wrong parameter, a corrupt upstream extract — is usually cleaned up under pressure with hand-written SQL. faucet rollback…"
---

A load that should not have happened — a bad deploy, a wrong parameter, a
corrupt upstream extract — is usually cleaned up under pressure with
hand-written SQL. `faucet rollback` undoes exactly what one run wrote, and
rewinds the row's bookmark so the next run re-reads it.

```bash
faucet run      pipeline.yaml                 # prints each row's run id
faucet rollback pipeline.yaml --list           # the undoable runs
faucet rollback pipeline.yaml --run <id> --dry-run
faucet rollback pipeline.yaml --run <id>
faucet rollback pipeline.yaml --run <id> --force   # restore keys a later run changed too
```

## Making runs undoable: the `rollback:` block

```yaml
rollback:
  journal: true         # before-images for upsert / delete runs (default true)
  keep_previous: true   # keep the table an overwrite replaces (default true)
  retain: 10            # undoable runs kept per row (default 10)
```

With the block present, every real root run of a rollback-capable sink
(`postgres`, `sqlite`, `mysql` in column mode):

- stamps the **run-id column** (`_faucet_run_id`; `metadata_columns` gains
  `run_id` automatically if you did not list it);
- **journals** the before-image of every key an upsert or delete touches, in
  the **same transaction** as the write (`_faucet_run_journal`), so the
  journal can never disagree with the data;
- **keeps the replaced table** of an overwrite as `<table>__faucet_prev`;
- writes a **pre-run marker** into the row's state store: the bookmark and the
  exactly-once watermark *before* the run.

The block needs a durable `state:` (`file` / `redis` / `postgres` — the
marker lives there) and is refused at load time for a sink that cannot undo
its writes or when `metadata_columns` is disabled. Only the last `retain` runs
per row stay undoable; older journals and markers are dropped as new runs
**succeed** — a failing run never evicts an undoable one (and stays undoable
itself, so its partial writes can be removed). A run of failures is capped at
`2 × retain + 1` retained runs.

## What a rollback does, per write mode

| Run wrote with | Undo |
|---|---|
| `append` | `DELETE … WHERE _faucet_run_id = <run>` — only this run's rows go |
| `upsert` / `delete` | keys the run **created** are deleted; keys it **changed or deleted** get their journaled before-image written back |
| `overwrite` | the kept `<table>__faucet_prev` is swapped back in (one transaction, or one atomic `RENAME` on MySQL) |

Then, and only if the destination was undone, the row's **bookmark** is reset
to its pre-run value (or cleared) and, for an exactly-once row, the sink's
**commit token** is rewound — so the next run re-reads exactly the window that
was undone instead of skipping it. The run's journal rows and marker are then
dropped.

When the sink finds nothing of the run — the table does not exist, or no row
carries the run id, typically because the sink config changed since (a renamed
table, a different database URL) — nothing is rewound: the report says
`applied: false` with a note, and the bookmark, watermark and marker stay as
they were, so fixing the config and running the rollback again still works.

The undo and the rewind are recorded in the run's marker as they happen, so a
rollback that fails after the destination undo committed (a state-store
timeout, a dropped `POST /v1/runs/{id}/rollback`, Ctrl-C) is finished by
running it again: the retry sees the undo was applied and completes the
bookmark and watermark rewind instead of reporting that nothing was found.

Undo is per dataset and **all-or-nothing per dataset**: a matrix run that
wrote several tables is undone one row at a time (`--row`), each in one
transaction where the backend allows it.

A pending undo blocks subsequent runs of the same invocation in its configured
state store, even if those runs disable `rollback:`. Retry the rollback named
in the refusal. The block remains until both the bookmark and any sink
watermark are settled. Upgrade all writers that share this scope before
relying on the block. Older releases can continue past a pending undo.
During recovery, keep the invocation ID and state store fixed, and quiesce
older writers and administrative state edits.

## The conflict guard

A key that a *later* run changed since (its `_faucet_run_id` no longer matches)
is a **conflict**: restoring it would clobber newer data. Without `--force`
the whole dataset is left untouched and the command exits with the conflict
count:

```
rollback BLOCKED: run 019… on row 'orders' (sqlite sqlite:///mirror.db#orders, upsert mode)
  delete 3 key(s) the run created, restore 12 before-image(s)
  2 key(s) were changed by a later run
  note: 2 key(s) were changed by a later run; pass --force to restore them anyway
```

For an overwrite the check is whole-table: if the target no longer holds this
run's rows, a later overwrite replaced them, and the kept copy is that run's
input — not yours.

A key the run changed that a later journaled run then **deleted** is a
conflict too: restoring its before-image would resurrect a row someone removed
on purpose. This holds for a later run of any pipeline or matrix row that
writes the same table with `rollback.journal` on, not only this row's own
later runs. A delete made outside faucet, by a run without the journal, or
whose journal rows another row's `retain` has already pruned cannot be
detected.

### Rolling back a run that is not the newest

Undoing a run also rewinds the bookmark (and the exactly-once watermark) to
where they stood before it, so the next run re-reads what was undone. When
later runs followed, that rewind would make the next run re-read and re-write
their data too. So rolling back any run but the newest retained one is
refused, the report naming the later runs:

```
rollback BLOCKED: run 019…a on row 'orders' (sqlite sqlite:///mirror.db#orders, append mode)
  later runs: 019…b, 019…c
  note: 2 later run(s) wrote this destination since (019…b, 019…c); roll those back first (newest first), or pass --force to undo only this run's rows and leave the bookmark where the later runs put it
```

Roll back newest first, or pass `--force` to undo only that run's destination
changes: the bookmark and watermark then stay where the later runs left them,
so the undone rows are not read again.

## Over HTTP and in the console

`POST /v1/runs/{id}/rollback` undoes one invocation of a run submitted to
`faucet serve` (`{invocation_id?, row?, config?, dry_run, force}` — the
config is taken from the stored run when the server keeps it, otherwise pass
it). Admin-only (`Rollback` permission), audited as `run.rollback`
(`run.rollback.resume` when it carries `resume`). The web
console's run detail page shows each invocation's run id and a **Roll back…**
panel with the same dry-run / force controls.

Rolling back a run that a [feed](/faucet-stream/cookbook/feeds/#rolling-back-a-delivery-run)
delivery started undoes the destination only. The feed keeps its position,
the delivery is paused, and the report's `note` says whether resuming
redelivers the events or which event to replay from.

## Interrupted rollbacks

A rollback undoes the destination and then rewinds the bookmark (and the
exactly-once watermark). If the process dies between the two, the marker of the
run in the state store keeps an `undo` record, and every later run of the row,
every other rollback of it and every run that writes the same scope is refused
until it is finished, so the bookmark is never left past rows that were undone.

What finishes it:

- **The next run of the row.** Holding the row's own lease, before it reads the
  bookmark or builds a source, it completes the interrupted rollback exactly as
  it was requested: `--force` only if the original request carried it, and only
  against the same sink settings (kind, destination, write mode, key, column
  mapping, scope). A marker written by an older release, one whose sink settings
  changed since, one that failed five times, and one belonging to another row are
  left to a person: the run is refused with the usual message. Runs derived for
  backfill, mirror snapshots, verify repairs, DLQ replays, and members of an
  overwrite group, are always refused rather than completed.
- **`faucet rollback config.yaml --resume`** (`--row` to pick a row) finishes
  every interrupted rollback of the config, whatever the reason a run would not.
  `--list` marks the interrupted ones: "the next run finishes it", or "needs
  manual resume" for a marker an older release wrote.
- **`faucet serve`.** Each rollback it starts is remembered in the run history
  (`rollback_intent:<run>`, at most 1000 open) before it begins. A clustered
  server finishes the open ones at its next lease tick from the run's stored
  config, as `system`, under the run's tenant, audited as `run.rollback.resume`
  with both the original requester and the resumer. A single server stores no
  config (it would keep possibly literal credentials in the history for as long
  as the intent lives), so it only reports: `/readyz` shows `rollbacks_pending`,
  the `FaucetServeRollbackPending` alert fires after 15 minutes, and the console
  shows a banner to admins. Finish them with `faucet rollback --resume`, or
  repeat `POST /v1/runs/{id}/rollback` with `"resume": true` and the run's
  `config`. At 1000 open ones a new rollback is refused (`503
  rollback_intents_full`); none is ever dropped to make room.

Every step is safe to repeat. A sink that has undone a run writes a
**tombstone** in the same transaction as the undo; a repeat of the undo answers
from it, applied, with the first undo's counts and without touching the
destination, even when the kept previous table is gone (an overwrite) or the
journal was cleared (an upsert). The bookmark and watermark are put back to
absolute values from the marker. MySQL swaps tables with auto-committing DDL, so
its overwrite undo brackets the swap with an `undoing` row committed first and
the `undone` row after it, and a retry reads the tables to see where it
stopped; MySQL needs InnoDB tables, as the sink does everywhere. The tombstone
rows live in `_faucet_run_journal` and are removed when the run is forgotten; an
older release's cleanup leaves at most one small row per rolled-back run behind.

A sink plugin that implements `rollback_run` must make a repeat safe: either
the same answer, or "nothing found" (the older inference still applies to it).

## Limits

- Rollback covers the SQL sinks in column mode. A JSON/JSONB-column sink,
  files, queues and warehouses are not undoable (the block is refused at load
  time for them).
- Rows a run quarantined into the DLQ are not touched.
- Fan-out child rows are stamped but not journaled; undo applies to root rows.

See also: [`faucet verify`](/faucet-stream/cookbook/verify/) to prove the destination matches the
source after an undo, and [Upsert / mirror tables](/faucet-stream/cookbook/upsert/) for the
write modes above.
