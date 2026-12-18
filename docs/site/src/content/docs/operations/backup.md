---
title: "Backing up the server database"
description: "faucet serve keeps everything the control plane knows in one database. By default (#1049) that is a SQLite file, $FAUCETDATADIR/history.db: ~/.faucet/history.db when…"
---

`faucet serve` keeps everything the control plane knows in one database. By
default (#1049) that is a SQLite file, **`$FAUCET_DATA_DIR/history.db`**:
`~/.faucet/history.db` when `FAUCET_DATA_DIR` is unset, and
`/var/lib/faucet/history.db` in the container image (declared as a volume) and
the Helm chart (on its PVC). `--history sqlite:<path>` or a `postgres://…` URL
chooses another store; use Postgres for several replicas or `--cluster`.

| Started with | The history | After a restart |
|---|---|---|
| no `--history` | `$FAUCET_DATA_DIR/history.db`, created (`0700`) on first start | everything below is still there |
| `--history sqlite:<path>` / `postgres://…` | that file / database | everything below is still there |
| `--history memory` | this process only | **gone** — the server warns at start, `/readyz` reports `history.persistent: false`, the console shows a banner, and policy edits are refused |

A default directory that cannot be created or written refuses to start, naming
`$FAUCET_DATA_DIR` and `--history memory`; the server never falls back to
memory on its own. Two servers on one machine need their own
`FAUCET_DATA_DIR` (or `--history`): the second one refuses to share the
default file.

What the database holds:

| Table family | What it holds | Lost without a backup |
|---|---|---|
| `faucet_serve_runs`, `_shards`, `_idem`, `_run_logs` | Run records, shard leases, idempotency claims, persisted logs | Run history; a retried keyed submission may run again |
| `faucet_serve_completion_callbacks` | Pending completion callbacks and delivery results | Undelivered completion events and delivery status |
| `faucet_serve_audit` (+ `_audit_tenants`) | The audit log | Who did what |
| `faucet_templates`, `_template_tags`, `_template_launches`, `_template_deprecations`, `_template_version_deprecations` | The template registry and its launch history | Every registered template version |
| `faucet_catalog_*` | The Data Movement Catalog (datasets, schema timelines, lineage, profiles) | Cross-run history; rebuilt only by new runs |
| `faucet_serve_changes` | Change requests and their approvals | The approval record |
| `faucet_usage` | Cost & usage records | Usage reports |
| `faucet_tenants`, `_tenant_connections`, `_connect_sessions`, `_tenant_runs`, `_tenant_state_refs` | Tenants and their **sealed** connections | Every customer's connection (they would have to reconnect) |
| `faucet_serve_schedules` | Schedules | Every schedule made in the console or API |
| `faucet_feeds`, `faucet_feed_tokens` | Feeds | Every feed made through the API with its deliveries, and the hashes of its ingest tokens |
| `faucet_policy_versions` | Server and tenant policy versions | The policy in force and its history |
| `faucet_serve_schema` | The schema version (see below) | — |

Pipeline **bookmarks are not here** — they live in each pipeline's `state:`
backend. Back that up on its own schedule.

**Feed events are not here either.** A [feed's](/faucet-stream/cookbook/feeds/)
events, delivery positions, dedupe keys and gaps live in its feed store. With
a SQLite history the default store is a second file, `feeds.db`, beside
`history.db`; with a Postgres history it is the `faucet_feed_*` tables of the
same database (`faucet_feed_events`, `faucet_feed_heads`,
`faucet_feed_deliveries`, `faucet_feed_dedupe`, `faucet_feed_gaps`,
`faucet_feed_meta`), which the `faucet_*` pattern below already covers. A
store defined with `--feed-store` is wherever its URL points. Back the feed
store up together with the history.

## The vault key is part of the backup

Tenant connections, tenant notification settings, and a feed's sealed event
payloads, signature secret and secret delivery params are sealed with the
`--vault-key` (`FAUCET_VAULT_KEY`). A restored database is unreadable without
the key that sealed it, so store the key (and any `--vault-previous-key`
still needed) in your secret manager alongside the backup procedure — never
next to the database dump itself.

## Taking a backup

- **SQLite:** use SQLite's online backup so a running server's WAL is
  included: `sqlite3 /var/lib/faucet/history.db ".backup '/backups/history-$(date +%F).db'"`.
  Copying the file alone while the server runs can miss the `-wal` file.
  Do the same for `feeds.db` when the server has feeds.
- **Postgres:** `pg_dump --format=custom --table='faucet_*' "$HISTORY_URL" > history.dump`,
  or rely on your managed database's point-in-time recovery.

## Restoring

Stop every `faucet serve` instance that uses the database, restore it
(`sqlite3 history.db ".restore backup.db"` / `pg_restore --clean`), make sure
the same vault key is configured, and start the servers. Runs that were in
flight when the backup was taken read as `running` until their lease expires;
the lease loop then marks them failed (or, in cluster mode, requeues them).

A restored feed store is older than what destinations may already hold. A
delivery whose bookmark names an event the restored store does not have is
**held**: nothing is delivered or skipped until an admin runs
[recover](/faucet-stream/cookbook/feeds/#skip-and-recover) on it. Events the
server accepted after the backup was taken are not in it.

### Rehearse a restore

Run `scripts/chaos/run.sh --only restore --image <image>` with an image that
includes Postgres source, sink, state and history support, feeds, templates,
and encryption. The Chaos workflow builds that image and saves the rehearsal
report. The drill uses disposable databases and a dedicated kind cluster. It
backs up PostgreSQL history with a paused schedule and a sealed tenant
connection, a named feed store with sealed events, and bookmarks. It restores
each to a fresh database, then starts the restored history with the newer bookmark
to exercise the held-delivery path. The report records the number of accepted
events replayed, the exact destination rows, the final cursor, and elapsed
recovery time.

Before restarting a real deployment, pause senders and deliveries, restore
the vault key, and verify store identities and cursor positions against the
destination. A consistent older backup may still trail the destination.
Reconcile post-backup events with the original sender and confirm the sink's
replay behavior before resuming. Pending completion callbacks in a restored
backup may be delivered again with their original idempotency keys.

## Schema version

The database records the schema version that last migrated it in
`faucet_serve_schema`. On startup a server adds any columns a newer faucet
introduced (`ALTER TABLE … ADD COLUMN`, idempotent and safe to run from
several instances at once) and stamps the version. A database stamped by a
**newer** faucet is refused at startup — rather than written by code that does
not know its columns — so a rollback to an older binary needs the backup taken
before the upgrade. See [Upgrading faucet safely](/faucet-stream/operations/upgrading/).
