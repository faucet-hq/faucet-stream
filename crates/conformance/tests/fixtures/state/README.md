# Golden state-format fixtures (#651 Category G1)

These files are **on-disk state written by a released version of faucet** — a
resumable pipeline's bookmark, an exactly-once envelope, a commit token. They
are frozen inputs, not expected outputs: `compat_state_format.rs` reads them and
asserts the *current* code still understands them.

## Why they exist

A running pipeline's bookmark lives in a state store between runs, so an upgrade
crosses the format boundary in the worst possible place: if release N+1 cannot
read what N wrote, the pipeline silently restarts from the beginning
(re-delivering everything) or from nothing (losing everything). Neither fails
loudly, and a unit test that round-trips through the *current* serializer cannot
catch it, because both sides change together.

## Rules

- **Never edit a file in this directory to make a test pass.** A test failing
  here means the current code stopped reading state a release already wrote —
  the fix belongs in the reader, or in an explicit, documented migration.
- **Add** a new file when a new state shape ships. Name it
  `<shape>-v<version-that-first-wrote-it>.json`.
- Keep each file byte-exact as the writer emitted it, including key order.

## Index

- `state-export-v1.json` — a `faucet state export` document (#735): the
  versioned `{ version, pipeline, exported_at, keys }` snapshot of a pipeline's
  namespace, holding a bare bookmark, an SLA marker, and an exactly-once
  envelope. `faucet state import` of a release's export must keep working.
- `state-envelope-v1.json` — the versioned state envelope (#736):
  `{ faucet_state, owner, schema, data }` around a bare bookmark.
- `eo-state-envelope-v1.json` — the versioned envelope around an exactly-once
  wrapper (the wrapper lives inside `data`).
- `scalar-state-envelope-v1.json` — the versioned envelope around a scalar
  bookmark.
- `rest-requests-single-entry-v1.json` — the REST source's bookmark for a
  source with exactly one `requests:` entry (#1168 R285): the per-entry form plus
  the `~` marker a lone entry keeps its position under, so adding a second entry
  cannot inherit it.
- `schedule-cursor-v1.json` — the standalone scheduler's cursor (`schedule.catch_up`,
  #1168), stored under `{pipeline}::__schedule__`: last dispatched tick, successful
  runs across restarts, missed ranges and the tick claim. Read by
  `cli/tests/schedule.rs`.
- `key-renderings-v1.json` … `key-renderings-v4.json`
  — state **key** renderings (#882), named after the key scheme
  (`KEY_SCHEME_VERSION`) that wrote them: each entry gives a key's components
  (`tenant`, `pipeline`, `row`, `parent_key` (a string) or `parent_value` (a
  typed JSON value, scheme 3), `sub`, `shard`, `suffix` + `arg`) and the key
  that scheme rendered. The current scheme's keys must render byte-for-byte; every key an
  earlier scheme rendered must render again or be one of `legacy_renderings()`
  — the keys the run-start migration moves a bookmark from.
- `mssql-temporal-cursor-v1.json` — an MSSQL incremental cursor bookmark written before the
  temporal rendering changed: a `datetime2` value with chrono's nine-digit fraction (#1190). The
  MSSQL source accepts it (`accept_old_bookmark_spelling`) and re-reads the boundary rows once.
- `cdc-legacy-key-bookmark-v1.json` — a mysql-cdc bookmark stored under the earlier `mysql-cdc:<server_id>` key (no server identity). The current source refuses to adopt it silently (`refuse_unvalidated_legacy`).
