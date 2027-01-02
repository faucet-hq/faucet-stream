---
title: "CLI commands"
description: "The faucet binary exposes these commands. Pass --log-level (or set FAUCETLOG) to control logging, and --log-format text|json (or FAUCETLOGFORMAT) to control how it is rendered."
---

The `faucet` binary exposes these commands. Pass `--log-level <level>` (or set
`FAUCET_LOG`) to control logging, and `--log-format text|json` (or
`FAUCET_LOG_FORMAT`) to control how it is rendered.

**`--log-format json`** emits one JSON object per line on stderr, so an
orchestrator's log pipeline (Datadog, Elastic, Loki, CloudWatch, Splunk) can
ingest it without regex parsing. The span fields faucet already records —
`pipeline`, `row`, `run_id`, `connector`, `records_written`, error `kind` —
become first-class fields instead of being rendered into a message.

Under `json`, the end-of-run human status block (`…: 1 invocation, 1 ok, …`,
the per-row timing table, the peak-RSS line) is **not** printed: the same
numbers already leave as structured events, and a prose line in the middle
would break a strict consumer. `text` is the default and is byte-identical to
previous releases.

This is separate from `faucet run --output json|ndjson`, which is a
machine-readable *result* contract on **stdout**; logs are always on stderr.
For `faucet mcp`, logs stay on stderr under either format — stdout carries the
JSON-RPC stream.

| Command | What it does |
|---------|--------------|
| `faucet run [config]` | Run the pipeline(s) in a config file. |
| `faucet validate [config]` | Parse, expand, and validate a config without running it. |
| `faucet preview [config]` | Run only the source side and print records to stdout. |
| `faucet schema <target>` | Print the JSON Schema for the whole config (`config`), a connector, a transform, or any block. |
| `faucet list` | List every compiled-in source, sink, and transform with a one-line description. |
| `faucet init [name]` | Scaffold a commented config skeleton from connector schemas. |
| `faucet new connector <name> --kind <source\|sink>` | Scaffold a ready-to-build connector crate. |
| `faucet search <term>` | Search the connector registry for connectors by name/keyword. |
| `faucet install <name>` | Print how to enable/obtain a connector from the registry. |
| `faucet conformance [name]` | Score each connector against the SDK contract; print its maturity tier + capabilities. `--export` prints the Connector Hub feed. |
| `faucet plan [config]` | Read-only preview of what a config would do — zero writes. |
| `faucet dev <config> --sample <f>` | Watch + re-run a sample (or `--live --limit N`) on save with a live diff (`cli-dev`). |
| `faucet doctor [config]` | Probe every connector (auth/network/permissions) and print a checklist. A local database file a sink would create (`sqlite`, `duckdb`) that does not exist yet is skipped, not created: a probe never leaves a file behind. `faucet plan` does the same. |
| `faucet test <specs…>` | Run fixture-based offline pipeline tests from one or more spec files. |
| `faucet mirror [config]` | Bulk-snapshot a table (or every table matching `mirror.tables`), then hand off to CDC for a gap-free mirror. `faucet mirror status` shows per-table progress. |
| `faucet schedule [config]` | Run a pipeline on a cron schedule (long-running foreground process). |
| `faucet serve` | Run a long-running HTTP control plane: submit / poll / cancel pipeline runs over REST. |
| `faucet feed <verb>` | Manage [feeds](/faucet-stream/cookbook/feeds/) (durable event logs senders push into) straight in their stores: create, list, pause, replay, skip, tokens, push. Needs the `feeds` feature. |
| `faucet completions <shell>` | Print a shell tab-completion script (bash / zsh / fish / powershell / elvish). |
| `faucet migrate [config]` | Upgrade a config written against an older grammar to the current shape (idempotent); `--state` upgrades the pipeline's stored bookmarks instead. |
| `faucet doctor --offline [config]` | Static, credential-free config lints (no network; secret-manager directives stay unresolved, an unsupplied required param gets a placeholder) — dangling/unused auth, unused vars, no-op sink `batch_size`. `faucet doctor` takes `--param NAME=VALUE` / `--param-env NAME[=VALUE]` like `run`. |
| `faucet fmt [config] [--check]` | Canonicalize a config (stable key order); `--check` is a CI gate. |
| `faucet explain [config]` | Plain-English narration of what a pipeline does (offline, zero I/O). |
| `faucet history [config]` | Terminal view of the run history in a config's `catalog:` store. `--label key=value` (repeatable; a bare `key` = has the label) keeps runs carrying every given label. |
| `faucet status [config]` | One screen of per-row health: last success / failure, bookmark, resume point, DLQ backlog, SLA verdicts. Exit 0 / 1 / 2. |
| `faucet state show\|set\|reset\|export\|import` | Inspect, move, reset, back up, and restore a pipeline's durable state. |
| `faucet run … --output json\|ndjson` | Machine-readable end-of-run summary (per-row + totals) for scripting. |

Every command that loads a config takes `--param NAME=VALUE` / `--param-env NAME[=VALUE]` — `run`, `validate`, `plan`, `doctor`, and also `backfill`, `verify`, `rollback`, `mirror`, `discover`, `profiling`, `status`, `state` and `notify test`, `logs ship` — so a config that declares a `required` param can be rolled back, verified or backfilled with the values it ran with; these commands bind strictly (a missing required param is an error naming it).

`[config]` is optional for `run` / `validate` / `preview` / `doctor` / `mirror` / `schedule`: if
omitted, faucet auto-discovers `faucet.yaml` → `.yml` → `.json` in the current directory.

## `run`

```bash
faucet run pipeline.yaml
faucet run                              # auto-discover faucet.yaml in cwd
faucet run --from-env                   # build the pipeline entirely from FAUCET_* env vars
faucet run pipeline.yaml --env-file prod.env
faucet run pipeline.yaml --no-env-file
faucet run pipeline.yaml --clock 2026-03-01          # backfill: set ${now.*} clock to midnight UTC
faucet run pipeline.yaml --clock 2026-03-01T02:00:00-08:00  # backfill: precise RFC 3339 timestamp
```

Stopping a run — SIGTERM (Kubernetes, systemd, `docker stop`), Ctrl-C, or `q`
under `--tui` — cancels it cooperatively: each row stops at its next page
boundary and flushes its sink (Parquet footers, multipart uploads, overwrite
staging), bookmarks stay at the last committed page, and the command exits
**130**. A second signal exits at once.

A pipe that closes under the `stdout` sink (`faucet run ... | head`) fails the
page in flight with `ConsumerClosed` instead of ending quietly in the sink: the
page is not checkpointed, nothing is dead-lettered and a destructive source does
not delete it. `faucet run` exits **0** without an error when that is the only
failure of the run (every failed row closed its consumer); any other failure in
any row keeps the non-zero exit. A closed consumer is left out of SLA checks and
`run_failure` notifications, and `--output json` survives the closed pipe.

Flags:

| Flag | Purpose |
|------|---------|
| `--clock <value>` | Override the clock used by `${now.*}` tokens. Accepts an RFC 3339 timestamp (`2026-03-01T00:00:00Z`) or a bare date (`2026-03-01`, treated as midnight UTC). Default: process start time in UTC. Use this for backfills — run the same config with a different date without changing the file. It also bounds the REST source's datetime window slicing and async-job lookback, so a clocked run fetches the windows up to that instant. |
| `--concurrency <n>` | Override this run's **connector** concurrency — how many concurrent connections/fetches the source and sink may use — whatever the config says. Maps onto whichever knob the connector declares (`max_connections` / `request_concurrency` / `partition_concurrency` / `shard_concurrency` / `concurrency`); a connector with none ignores it. Does **not** change matrix parallelism (`execution.max_concurrent`), and it caps only the *client* side — it cannot raise what the upstream will accept. Must be > 0. Refused for a topology config (`pipeline.nodes`), as is `--state-path`. |
| `--profile <name>` | Select a named overlay from the config's `profiles:` block (see [Config composition](/faucet-stream/reference/config/#config-composition)). Overrides `FAUCET_PROFILE`. |
| `--policy <path>` | Evaluate a [data-flow policy](/faucet-stream/cookbook/policies/) file on top of the config's own `policy:` block; a violation refuses the run before any connector is built (exit code = violation count). Also on `validate` / `plan` / `doctor`. |
| `--env-file <path>` / `--no-env-file` | Same `.env` handling as `validate` / `preview`. |
| `--from-env` | Build the pipeline entirely from `FAUCET_*` environment variables; mutually exclusive with a positional config path. |
| `--select <id>` / `--only <glob>` / `--skip <id\|glob>` | Runtime matrix-row selection by id. `--select`/`--only` force-include by name (bypassing the status gate); `--skip` removes last. See [Row selection](/faucet-stream/reference/config/#row-selection). Env: `FAUCET_SELECT` / `FAUCET_SKIP`. |
| `--status <tier>` | Additively widen the eligible readiness set beyond `{mandatory, active}`: `available` / `draft` / `archived`. Env: `FAUCET_STATUS`. |
| `--tag <t>` | Narrow the eligible set to rows carrying any listed tag (union). Env: `FAUCET_TAGS`. |
| `--include-parents <off\|eligible\|all>` | Parent/`depends_on` inclusion policy for a narrowed run set (default `off`). Overrides `selection.include_parents:`. Env: `FAUCET_INCLUDE_PARENTS`. |
| `--param <NAME=VALUE>` | Supply a value for a declared [`params:`](/faucet-stream/reference/config/#params) entry. Repeatable; coerced to the declared type. A bare `--param NAME` reads the value from the environment variable `NAME` upper-cased (`api_token` → `$API_TOKEN`), so a secret stays out of the process arguments. A `required` param with no value is an error naming it. |
| `--param-env <NAME[=VALUE]>` | Override an environment variable for this run's `${env:VAR}` resolution only. Bare `NAME` takes the value from the caller's environment (so a secret stays out of the process arguments). The process environment is not modified. Repeatable. |
| `--source <id\|path> --sink <id\|path>` | Template Hub: compose a `source-template` with a `sink-template` and run the result instead of loading a config file. Ids resolve under `--hub` / `$FAUCET_HUB` / `./hub`. See [`hub`](#hub). |
| `--source-hub` / `--sink-hub` / `--overlay-hub <hub>` | Look that side up in its own hub (e.g. a private source catalog next to the public sinks). See [`hub`](#hub). |
| `--trust <owner\|id>` | Let hub templates from that owner (or that template id) use `${env:}` / `${file:}` / secret directives, `${sources.*}` / `${sinks.*}` / `${vars.*}` references and connectors that run a program, and (from a remote hub) name local paths, local or private network addresses, `file:` URLs, listeners, settings that turn off verification or this machine's own credentials. The owner is the template's namespace directory, not its `owner:` field. A template outside `faucet-hq` (or from any hub other than `faucet-hq/template-hub`) that reads this machine's environment, files or secrets is refused otherwise — pass credentials to it with `--param` / `--param-env`. Repeatable; `'*'` trusts all. |
| `--overlay <id\|path>` | With `--source` / `--sink`: apply a `kind: deployment` overlay — state, DLQ, notifications, SLA and other operational blocks — over the composition. A path, or an id under `<hub>/deployments/`. See [Deployment overlays](/faucet-stream/cookbook/template-hub/#deployment-overlays). |
| `--tui` | Show a live full-screen terminal UI while the pipeline runs: per-invocation source→sink route, records in/out, records/s, errors, DLQ counts, bookmark age, and a scrolling log pane. Arrow keys / `j` `k` / `PgUp` `PgDn` / `Home` `End` scroll the invocation table. A terminal that cannot be opened, or that fails repeatedly mid-run, degrades the run to headless (logs on stderr) instead of cancelling it. Topology runs have no dashboard yet and log to stderr. Press `q` (or `Ctrl-C`) to cancel cooperatively — in-flight invocations stop at their next page boundary and flush their sinks, and the command exits 130. Requires a binary built with the `cli-tui` feature (`cargo install faucet-cli --features cli-tui`); on a non-TTY stdout (CI, pipes) the flag logs a notice and runs normally. When the config has an `observability.prometheus` block, the `/metrics` endpoint stays up alongside the TUI; OTLP *metrics* export is skipped under `--tui` (traces are unaffected). |
| `--quiet` | Suppress the inline live progress line. |
| `--force` | Start even though another process holds a row's live run lease. Without it, a row whose lease is live (another `faucet run` / `schedule` process is running it against the same `state:` store) fails with the holder's run id, pid and lease expiry, because two runs would start from the same bookmark and race it. A run that is cancelled or aborted releases its lease as it stops; a run whose process died on this host (same host name and PID namespace, pid no longer running) is taken over without `--force`, and the takeover is logged. A run on another host that crashed keeps its lease until it expires, a minute after it stops renewing. Use `--force` only when that run is known to be gone. Mirror, backfill and other orchestrators fail the whole run on a held lease rather than counting it as one failed table or unit. |

### Live progress line

On an interactive terminal, `faucet run` shows a lightweight inline progress
line per active matrix row — `row_id  src→sink  <in> in / <out> out  <r>/s
page <p>  <elapsed>` — updated a few times a second and drawn on **stderr** so
piped stdout stays clean for records. It is auto-disabled on a non-TTY stdout
(CI, pipes) and under `--quiet`, both of which fall back to the periodic
`tracing` progress logs; `--tui` (when built in) supersedes it. Requires the
`cli-progress` build feature, which ships in the `default` build. The numbers
come from the same in-process Prometheus recorder the TUI samples — no extra
hot-path cost.

## `validate`

Reports one line per expanded matrix row. Use it in CI to catch config errors
before deploying.

```bash
faucet validate pipeline.yaml
```

When the config contains secrets-manager directives (`${vault:…}`, `${aws-sm:…}`,
etc.), `faucet validate` resolves them as a real preflight and prints one
confirmation line per reference (never the value):

```
secret: vault:secret/data/faucet/api#token → resolved
ok: 'my-pipeline' rows=1 (roots=1, children=0) execution=(defaults)
  - default [root] source=rest sink=jsonl delivery=at-least-once
```

Each row line ends with the **derived end-to-end delivery guarantee** for that
row's source × sink × config — `at-least-once`,
`effectively-once (atomic watermark)`, or `effectively-once (keyed upsert)` —
computed regardless of the requested `delivery:` mode, so an upsert-keyed row
is reported as effectively-once even without `delivery: exactly_once`. See
[`delivery`](/faucet-stream/reference/config/#delivery).

Pass `--no-secrets` to validate grammar and structure only, skipping all secret
fetches. This is useful in CI environments that lack credentials, or in local
development before vault access is available:

```bash
faucet validate --no-secrets pipeline.yaml
```

A config declaring [`params:`](/faucet-stream/reference/config/#params) reports its trigger surface and
validates against **type-shaped placeholders** for any `required` param, so a
parameterized config passes CI without inventing values:

```
params: 4 declared (required: api_token, tenant_id) — validated against placeholders; pass --param NAME=VALUE to bind for real
```

Pass `--param NAME=VALUE` (repeatable) to switch to strict binding and check one
concrete invocation; `--param-env NAME[=VALUE]` overrides an environment variable
for the validation only.

### Schedules files

`faucet validate --schedules FILE` checks a `faucet serve --schedules` file
instead of a pipeline config, offline: every schedule's cron, time zone,
minimum interval and template reference shape, with this binary's cron parser.
It lists every problem (not just the first) and exits non-zero when there is
one. Run it with a new release before upgrading a server: a file entry the new
release refuses would stop that server from starting. With `--json` it prints
`{"valid": …, "schedules": N, "problems": […]}`.

```bash
faucet validate --schedules schedules.yaml
```

### JSON output

Pass `--json` to emit a structured summary instead of the prose report, so CI can
assert on it programmatically. The prose lines (secret confirmations, per-block
`valid` notes, the `ok:`/row lines) are suppressed and a single JSON object is
printed:

```bash
faucet validate pipeline.yaml --json
```

```json
{
  "valid": true,
  "mode": "matrix",
  "name": "my-pipeline",
  "row_count": 1,
  "roots": 1,
  "children": 0,
  "selection_active": false,
  "rows": [
    {
      "id": "default",
      "source": "rest",
      "sink": "jsonl",
      "role": "root",
      "parent_id": null,
      "parent_key": null,
      "depends_on": [],
      "delivery": "at-least-once",
      "status": "active",
      "tags": [],
      "decision": null
    }
  ]
}
```

Each row's `decision` is `"run"`/`"skip"` when a selector or the readiness ladder
is active, otherwise `null`. A topology-mode config emits `"mode": "topology"`
with `nodes`/`edges` counts and any inert-block `warnings`.

In both modes validation is offline: each source/sink config is checked the way
the connector would read it, but no connector is built — nothing connects to a
database and no file (a SQLite database, say) is created.

### Composition flags

When a config uses [composition](/faucet-stream/reference/config/#config-composition) (`extends:` /
`profiles:` / `!include`), `validate` resolves it like `run` does:

```bash
faucet validate app.yaml --profile prod        # select a named overlay
faucet validate app.yaml --show-composed       # print the fully merged config
```

- `--policy <path>` merges a [data-flow policy](/faucet-stream/cookbook/policies/) file over
  the config's own block; the per-row report is printed (`policy` in `--json`) and
  any violation makes the config invalid (exit code = violation count).
- `--profile <name>` selects a named overlay from `profiles:` (also settable via
  `FAUCET_PROFILE`; the flag wins). An undeclared name is a clear load-time error.
- `--show-composed` prints the fully composed document — bases merged, the
  selected profile applied, `!include` fragments substituted, and the
  `extends:` / `profiles:` metadata stripped — *before* `${...}` interpolation.
  It's the fastest way to confirm a multi-file setup resolves to what you expect.

`validate` accepts the same [row-selection](/faucet-stream/reference/config/#row-selection) flags as `run`
(`--select`/`--only`/`--skip`/`--status`/`--tag`/`--include-parents`). When the config
uses the readiness ladder or tags — or a selector is passed — it prints a run-selection
report listing each row's resolved `status`, its tags, and whether the selection would
`RUN` or `skip` it, and surfaces selection errors (empty run set, missing ancestor,
unknown token) in CI without a run.

## `discover`

```bash
faucet discover conn.yaml                      # print a generated config to stdout
faucet discover conn.yaml -o pipeline.yaml     # write it to a file (--force to overwrite)
faucet discover conn.yaml --include 'public.*' --exclude '*.tmp_*'
faucet discover conn.yaml --source warehouse   # introspect a named pipeline.sources template
faucet discover conn.yaml --json               # machine-readable dataset list
```

Connects to the config's source, enumerates the datasets behind it (tables /
collections / indices / object-store prefixes), and emits a ready-to-run config
with **one matrix row per dataset** — the input document with its `matrix:`
block replaced, secrets echoed as raw `${…}` references. The generated config
passes `faucet validate`: when the sink writes one fixed file (a local file
path, or a fixed remote `path` / SFTP `file_name`), each row gets its own,
with the row id in the file name (`./out.jsonl` → `./out.<row>.jsonl`). Supported sources: `postgres`, `mysql`, `mssql`,
`sqlite`, `mongodb`, `elasticsearch`, `bigquery`, `snowflake`, `s3`, `gcs`,
`file` (one dataset per file).

| Flag | Purpose |
|------|---------|
| `--source <name>` | Which `pipeline.sources` template to introspect (default `default`, the singular `pipeline.source`). |
| `--include <glob>` / `--exclude <glob>` | Repeatable `*`-wildcard filters on dataset names (no includes = everything; excludes win). |
| `-o, --output <file>` / `--force` | Write the generated config to a file instead of stdout; `--force` overwrites. |
| `--json` | Emit the discovered `DatasetDescriptor` list as JSON instead of a config. |
| `--profile` / `--env-file` / `--no-env-file` | Same semantics as `run` / `validate`. |

See the [source discovery cookbook](/faucet-stream/cookbook/discover/).

## `preview`

Runs the first root row's source and prints records (via the stdout sink).
Children aren't previewed because they need parent records to resolve
`${parent.path}` tokens. It reads pages only until `--limit` transformed
records are collected, and stops after 30 seconds with what it has (a WARN says
so), so previewing a large table or an endless stream never reads it all.

```bash
faucet preview pipeline.yaml --limit 10
faucet preview app.yaml --profile dev --limit 5   # preview with a named profile overlay
```

`--profile <name>` / `FAUCET_PROFILE` selects a named overlay from `profiles:` before
previewing. Same semantics as `run` and `validate`.

A source whose read has side effects — a CDC source (creates or advances its
replication slot / capture position), `kafka` (joins and rebalances its consumer
group), `webhook` / `websocket` (opens a listener) — is refused unless you pass
`--allow-side-effects`. Queue sources that acknowledge what they read are always
refused (see `plan --live` below).

## `plan`

A read-only "what would this config change" preview — it runs the sink's
non-mutating `check()` probe and pure schema/lineage analysis but **never writes
to any sink**.

```bash
faucet plan pipeline.yaml
faucet plan pipeline.yaml --sample fixtures.jsonl        # preview output schema/volume offline
faucet plan pipeline.yaml --live --limit 20 --json       # capped read-only source pull, JSON out
faucet plan pipeline.yaml --diff                         # config-change diff vs the last run
faucet plan pipeline.yaml --diff --json                  # machine-readable diff (CI gate)
faucet plan pipeline.yaml --impact --sample fixtures.jsonl   # who downstream a schema change affects
```

Reports, for the selected row (`--row`, default the first root): the resolved
source/sink/write-mode/delivery guarantee, the transform chain in lifecycle
order, which quality/contract/masking/drift policies are in effect, and the
lineage column ops. Given a sample (`--sample <fixture>` offline, or `--live
--limit N` for a capped read-only source pull), it also reports the inferred
output schema, the sink schema delta, and sample counts. Delta classification
honors the row's `schema.allow_type_widening` setting. Plan reports whether
it compared the schemas, the destination is schemaless, its schema is
unavailable or unreported, or the sample was empty or failed. The data pass runs through the offline
harness, so no sink is ever written. Offline by default; `--resolve-secrets`
opts into the real secrets path, and `--live` implies it (a live pull uses the
real credentials). Without resolved secrets a sink whose config holds a
secret directive is not probed. `plan` loads `.env` like `run` (`--env-file` /
`--no-env-file`) and takes `--param` / `--param-env`; an unsupplied required
param gets a placeholder unless `--live` is set. With a `policy:` block or `--policy`, the
row's [data-flow policy](/faucet-stream/cookbook/policies/) verdict is reported too
(`policy` in the JSON; a preview never fails on it).

`--live` samples root rows and replays the source pages separately. The report
identifies an adjusted source page size or a clipped final page when the limit
changes the sample. Use an offline fixture for rows that need parent or
discovery context.

`--live` refuses a source whose read has side effects: CDC sources, `kafka`,
`webhook` and `websocket` (a read moves or consumes a position), and queue
sources that acknowledge what they read — `sqs`, `pubsub`, `rabbitmq` and
`nats` with `jetstream_stream` or a core `queue_group` (a queue-group member takes
messages from the group's other members). A preview never writes, so those messages would
be removed from the queue and lost. `faucet preview`, `faucet run --dry-run`
and `faucet run --limit` refuse the queue sources for the same reason, and a
topology graph refuses them as source nodes. Use `--sample <fixture>` instead.

### `plan --impact` — change impact analysis (#707)

Walks the catalog's lineage graph downstream of the row's sink and reports
the datasets, contracts, owners and declared consumers the planned schema
affects, each with a severity (`breaking` / `additive` / `unknown`). The
planned schema is the `--sample`'s output (exact), else the catalog's last
source schema pushed through the row's transform chain; the delta is diffed
against the sink's last observed schema, with a `rename_field` /
`rename_keys` in the chain reported as a rename. `--depth N` bounds the walk
(default 5). Requires a `catalog:` block and a recorded run of the row; see
the [impact cookbook](/faucet-stream/cookbook/impact/).

### `plan --diff` — config-change preview (#374)

A `terraform plan`-style diff of the current config against **what last ran**.
On every successful `faucet run` / `mirror` / `schedule --once`, a redacted
snapshot of the *resolved + expanded* config is recorded into the catalog store
(best-effort — recording never fails a run). `faucet plan --diff` re-expands the
current config, loads the last snapshot, and renders a per-row semantic diff.
Use `--row ID` to compare one row across both snapshots, including a row that
was removed. An unknown ID is an error.

```text
Pipeline: hibob   (last run 2026-07-18 09:12 UTC)

  + people             NEW ROW — will be created
  ~ payroll            CHANGED
      source.config.page_size      100  ->  500
      source.config.path           /v1/pay  ->  /v1/payroll
  ~ timeoff            CHANGED
      source.config.token          (secret rotated)
  - benefits           REMOVED — no longer in the run set
  = employees          unchanged

Summary: 1 to create, 2 to change, 1 removed, 1 unchanged.
```

Because the diff operates on the **resolved + expanded** model, a one-line
`${vars.x}` edit that fans out across many rows shows up as the real per-row
effect, and two textually-different files that resolve to the same movement show
no diff. Requires a `catalog:` block (`faucet schema catalog`) and the `catalog`
build feature. `--diff` resolves secrets so the diff matches what `run` recorded;
every secret-sourced value is stored only as a stable `<secret:hmac:…>` token (an HMAC under `FAUCET_SNAPSHOT_KEY`, or a key faucet keeps owner-only in `~/.local/state/faucet/snapshot.key`; instances sharing a catalog store should share `FAUCET_SNAPSHOT_KEY`),
so a rotated credential surfaces as "secret rotated" and no secret is ever
persisted. On a first run (nothing recorded yet) every row is reported as new.

## `dev`

A watch-and-diff authoring loop (requires the `cli-dev` build feature). Re-runs
a sample through the offline harness on every config save and prints the schema,
DLQ count, errors, and a **diff vs the previous run**.

```bash
faucet dev pipeline.yaml --sample fixtures.jsonl
```

Instead of a fixture, `--live --limit N` pulls up to `N` records (default 10)
from the row's real source once at start and replays them on every save. A
source that removes what it reads (a queue) or whose read has side effects (a
CDC slot, a consumer group, a listener) is refused; use a fixture for those.

Watches the directories of the config file and of every file its composition
reads (nested `extends:` / `!include`, recomputed after each reload), so
editing an included fragment, including a newly added one, re-triggers a run;
file reads and opens do not. In a non-TTY (CI) or with `--once` it runs a
single pass and exits non-zero when that sample run errored (watch mode keeps
showing errors and loops). Debounce the watcher with `--debounce-ms`.

## `schema`

```bash
faucet schema --list          # enumerate every valid target in this binary
faucet schema --list --json   # every concrete target by name, as JSON
faucet schema config          # the WHOLE config document (top-level grammar)
faucet schema source rest
faucet schema sink bigquery
faucet schema transform keys_case
faucet schema state file
faucet schema dlq
faucet schema delivery
faucet schema schema
faucet schema execution
faucet schema contract
faucet schema masking
faucet schema sla
faucet schema notifications
faucet schema secrets
faucet schema triggers
faucet schema catalog
faucet schema params
faucet schema partition
```

`faucet schema --list` prints every valid `<target>` compiled into this binary
(feature-gated targets appear only when their feature is on), so you can discover
the set without reading the docs — `source`, `sink`, and `transform` are shown
with a `<name>` placeholder because they take a connector/transform name, and
so is `state`.

`faucet schema --list --json` expands those placeholders. It prints one row
per concrete target this binary can emit: each source, sink, transform and
state store by name, each block, the composed `config` and the `secrets`
grammar reference.

```json
[
  { "target": "config", "class": "config", "name": "config" },
  { "target": "source rest", "class": "source", "name": "rest" },
  { "target": "state file", "class": "state", "name": "file" },
  { "target": "sla", "class": "block", "name": "sla" },
  { "target": "secrets", "class": "grammar", "name": "secrets" }
]
```

`target` is the argument list that prints the schema (`faucet schema source
rest`). `class` is `config`, `source`, `sink`, `transform`, `state`, `block` or
`grammar`. `--json` needs `--list`.

`faucet schema state <name>` prints the schema of one state store's
`state.config` (`memory`, `file`, and `redis` / `postgres` when compiled in).
`faucet schema delivery` prints the schema of the top-level `delivery:`
setting, and `faucet schema schema` that of the `schema:` (schema-drift policy)
block. An unknown or uncompiled name is an error, never an empty schema.

`faucet schema config` prints a composed JSON Schema for the **entire**
`faucet.yaml` / `faucet.json` document — the top-level grammar (`version`,
`name`, `vars`, `auth`, `pipeline`, `matrix`, `execution`, and every optional
block such as `schedule` / `lineage` / `quality` / `dlq` / `resilience` that is
compiled into your binary) plus per-connector `type` discrimination: the
`source` / `sink` positions become a `oneOf` over the connector kinds your
binary knows, each branch embedding that connector's own config schema. Point an
editor at it for autocomplete and validation as you type — see
[Editor setup](/faucet-stream/reference/editor-setup/).

`faucet schema transform <name>` prints the inline config schema for a
transform (e.g. `keys_case` lists the valid `mode:` values). Run
`faucet list` to see which transforms are compiled into your binary.

`faucet schema execution` prints the schema for the top-level `execution:`
block, including concurrency, error handling, and adaptive batch sizing.

`faucet schema masking` prints the JSON Schema for the `pipeline.masking:`
(PII detection + column-masking) block — see [masking](/faucet-stream/cookbook/masking/).

`faucet schema sla` prints the schema for the top-level `sla:`
(freshness/volume SLA) block — see [SLA monitoring](/faucet-stream/cookbook/sla/).

`faucet schema params` prints the schema for **one entry** of the top-level
`params:` (typed run parameters) block — see
[Parameters & pipeline templates](/faucet-stream/cookbook/templates/).

`faucet schema secrets` prints the directive grammar and auth requirements for
all four secrets-manager backends in machine-readable JSON — useful for tooling
that needs to understand the interpolation syntax without reading the docs.

`faucet schema triggers` prints the JSON Schema for the `--triggers` file format
(the `TriggersFile` / `TriggerSpec` / `TriggerKind` types). Requires the
`triggers` Cargo feature.

`faucet schema schedules` prints the JSON Schema for the `--schedules` file
format (`SchedulesFile` / `ScheduleSpec`). Requires the `schedule` and
`templates` Cargo features. See [Schedules](/faucet-stream/cookbook/schedules/).

`faucet schema feed` prints the JSON Schema for one feed definition (the body
of `POST /v1/feeds` and the file `faucet feed create -f` reads), and
`faucet schema feeds` the schema for the `--feeds` file. Both require the
`feeds` Cargo feature. See the [feeds reference](/faucet-stream/reference/feeds/).

`faucet schema catalog` prints the JSON Schema for the top-level `catalog:`
(Data Movement Catalog store) block — see
[the catalog cookbook](/faucet-stream/cookbook/catalog/). Requires the `catalog` Cargo
feature.

## `init`

```bash
faucet init my_pipeline --source postgres --sink bigquery
```

Required fields are surfaced with a typed placeholder and a `# REQUIRED` marker;
optional fields are commented out so connector defaults apply. The interactive
mode (`--interactive`) is gated behind the `cli-interactive` feature.

The scaffold sets `requires_faucet: ">=<major>.<minor>"` for the binary that
wrote it, and `faucet init` pins that exact version in the project's
`mise.toml`: the nearest `mise.toml` / `.mise.toml` from the output's directory
up to the project root (the directory holding `.git`), else a new `mise.toml`
at that root, else one beside the output. It adds the faucet entry to an
existing file and leaves an existing faucet pin alone. `--no-pin` skips the pin. See
[Pinning the faucet version](/faucet-stream/operations/pinning/).

**Singer discovery.** For the [Singer bridge](/faucet-stream/reference/connectors/) source, add
`--discover --executable <tap>` to run the tap's `--discover`, write the returned
catalog to `catalog.json`, and scaffold a config that inlines the catalog and
lists the discovered streams (with `stream:` left empty for you to choose):

```bash
faucet init --source singer --discover --executable tap-github -o pipeline.yaml
```

`faucet doctor` then verifies the tap resolves on `PATH` and that the selected
`stream` exists in the catalog.

## `new`

Scaffold a new **connector crate** (not a config) that follows every repo
convention — ready to `cargo build` and publish:

```bash
faucet new connector acme --kind source            # → faucet-source-acme/
faucet new connector acme --kind sink --common      # + a faucet-common-acme/ crate
faucet new connector acme --kind source -o crates/  # write into crates/
```

The generated crate has the standard module layout (`config.rs`, `stream.rs` or
`sink.rs`), a `JsonSchema`-deriving config, `config_schema()` / `connector_name()`
overrides, the `#![cfg_attr(docsrs, feature(doc_cfg))]` crate-root line, the
`[package.metadata.docs.rs]` block, system-name-first crates.io keywords, a
README, and a passing unit test — so `cargo test` is green out of the box with a
trivial passthrough. Fill in the `TODO`s, then publish. See
[Authoring a connector](/faucet-stream/extending/authoring-connectors/).

## `search` / `install` / `list --available`

Discover connectors from the [connector registry](/faucet-stream/extending/marketplace/) —
a curated, feature-independent index of every built-in connector plus community
`faucet-source-*` / `faucet-sink-*` crates.

```bash
faucet search kafka              # matches on name, description, keywords, crate
faucet search cdc --json         # machine-readable
faucet list --available          # the whole registry; ● = in this binary, ○ = installable
faucet install bigquery --kind sink
faucet install my-connector --index ./my-registry.json
```

`faucet install <name>` never runs anything — it prints the recipe:

- a **built-in** already compiled in → "already available";
- a **built-in** not compiled in → `cargo install faucet-cli --features <kind>-<name>`;
- a **community** connector → a copy-pasteable custom-binary snippet (see
  [Custom binaries](https://github.com/faucet-hq/faucet-stream/blob/main/cli/README.md#custom-binaries-with-third-party-connectors)).

`--index <path>` points any of these at a custom/mirror index instead of the
built-in one. Ambiguous names (a connector that is both a source and a sink,
e.g. `postgres`) need `--kind source|sink`.

Both `faucet list` and `faucet list --available` accept `--json` for a
machine-readable listing — `list --json` emits `{ sources, sinks, transforms,
state_stores }` (each connector entry carries `name`, `description`, a maturity
`tier`, and the `capabilities` the connector declares), and
`list --available --json` emits the registry rows with a `compiled` flag per
connector.

A connector's `capabilities` object is what `faucet validate` checks a config
against (RFC 0013): `write_modes`, `idempotent_writes` (exactly-once watermark),
`keyed_upsert`, `cleanup`, `rollback`, `schema_evolution`, `schema_report`
(`reported`, `schemaless`, `drops_unknown_fields` or `undeclared`),
`scoped_overwrite`, `direct_overwrite`, `staged_load` for sinks and
`exactly_once`, `discover`, `shardable`, `range_read`, `range_digest`,
`reports_lag`, `table_routing` (names each record's table, so it can drive a
multi-table `faucet mirror`), `read_side_effects` (reading creates or
advances a slot, joins a consumer group or opens a listener, so `faucet plan
--live` refuses it), `consumes_destructively` (reading cannot be repeated —
a queue acks, a webhook answers its senders — so commands that read without
writing, topology graphs and sinks that replace their output refuse it) and
`complete_reads` (a run can read the whole dataset,
after which destination rows it did not write are deleted — the sink must
support cleanup) for sources, plus `columnar` / `native` for both. The listing
shows the kind-level view — every capability some config enables; a few depend
on the config (a SQL sink cleans up and rolls back only with
`column_mapping: auto_map`), and `faucet validate` reads them from your config.
`keyed_dedup` (the config dedups by key) is always `false` here.

## `conformance`

Score every compiled-in connector against the faucet SDK contract and print its
**maturity tier** — 🟢 `Stable`, 🟡 `Experimental`, 🟠 `Beta`, ⚪ `Draft` — plus its
capability badges (exactly-once, discover, upsert, schema-evolution).

```bash
faucet conformance                     # score every connector, highest first
faucet conformance --all               # same; explicit form for CI
faucet conformance --kind sink         # sinks only
faucet conformance postgres --kind source # one source scorecard and badge URL
faucet conformance --json              # machine-readable scorecards
faucet conformance --min-tier stable   # CI gate: non-zero exit if any connector is below Stable
```

The score (0–100) is computed from authoritative, instantiation-free signals: a
verified `cli/connectors/registry.json` entry (40) + a real config schema (30)
form the `Stable` gate at 70; documentation, exactly-once delivery, and the
kind-specific capability (source discovery / sink upsert + schema evolution) are
bonuses on top. Every conforming built-in is `Stable` with capability badges; an
incomplete third-party connector (missing a verified entry or a schema) lands at
`Experimental` / `Beta`.

`--min-tier <tier>` turns the report into an **opt-in CI gate**: the command
exits non-zero if any scored connector is below the named tier — combine it with
`--kind` / a `NAME` to scope the gate. A single-connector scorecard also prints a
shields.io **badge URL** third-party authors can drop into their crate README.
The per-connector tier is mirrored in `cli/connectors/registry.json` (validated
against this score in CI) and shown in `faucet list` and the
[connector conformance & tiers](/faucet-stream/reference/conformance/) page.

### `--schema`: config schema quality

`faucet conformance --schema` checks the config schema of every compiled-in
connector, plugins included, against the
[schema quality rules](/faucet-stream/extending/authoring-connectors/#schema-quality):
every field described, no untyped field without a stated reason, unions that
can be told apart, units on duration-like numbers and format hints on path,
URL and host-like strings. It does not score.

```bash
faucet conformance --schema                  # every connector
faucet conformance --schema rest             # one connector, by name
faucet conformance --schema --kind sink      # sinks only
faucet conformance --schema --json           # per connector: kind, name, findings[]
```

Each finding names a JSON pointer into the connector's schema, the check
(`untyped`, `description`, `union`, `format`, or `enum`) and what to change. An
`enum` finding is a review item: it is printed with `(review)` and does not
count. The exit code is the number of other findings, capped at 255, so `0`
means every checked schema passes. `--schema` cannot be combined with
`--matrix`, `--export` or `--min-tier`.

### `--export`: the Connector Hub feed

`faucet conformance --export` prints one JSON document describing **every
connector in the registry index** — the feed the
[Connector Hub](https://faucet-hq.github.io/connectors) is generated from.
`--require-all` exits non-zero when a registry connector is not compiled into
the binary (its schema and snippet would be missing), so a snapshot built for
publishing is always complete.

```bash
faucet conformance --export --require-all > connectors.json
```

Every capability is derived from what the connector declares (its
`ConnectorDescriptor`, kind-level view) and its config schema — the same sources as the capability matrix and the conformance
score — never copied by hand. Shape (`version: 1`; additive changes only):

| Field | Meaning |
|---|---|
| `format` / `version` | `"faucet-connector-export"` / `1` |
| `faucet_version` | the CLI version that produced the document |
| `categories[]` | `{id, label}` — `databases`, `cdc`, `warehouses`, `streaming`, `files`, `apis`, `bridges` |
| `tiers[]` | `{id, label, min_score, badge_url}` in rank order |
| `connectors[]` | one object per connector, sorted by kind then name (below) |

| Connector field | Meaning |
|---|---|
| `id` | `<kind>-<name>`, e.g. `sink-postgres` |
| `name`, `kind`, `title`, `category`, `description`, `keywords`, `verified` | from `cli/connectors/registry.json` |
| `crate`, `feature` | crates.io name and CLI/umbrella feature flag |
| `repository_path`, `docs_url`, `crates_io_url` | where the crate lives |
| `compiled` | whether this binary includes the connector |
| `conformance` | the `faucet conformance --json` scorecard: `score`, `tier`, `dimensions[]`, `badges[]` |
| `capabilities` | `delivery` (`deterministic`/`non_deterministic` for sources, `atomic_watermark`/`keyed_upsert`/`at_least_once` for sinks), `exactly_once`, `compression`; sources: `discover`, `incremental`, `reports_lag`; sinks: `write_modes[]`, `upsert`, `overwrite`, `cleanup`, `schema_evolution`, `staged_load`, `rollback` |
| `config_fields[]` | top-level config fields `{name, type, required, default, description}`, required first |
| `config_schema` | the full JSON Schema (`faucet schema <kind> <name>`), `null` when not compiled |
| `init_snippet` | a `faucet init`-style YAML block for the connector, `null` when not compiled |

## `doctor`

```bash
faucet doctor pipeline.yaml                  # checklist; exit code = # of failed probes
faucet doctor pipeline.yaml --timeout-secs 5 # per-probe timeout (default 10)
faucet doctor pipeline.yaml --json           # machine-readable, for CI gating
faucet doctor app.yaml --profile prod        # probe with a named profile overlay applied
```

Runs a fast, **non-mutating** preflight against every connector in the config so
misconfiguration surfaces before a real run. For each root invocation it probes
the source, sink, and state store and prints a green/red checklist with elapsed
times; the **exit code equals the number of failed probes** (clamped to 255).

Each root's source, sink and state store are built once, and every build and
check is bounded by `--timeout-secs`. `${now.*}` tokens are rendered with the
current time, as a run would; a row whose config still carries a
`${backfill.*}` / `${partition.*}` token is listed as skipped. A probe that
panics is reported as a failed probe.

- **Sources** reuse the real read path — the probe pulls a single page and stops
  (never the full dataset). Sources whose first page would block or mutate use a
  targeted probe instead: `webhook` (port bindable), `websocket` (TCP connect),
  `postgres-cdc` (slot reachable), `kafka` (cluster metadata).
- **Sinks** run a read-only connect/auth/metadata call — `SELECT 1`, `HeadBucket`,
  `PING`, `tables.get`, cluster health, `fetch_metadata`, or a directory-writable
  check for file sinks. Never a real write.
- **State stores** do a sentinel `put`/`get`/`delete` that leaves no residue.
- **Auth** (one `persist` probe per `oauth2_refresh` provider with a `persist:`
  block) fails when the provider's rotated refresh token is stored only under
  the key earlier releases used, which this version does not read; the message
  names the key to set as `persist.key`. `faucet validate` prints the same as an
  `auth: WARNING` (and `auth_warnings` under `--json`).
- **SLA** (when a top-level [`sla:` block](/faucet-stream/reference/config/#sla) is configured) reads the
  persisted run history and reports staleness of the last successful run vs
  `max_staleness_secs` and volume-baseline warm-up state — read-only.

Child invocations (parent/child matrix rows) are listed but not probed — their
configs depend on parent records that only exist at run time. Probe messages are
scrubbed for resolved secrets before printing.

`--profile <name>` / `FAUCET_PROFILE` selects a named overlay from `profiles:` before
probing (same semantics as `run` and `validate`).

See the [Troubleshooting](/faucet-stream/cookbook/troubleshooting/) cookbook page for
reading the output and common failures.

## `test`

```bash
faucet test tests/*.yaml                    # run every case; exit code = # of failed cases
faucet test tests/orders.yaml --filter null # only cases whose name contains "null"
faucet test tests/*.yaml --json             # machine-readable { total, passed, failed, tests }
faucet test tests/*.yaml --clock 2026-03-01 # default ${now.*} clock for cases without clock:
```

Runs fixture-based, **fully-offline** pipeline tests. Each case in a spec file
feeds sample records through the real transform → quality → contract path with
an in-memory source, sink, and DLQ — the configured source and sink are never
built or contacted — and asserts the output records, DLQ routing, counts, or an
expected failure. The **exit code equals the number of failed cases** (clamped
to 255), so CI gates on it directly.

Flags:

| Flag | Purpose |
|------|---------|
| `--filter <substring>` | Run only cases whose name contains the substring. |
| `--json` | Emit the JSON report instead of the human checklist. |
| `--clock <value>` | Default `${now.*}` clock for cases without `clock:` (RFC 3339 or `YYYY-MM-DD`). |
| `--profile <name>` | Profile overlay applied to referenced configs (same semantics as `run`). |
| `--resolve-secrets` | Resolve secrets-manager directives in referenced configs. Default: offline, directives stay unresolved. |
| `--env-file <path>` / `--no-env-file` | Same `.env` handling as `run` / `validate`. |

`faucet schema test` prints the spec file's JSON Schema. See the
[Testing pipelines](/faucet-stream/cookbook/testing/) cookbook page for the spec grammar,
matching semantics, and a CI recipe.

## `dlq`

Inspect, replay, and discard the dead-letter-queue envelopes a pipeline's `dlq:`
sink wrote. A DLQ *location* is a local `.jsonl` file, a directory of `*.jsonl`
files, or a glob.

```bash
faucet dlq inspect ./dlq/breaches.jsonl                          # breakdown + sample
faucet dlq replay pipeline.yaml --from ./dlq/breaches.jsonl --dry-run
faucet dlq replay pipeline.yaml --from ./dlq/breaches.jsonl      # re-feed through the pipeline
faucet dlq discard ./dlq/breaches.jsonl --reason contract --before 7d
```

**`faucet dlq inspect <location>`** — group envelopes by reason and error kind
with a sample.

| Flag | Effect |
|------|--------|
| `--reason <r>` | Only include envelopes with this reason (`partial` / `dlq_all` / `quality` / `schema_drift` / `contract`). |
| `--limit <n>` | Sample size. Default: 5. |
| `--encryption-key <k>` | Key for a DLQ sealed at rest by its sink's `encryption` block (a `file` sink writing uncompressed JSON Lines, or the deprecated `jsonl` sink); repeat for rotated keys. Sealed lines without a matching key are counted as *encrypted*, never mistaken for malformed. Requires an `encryption`-feature build. |
| `--encryption-key-file <path>` | Read a DLQ key from a file (repeatable). `FAUCET_DLQ_ENCRYPTION_KEY` also supplies `--encryption-key`; both keep the key out of `ps` and shell history. Keys are redacted from faucet's output. |
| `--json` | Emit a JSON summary. |

**`faucet dlq replay <config> --from <location>`** — re-feed the quarantined
payloads through the config's transforms → quality → contract → sink. Rows that
fail again go to a *fresh* DLQ, never back to the source.

| Flag | Effect |
|------|--------|
| `--from <location>` | DLQ location to replay from (required). |
| `--reason <r>` | Replay only envelopes with this reason. |
| `--encryption-key <k>` | Key for a sealed DLQ (repeatable). When omitted, the `encryption` block of the config's own `dlq:` sink (JSON Lines `file`, or `jsonl`) is used automatically. |
| `--encryption-key-file <path>` | Read a DLQ key from a file (repeatable). `FAUCET_DLQ_ENCRYPTION_KEY` also supplies `--encryption-key`; both keep the key out of `ps` and shell history. Keys are redacted from faucet's output. |
| `--failed-dlq <path>` | Where re-failed rows go. Default: a `replay-failed.jsonl` sibling of the source. |
| `--row <id>` | Which root of the config to replay through. Default: the first root. |
| `--all-rows` | Replay every envelope through the row, whichever pipeline and row wrote it. By default only the envelopes the selected row (of the config's `name:`) dead-lettered are replayed; the rest are reported as skipped. |
| `--dry-run` | Report what would be replayed without writing. |
| `--json` | Emit a JSON result. |
| `--env-file <path>` / `--no-env-file` / `--profile <name>` | Same config-load handling as `run`. |

**`faucet dlq discard <location>`** — remove processed envelopes from the
backlog. The DLQ file is not rewritten (a running pipeline may be appending
to it): discarded envelopes are listed in a `<file>.discarded` sidecar that
every reader skips, and their payloads stay on disk until `--purge`.

| Flag | Effect |
|------|--------|
| `--reason <r>` | Only discard envelopes with this reason. |
| `--before <when>` | Only discard envelopes older than an RFC 3339 timestamp or a relative age (`7d` / `24h` / `30m`). |
| `--delete` | Only record the discard, without copying the envelopes to a `<file>.archived` sibling. |
| `--purge` | Physically remove every discarded envelope from the DLQ files (implies `--delete`). Without it a discarded envelope's payload stays on disk, hidden from readers — use `--purge` to remove data that must not be kept. Rewrites each file atomically and refuses a file that changes meanwhile, so run it while nothing writes the DLQ. An encrypted file is re-sealed (fresh header and integrity trailer, current key), which needs `--encryption-key`. |
| `--reseal-plain` | For a sealed (encrypted) DLQ: record again, sealed with the key, the discard entries written without it (lines discarded before the file was sealed). Those entries are otherwise not honoured — `inspect`, `replay` and `--purge` report how many — and their lines are read. Does nothing else; needs `--encryption-key`. |
| `--encryption-key <k>` | Key for a sealed DLQ (repeatable). Kept/archived lines stay sealed verbatim; decryption happens only in memory for filtering. |
| `--encryption-key-file <path>` | Read a DLQ key from a file (repeatable). `FAUCET_DLQ_ENCRYPTION_KEY` also supplies `--encryption-key`; both keep the key out of `ps` and shell history. Keys are redacted from faucet's output. |
| `--json` | Emit a JSON result. |

See the [Dead-letter queues](/faucet-stream/cookbook/dlq/) cookbook page for the envelope
shape and the inspect → fix → replay → discard workflow.

## `verify`

Prove a destination matches its source **by content** (#701): compare key
ranges by digest, bisect to the differing keys, report them, and optionally
repair exactly those keys through the row's sink.

```bash
faucet verify pipeline.yaml                          # exit code = differing keys
faucet verify pipeline.yaml --json
faucet verify pipeline.yaml --repair --allow-delete  # re-sync, deleting destination-only rows
faucet verify pipeline.yaml --row orders --max-differences 50
```

| Flag | Effect |
|------|--------|
| `--row <id>` | Which root row to verify. Default: the first root. |
| `--repair` | Re-sync missing / changed keys through the sink (`write_mode: upsert`). |
| `--allow-delete` | With `--repair`, also delete rows only the destination has. |
| `--dry-run` | With `--repair`, plan without writing. |
| `--max-differences <n>` | Report at most this many differences (the count keeps going). |
| `--clock <when>` | The `${now.*}` clock the compared run used (RFC 3339 or a date), so a dated destination from an earlier run can be verified. Default: now. |
| `--json` | Emit the machine-readable report. |
| `--env-file <path>` / `--no-env-file` / `--profile <name>` | Same config-load handling as `run`. |

A scan that stops early (`max_rows_scanned`) is not a pass: the command exits
non-zero even when no difference was found yet. `max_differences` caps only the
listing: the report's `differences_found` keeps the full count (the exit code),
a repair covers every difference found, and a post-run repair that re-synced
all of them leaves the run green. Rows are matched on the sink's `key` or `verify.key`; a keyless table is
refused. The `verify:` block (see [config](/faucet-stream/reference/config/#verify)) also runs the
comparison after every successful run. Cookbook: [Content
verification](/faucet-stream/cookbook/verify/).

## `rollback`

Undo a run (#706): delete the rows it appended, restore the journaled
before-images of the keys it upserted, or swap back the table it overwrote —
then rewind the row's bookmark so the next run re-reads what was undone.

```bash
faucet rollback pipeline.yaml --list                 # undoable runs, newest first
faucet rollback pipeline.yaml --run <id> --dry-run
faucet rollback pipeline.yaml --run <id>
faucet rollback pipeline.yaml --run <id> --force     # restore keys a later run changed
```

| Flag | Effect |
|------|--------|
| `--run <id>` | The run to undo — the id `faucet run` prints per row (the value of `_faucet_run_id`). Required unless `--list` or `--resume`. |
| `--row <id>` | The row the run wrote. Default: search every root row's state. |
| `--list` | List the undoable runs instead; an interrupted rollback is marked. |
| `--resume` | Finish every interrupted rollback of the config's root rows (`--row` to pick one), exactly as it was requested. See [Interrupted rollbacks](/faucet-stream/cookbook/rollback/#interrupted-rollbacks). |
| `--dry-run` | Show what would change without changing anything. |
| `--force` | Restore keys a later run changed since (otherwise they are conflicts that block the rollback). |
| `--json` | Emit a machine-readable report. |
| `--env-file <path>` / `--no-env-file` / `--profile <name>` | Same config-load handling as `run`. |

A blocked rollback (conflicts without `--force`) exits with the conflict count
and changes nothing. Runs are undoable only when made with a `rollback:` block
(see [config](/faucet-stream/reference/config/#rollback)). Cookbook: [Undoing a
run](/faucet-stream/cookbook/rollback/).

## `contract`

```bash
faucet contract pipeline.yaml                       # validate + human summary
faucet contract pipeline.yaml --export contract     # canonical contract JSON
faucet contract pipeline.yaml --export json-schema  # standalone JSON Schema
faucet contract pipeline.yaml --export openlineage  # OpenLineage schema facet
```

Validates the config's `pipeline.contract:` block (a malformed contract exits
non-zero with the compile error) and prints a summary of the promised fields,
constraints, and breach policy — or, with `--export`, a machine-readable
artifact for downstream consumers. Offline-safe: secrets are never fetched.
Requires the `contract` Cargo feature (in the default build). See the
[Data contracts](/faucet-stream/cookbook/contracts/) cookbook page.

## `masking`

```bash
faucet masking pipeline.yaml     # validate + per-destination rule breakdown
faucet masking                   # auto-discover faucet.yaml in cwd
```

Validates the config's `pipeline.masking:` block (a malformed policy exits
non-zero with the compile error) and prints, per destination sink, which rules
apply — the fast way to confirm `applies_to` scoping. Offline-safe: secrets are
never fetched. Requires the `masking` Cargo feature (in the default build). See
the [masking](/faucet-stream/cookbook/masking/) cookbook page.

## `policy`

```bash
faucet policy pipeline.yaml                          # the config's own policy: block
faucet policy pipeline.yaml --policy eu-pii.yaml     # merged with a policy file
faucet policy pipeline.yaml --row customers --json
```

Evaluates a [data-flow policy](/faucet-stream/cookbook/policies/) against a config and
prints, per row, the labelled columns heading into each sink (with how they
were labelled — by name, through a rename, or conservatively past an opaque
transform — and whether the row's masking provably masks them) and every
violated rule. Exit code = violation count, so it doubles as a CI gate.
Offline-safe. The same verdict refuses `faucet run` and is reported by
`validate` / `plan` / `doctor` (`--policy` on each). `faucet schema policy`
prints the JSON Schema. Requires the `policy` Cargo feature (in the default
build).

## `profiling`

```bash
faucet profiling show pipeline.yaml                    # latest profile + drift per root row
faucet profiling show pipeline.yaml --row invoices --full --json
faucet profiling reset pipeline.yaml                   # forget the whole baseline
faucet profiling reset pipeline.yaml --column amount   # re-baseline one column
```

Inspects or re-baselines the learned column profiles a config's
[`profiling:`](/faucet-stream/reference/config/#profiling) block keeps in its `state:` store. `show`
prints, per root row, the baseline depth, the latest run's per-column
statistics (null rate, type mix, distinct, numeric / string summary, top
values) and its drift findings; `--full` dumps every column's full profile.
`reset` drops the stored history (or one column's with `--column`) so the next
`min_history` runs learn the new normal — for a planned migration or a
legitimate step change. `--row` narrows to one root row; both accept `--json`.
`faucet schema profiling` prints the block's JSON Schema. See the
[column profiling](/faucet-stream/cookbook/profiling/) cookbook page.

## `status`

```bash
faucet status pipeline.yaml                 # one screen, every row
faucet status pipeline.yaml --row orders    # one row
faucet status pipeline.yaml --probe         # also ask sinks (watermarks, staging) and sources (lag)
faucet status pipeline.yaml --json          # machine-readable
```

Answers, per matrix row (or topology sink node), *is this healthy, when did it
last succeed, how far behind is it, what failed, and where does the next run
resume* — without running anything. It reads the run-outcome marker and run
lease every real run keeps in the `state:` store, the SLA and profiling
histories, the rollback markers, a `catalog:` store's run history when the
config has one, and the backlog of a local JSON Lines DLQ (a `file` sink writing
uncompressed JSON Lines, or the deprecated `jsonl` sink).

```text
pipeline shop (3 rows) — FAILED    state: file
  row        status    last success            bookmark               lag  dlq  next run resumes at
  customers  ok        2026-09-26 06:10 (2h)   updated_at=2026-09-26  —    0    updated_at=2026-09-26
  orders     FAILED    2026-09-25 23:00 (9h)   lsn=0/3A00F128         412 MiB 17   lsn=0/3A00F128 (sink watermark agrees)
             └ last error: Sink: deadlock detected (2026-09-26 02:14, run 01a0…)
             └ exactly-once: state seq 42 · sink seq 42 · Agree → next run trusts the state
             └ DLQ: 17 record(s), oldest 2026-09-26 02:14 (6h)
  refunds    warming   never                   —                      —    0    full snapshot
```

Health, worst last: `ok`, `running` (a live run lease), `warming` (never
completed a run), `unknown` (no durable state, or unreadable), `degraded` (an
SLA breach — including a `max_lag_*` source-lag threshold —, a DLQ backlog,
a last run that sent sink writes to the DLQ, column-profile drift, a crashed
run's lease, or the state store ahead of the sink watermark), `failed` (the most recent run
failed). Child rows aggregate under their parent (bookmark count, failed
invocations, worst health). **Exit code:** `0` healthy (`ok` / `running` /
`warming`), `1` degraded or unknown, `2` failed — usable from cron or a
Nagios-style check. Each field is read independently: an unreachable state
backend or DLQ is reported on its row, never failing the command. `--probe`
reads each exactly-once row's committed sink watermark (read-only) and says
whether it agrees with the state store and which side the next run trusts, and
asks each `write_mode: overwrite` row's sink whether its `…__faucet_ovw` staging
object exists (`present` / `absent` / `unknown`; without `--probe` a failed
overwrite run is reported as an *unverified* `unknown`), and asks each
lag-reporting source (`postgres-cdc`, `mysql-cdc`, `mssql-cdc`, `mongodb-cdc`,
`oracle-cdc`, `kafka`, `kinesis`, `dynamodb` streams) how far behind its head the stored bookmark is — without
`--probe` the **lag** column shows what the source reported when the last run
ended. The `batches` field (and a detail line when not all committed) says how
the last run's sink writes ended (#737).
The `--json` document is the `StatusReport` schema in
[`docs/openapi.yaml`](/faucet-stream/reference/http-api/#pipeline-status-and-state). See the
[state and status cookbook](/faucet-stream/cookbook/state-and-status/).

## `state`

```bash
faucet state show   pipeline.yaml [--row R] [--json]
faucet state set    pipeline.yaml --row R --bookmark '{"updated_at":"2026-09-19T00:00:00Z"}' [--yes]
faucet state reset  pipeline.yaml --row R [--parent-key K] [--include-markers] [--rewind-token] [--yes]
faucet state export pipeline.yaml [-o state-backup.json]
faucet state import pipeline.yaml state-backup.json [--to-state postgres://…] [--overwrite] [--yes]
```

Inspects and operates on a pipeline's durable state — every key under its
namespace `{name}::…` in the `state:` store(s):

- **`show`** — each row's bookmark (an exactly-once envelope unwrapped, its
  sequence shown), child / shard sub-bookmarks, markers (SLA, profiling,
  rollback, run outcomes, a live run lease), plus the pipeline's
  replication / backfill markers and keys of rows the config no longer has.
- **`set`** — move one row's bookmark (`--parent-key` for a child row). Prefix
  a typed parent ID with `json:`, for example `--parent-key json:7` for a
  numeric ID or `--parent-key 'json:"7"'` for a string. An unprefixed argument
  addresses an existing rendered suffix. On an
  exactly-once row the envelope is kept: its sequence is never lowered and is
  raised to the sink's committed watermark when that is ahead, so the next run
  honours the new position instead of re-anchoring to the sink's
  (`--skip-watermark-check` skips reading the watermark — the command refuses
  when it cannot be read).
- **`reset`** — forget one row's bookmark(s) so its next run re-syncs from the
  start. The reset plan includes retained bookmark aliases, and applying it
  clears those aliases before the current bookmark. Stop concurrent writers
  before resetting. `--include-markers` also forgets its SLA / profiling
  baselines, run outcomes and rollback markers. An exactly-once row keeps its envelope with a
  null bookmark at the sink-safe sequence; `--rewind-token` instead deletes
  the sink's commit token too (sinks that support it: postgres / sqlite /
  mysql).
- `set` and `reset` take `--legacy-format` to write the pre-versioning bookmark
  shape during a rolling upgrade while an older cluster member is still
  running; `PUT` / `DELETE /v1/state` choose it the same way the server's runs
  do.
- **`export`** — the versioned document `{version: 1, pipeline, exported_at,
  keys}` (run leases excluded) on stdout or `-o FILE`. File exports replace an
  existing backup atomically once the new content has been written and synced.
- **`import`** — restore an export into the config's store, or another with
  `--to-state` (`postgres://…`, `redis://…`, `file:DIR` or a directory,
  or a `{type, config}` document for a persistent store). Import refuses a
  namespace that already holds state unless `--overwrite` is set. It also
  refuses a document for another pipeline or a newer format version.
  Overwrite deletes omitted keys directly under the pipeline namespace.
  It preserves omitted descendant keys because the prefix may also belong
  to another pipeline.
  A write to one atomic-batch store is all-or-nothing when no stale keys
  need deleting. Imports spanning stores or deleting stale keys report the
  changes each store acknowledged before a failure.

Every mutation prints the plan (before / after) first and needs `--yes`, an
interactive confirmation on a terminal, or `--dry-run` to stop at the plan.
Writing state commands reserve the pipeline namespace in each affected store
before planning and applying the change. A live run lease blocks the change,
including with `--force`. The flag still permits inspecting a dry-run plan
under a lease or ignoring stale `catalog:` run history. When the `catalog:`
run history cannot be read (an unreachable store), `set`, `reset` and `import`
refuse, `--force` included, because "no run in flight" cannot be known;
`--ignore-unreadable-history` proceeds anyway (it logs a warning, and the
state-store lease check still applies). With `--json`, the confirmation preview
goes to stderr so stdout carries exactly one document, the result. The writing commands
require state listing and atomic conditional writes. During a mixed-version
upgrade, stop older writers before changing state because those writers do
not check the reservation.

## `catalog`

*(requires the `catalog` build feature — included in `full`)*

```bash
faucet catalog datasets --config pipeline.yaml                 # list catalogued datasets
# From cli/examples, after running the catalog example:
faucet catalog datasets --config csv_to_jsonl_with_catalog.yaml --kind file --q metadata_demo --json
faucet catalog show 3f2a9c1e0b7d4a55 --config pipeline.yaml    # detail (id prefix ok)
faucet catalog lineage --config pipeline.yaml --root 3f2a9c1e0b7d4a55 --depth 3
faucet catalog annotate 3f2a9c1e0b7d4a55 --config pipeline.yaml \
  --owner team-bi --consumer revenue-dashboard=dashboard --contact "#bi" --columns amount,currency
```

Browses the [Data Movement Catalog](/faucet-stream/cookbook/catalog/) named by the
config's `catalog:` block: the dataset list (newest activity first, `--kind` matches the connector type /
`--q` filters), one dataset's detail (schema timeline with diffs, recent
volume, upstream/downstream edges, declared owners / consumers, and the
column profiles recorded by a `profiling:` pipeline), and the lineage graph.
All subcommands accept `--json`; `--config` auto-discovers `faucet.yaml` in
cwd when omitted. `annotate` is the one write: it sets a dataset's owners
(`--owner`, repeatable; replaces the list) and upserts declared consumers
(`--consumer NAME[=KIND]`, repeatable, with `--contact` / `--columns` for the
consumers named in that call; `--replace` drops the unlisted) — what
[`plan --impact`](#plan) names, and takes the full dataset id (a prefix is
refused, so a write can never land on the wrong dataset). The others are
read-only and accept a unique id prefix, matched against every catalogued
dataset.

## `usage`

*(requires the `catalog` build feature — included in `full` and the prebuilt
binaries, not in the default `cargo install` build)*

```bash
faucet usage [--config PATH] [--since WHEN] [--until WHEN] [--pipeline NAME] \
             [--tenant ID] [--by pipeline|row|dataset|sink|day|tenant] [--limit N] [--json]
```

Aggregate the cost & usage records (#704) a config's `catalog:` store has
accumulated: runs, rows in / out, estimated bytes, duration, backend
requests, the priced estimate and the hosted per-row equivalent, one row per
group plus a total. `--since` / `--until` take RFC 3339 or `YYYY-MM-DD`
(half-open window). `--tenant` keeps only invocations run for one
[tenant](/faucet-stream/cookbook/embedded-integrations/) and `--by tenant` groups by it.
Estimates use each run's `usage:` pricing table; a
connector that reported no cost signal is marked *compute not reported*.
`faucet run --output json` carries the same record per row under `usage`, and
`run`'s text summary prints one usage line per invocation. See the
[usage cookbook](/faucet-stream/cookbook/usage/).

`faucet run` also takes the run-budget flags `--max-records N`,
`--max-bytes BYTES`, `--max-duration-secs SECS` and `--allowed-sink SINK`
(repeatable), merged with the config's `budget:` block (#703).

## `template`

*(requires the `templates` build feature — included in `full`)*

```bash
faucet template register  tenant-sync.yaml --store sqlite:./faucet-templates.db
faucet template register  tenant-sync.yaml --id tenant-sync --tag dev --description "per-tenant events"
faucet template register  tenant-sync.yaml --launch            # register AND make live
faucet template register  hub/source-templates/acme/billing.yaml --launch   # kind: source-template → id = its hub id
faucet template register  hub/sink-templates/faucet-hq/bigquery.yaml --launch         # kind: sink-template
faucet template register  ops/prod.yaml --launch               # kind: deployment
faucet template list      --store sqlite:./faucet-templates.db
faucet template list      --kind sink-template                  # one kind only
faucet template show      tenant-sync --store sqlite:./faucet-templates.db --version 2
faucet template promote   tenant-sync --tag prod --version dev  # move an environment channel
faucet template launch    tenant-sync --version pre-prod        # move `stable` (the release lever)
faucet template rollback  tenant-sync                           # re-launch `previous`
faucet template deprecate tenant-sync --reason "superseded"      # retire (`--undo` revives)
faucet template deprecate tenant-sync --version 5 --reason "bad build"  # retire one version
faucet template run       tenant-sync --store sqlite:./faucet-templates.db \
  --version prod --param tenant_id=acme --param-env API_HOST=eu.example.com
faucet template run       acme/billing --sink faucet-hq/bigquery --sink-version stable \
  --param api_token="$TOKEN" --param bq_project=my-project    # source × sink, composed at run time
faucet template run       acme/billing --sink faucet-hq/bigquery --overlay prod \
  --param state_dsn="$STATE_DSN"                              # + a deployment overlay
faucet template run       crm --sink files --select deal_lines --include-parents eligible   # a subset of the streams
faucet template rows      crm --sink files [--select … --include-parents …] [--no-state] [--json]  # list rows / preview a selection
faucet template delete    tenant-sync --store sqlite:./faucet-templates.db --version 1
faucet template test      suite.yaml                            # suite names a config path — no registry
faucet template test      suite.yaml --store sqlite:./faucet-templates.db --select prod
faucet template test      orders.yaml                           # a template's own tests: bundle, offline
faucet template test      orders@3 --store sqlite:./faucet-templates.db   # run v3's bundle and record the result
faucet template register  orders.yaml [--launch] --store …    # register (runs + records its tests); launch needs passing
faucet template launch    orders --version 3 --store …        # only a passing version takes a label
faucet template run       orders --version 2 --allow-untested --store …   # a pinned, unlabelled, non-passing version; labelled + audited
faucet template revalidate --store … [--json]                 # re-test label holders + rollback targets under this release
faucet template sync      --store sqlite:./faucet-templates.db --config sync.yaml --dry-run   # pull remote origins (RFC 0006)
faucet template sync      --store sqlite:./faucet-templates.db --config sync.yaml --origin platform
faucet template publish   platform-nightly --store sqlite:./faucet-templates.db --config sync.yaml --origin platform
```

Register a template **once**, then trigger runs by id — the register-once /
trigger-by-id model. The registry holds four kinds of document, told apart by
their `kind:` line: a **`source-template`** (one system — connector, shared
transforms, streams with write preferences), a **`sink-template`** (one
destination), a **`deployment`** (the operational blocks — state, DLQ,
notifications, SLA — overlaid on a composed run with `--overlay`), and a
complete **`pipeline`**. A source template is run with
`--sink <id>` and composes with that registered sink template at run time (the
[Template Hub](/faucet-stream/cookbook/template-hub/) model); a pipeline runs alone; a sink
template is never run on its own. A document without `kind:` still registers
as a pipeline but prints a deprecation notice — add `kind: pipeline`. See the
[Parameters & pipeline templates](/faucet-stream/cookbook/templates/) cookbook page.

| Flag | Purpose |
|------|---------|
| `--store <url>` | Registry location: `sqlite:<path>`, a `postgres://…` URL, or `memory`. Same grammar as `catalog.url` and `faucet serve --history` — point `serve` at the same URL to trigger these templates over HTTP/MCP. Env: `FAUCET_TEMPLATE_STORE`. SQL stores need `serve-history-sqlite` / `serve-history-postgres`. |
| `--id <slug>` | *(register)* Registry id (`^[a-z0-9][a-z0-9_-]*$`). Derived from the config's `name:` when omitted. A source / sink template is always registered under its own `name` — an explicit `--id` must match it. |
| `--kind <source-template\|sink-template\|deployment\|pipeline>` | *(list)* Show only templates of one kind. `list` prints a KIND column either way. |
| `--sink <id>` | *(run)* For a source template: the registered sink template to compose with. Required for a source template; refused for a pipeline. |
| `--sink-version <n\|channel>` | *(run)* Version of the sink template. Default `stable`. |
| `--overlay <id\|path>` | *(run)* A deployment overlay for the composed run: a registered `kind: deployment` id, or a path to a deployment file. |
| `--overlay-version <n\|channel>` | *(run)* Version of a registered overlay. Default `stable`. |
| `--description <text>` | *(register)* Shown by `list` / `show`. Carried forward from the previous version when omitted. |
| `--launch` | *(register)* Launch the new version immediately, making it `stable`. Off by default — registering a build must never move existing callers. |
| `--tag <channel>` | *(register)* Point an assignable channel at the new version; repeatable. *(promote)* The channel to move. One of the closed set: `dev`, `test`, `staging`, `pre-prod`, `canary`, `prod`. The derived channels (`stable`, `previous`, `newest`) cannot be assigned — `stable` moves only via `launch`. |
| `--version <n\|channel>` | *(show / run / delete / promote / launch)* Version selector: an exact number or a channel name. Defaults to `stable` for `show`/`run`/`promote` and to `newest` for `launch`. For `delete`, omitting it removes **every** version; giving one removes just that version. For `promote`, it is the *target* — `--tag prod --version dev` copies whatever `dev` names today. |
| `--reason <text>` | *(deprecate)* Why the template is being retired; surfaced to anyone who triggers it. |
| `--undo` | *(deprecate)* Revive instead of retire. |
| `--version <n\|channel>` | *(deprecate)* Retire (or revive) only this version. It still runs when pinned, with a warning; `newest` skips it and `launch` refuses it. |
| `--param <NAME=VALUE>` | *(run / rows)* Supply a declared param (bare `NAME` reads `$NAME` upper-cased). Repeatable. A `type: list` param takes a JSON array (`--param tables='["orders","customers"]'`) or, for a list of strings, comma-separated text (`--param tables=orders,customers`); with `rows`, a source template's `for_each` streams list one row per item (placeholder items without it), and `--select` takes the rendered names. |
| `--param-env <NAME[=VALUE]>` | *(run)* Override an environment variable for this materialization only. Repeatable. |
| `--limit <n>` | *(run)* Stop after writing this many records. On a `write_mode: overwrite` row the sample is staged and then discarded — the destination is left unchanged. |
| `--select` / `--only` / `--skip` / `--tag` / `--status` / `--include-parents` | *(run / rows)* Run — or, with `rows`, preview — only some of the template's rows: a source template's streams, a pipeline's matrix rows. The same selection model as `faucet run`; for a source template only the selected streams are composed, so a stream the sink cannot run does not block the others. A topology template refuses any selection. See [Running a subset of streams](/faucet-stream/cookbook/templates/#running-a-subset-of-streams). |
| `--no-state` | *(rows)* Skip each row's `faucet status` view (last success / failure, bookmark age, lag, health). |
| `--suite <path>` | *(test)* Positional: the suite file (YAML or JSON). `faucet schema template-test` prints its schema. |
| `--select <n\|channel>` | *(test)* Override the suite's own `select:`. Ignored when the suite's `template:` is a path. A suite for a source template names its sink under `sink:` (a registered id, or a path when `template:` is a path) and `sink_select:`; every case then exercises the composed pipeline. |
| `--filter <pattern>` | *(test)* Run only cases whose name matches; `*` wildcards, otherwise an exact match. |
| `--config <path>` | *(sync / publish)* The sync file naming the remote origins — the same file `faucet serve --templates-sync` takes. `faucet schema templates-sync` prints its schema. Requires the `templates-sync` feature. |
| `--origin <name>` | *(sync)* Pull only this origin (default: all). *(publish)* The origin to write to (required). |
| `--dry-run` | *(sync)* Plan and print what would change without touching the registry. *(run)* Materialize and validate without writing to any sink. |
| `--json` | Machine-readable output for every subcommand. |

Every `register` appends a new **numeric version** (auto-incrementing from 1) and
**does not move existing callers** — the 20 most recent per id are kept. Making a
version live is the separate `launch` step, so a template is `draft` until
something is launched, then `launched`, and `deprecated` once retired (a
deprecated template keeps serving pinned and `stable` callers, but every trigger
warns; `delete` is the hard stop).

On top of the numbers sits a **closed set of channels**. Three are **derived** and
never assignable: `stable` (the launched version — the default when no
`--version` is given), `previous` (the rollback target), and `newest` (the build
tip). Six are **assignable** with `promote`: `dev`, `test`, `staging`,
`pre-prod`, `canary`, `prod`. There is deliberately no `latest` — it means both
"newest build" and "current release", so it is rejected with a message naming
`stable` and `newest`. An unknown channel name is rejected with the valid list;
deleting a version drops any channel and launch-log entry aimed at it.

Promote a version up the channels as it earns trust, then `launch` it when it
should become what unpinned callers get; `rollback` re-launches `previous`.
`list` shows each template's status, live version, and build tip; `show` prints
every version with the channels pointing at it plus the launch history.
`faucet template show <id> --clean` instead prints **only** the pure template
config — comments stripped, re-emitted as canonical YAML — so it pipes cleanly to
a file (`… --clean > template.yaml`); `${param.…}` placeholders are preserved.
`faucet template run` executes through the identical path as `faucet run`, so
observability, lineage, notifications, the catalog, and SLA evaluation all behave
the same. The stored body is verbatim — `${env:…}` / `${vault:…}` resolve at
trigger time, never at registration. For a source template, `run --sink <id>`
composes the two registered documents (params merged, each stream's write mode
resolved against the sink's capabilities) and prints the per-stream plan before
running; the composed pipeline is named after the source template, so its state
keys survive swapping the sink.

`faucet template test` sweeps a template's **parameter space** offline: each case
materializes the template exactly as a real trigger would, then expands it and
compiles each row's transform chain (or validates the graph, in topology mode).
No network, no data, no sink. Cases come from three places — hand-written
`cases:`, a generated `combine:` product (with `exclude:` and an all-pairs
`pairwise:` reduction), and `auto:` cases derived from the template's own
`params:` — and a `behavioral:` block runs fixture records through the real
pipeline with `faucet test`'s matchers. When the suite's `template:` names a
readable config path, no registry is involved at all, so a template can be tested
before it is ever registered. The exit code is the failed-case count, mirroring
`faucet test`. See
[Testing the parameter space](/faucet-stream/cookbook/templates/#testing-the-parameter-space).

Given a template file with a `tests:` block, `faucet template test` runs that
**bundle** offline (companions and shared suites from `--hub`); given
`<id>@<version>` with `--store`, it runs the registered version's bundle and
**records** the result on it (`--no-record` to just look; `--filter` needs
`--no-record`, since a subset is not a result). `register` runs and records the
new version's bundle itself. Every label move (`launch`, `rollback`, `promote`,
`register --launch` / `--tag`, `sync`) needs a `passing` version, with no override;
after a template's first launch, `template run` of a pinned version that holds no
label and is not passing needs `--allow-untested`. `faucet template revalidate`
re-runs the tests of every label holder and rollback target under the running
faucet release, records the results, never moves a label, and exits with the
number that no longer pass. `--require-tests` and `--skip-tests-reason` were
removed. See
[Template tests and labels](/faucet-stream/cookbook/templates/#template-tests-and-labels).

## `hub`

```bash
faucet hub list      [--hub ./hub] [--sort name|stars|updated] [--json]
faucet hub check     --source faucet-hq/example-rest-api --sink faucet-hq/bigquery [--overlay ops/prod.yaml]  # per-stream write modes + typed config validation; exit≠0 if incompatible or invalid
faucet hub compose   --source faucet-hq/example-rest-api --sink faucet-hq/sqlite [--overlay ops/prod.yaml] --out my-pipeline.yaml
faucet hub matrix    --format table|markdown|json [--out FILE]
faucet hub lint      [--hub ./hub] [FILE…]                   # publishability lint + typed config validation
faucet hub rows      faucet-hq/example-csv [--sink faucet-hq/jsonl] [--select …] [--state] [--json]  # streams + metadata, or a pipeline file's rows
faucet hub import    openapi https://api.example.com/openapi.json --owner acme [--out .] [--include '/v1/*'] [--dry-run] [--format json]  # draft source template + suite
faucet run           --source faucet-hq/example-csv --sink faucet-hq/jsonl                   # runs offline
faucet validate      --source faucet-hq/example-rest-api --sink faucet-hq/bigquery [--show-composed]
faucet schema source-template | sink-template | deployment
```

The Template Hub composes a `kind: source-template` (one system, its shaping,
its streams and their write preferences) with a `kind: sink-template` (one
destination and its `per_stream` addressing) into an ordinary pipeline config
at run time. See the [Template Hub cookbook](/faucet-stream/cookbook/template-hub/) and
the generated [source × sink matrix](/faucet-stream/reference/template-hub-matrix/).

| Flag | Purpose |
|------|---------|
| `--source <id\|path>` / `--sink <id\|path>` | The pairing. A path is used as-is; an id resolves to `<hub>/source-templates/<id>.yaml` / `<hub>/sink-templates/<id>.yaml`, where `id` is `owner/name` (a community template under `source-templates/<owner>/`) or a bare `name` (shorthand for the official `faucet-hq/name`). An optional `@stable` (default) / `@newest` / `@N` selects a catalog version when the hub's `index.json` records history. |
| `--hub <dir\|github:owner/repo[@ref][/path]\|URL>` | Where ids resolve. A directory, or a GitHub repository laid out like `hub/` (`github:faucet-hq/template-hub`, `github:acme/catalog@v2/hub`, `https://github.com/acme/catalog/tree/main/hub`), fetched through the GitHub contents API and cached under `~/.cache/faucet/hub/` pinned to the ref's commit — one request per run when unchanged, the cached snapshot with a warning when offline (`FAUCET_HUB_OFFLINE=1` skips the network). `GITHUB_TOKEN` is used when set, and `FAUCET_GITHUB_TOKEN_<OWNER>` (owner upper-cased, `-` → `_`) takes precedence for that owner's repositories. Repeat `--hub` (or separate with commas, also in `$FAUCET_HUB`) to search several hubs in order: a bare id resolves in the first hub that has it, and a miss names every hub searched. Default: `$FAUCET_HUB`, else `./hub` when it exists, else the public hub `github:faucet-hq/template-hub`. |
| `--source-hub` / `--sink-hub` / `--overlay-hub <hub>` | *(run / validate / compose / check)* Look up that side in its own hub instead of the `--hub` list. A single locator can also name its hub inline: `--source github:acme/private-hub:acme/erp` (hub, colon, id). The composed config's header comment records which hub each side came from. |
| `--trust <owner\|id>` | *(run / validate / compose / check)* Allow a community template (owner outside `faucet-hq`, or any template from a hub other than `faucet-hq/template-hub`) to use `${env:}` / `${file:}` / secret directives, `${sources.*}` / `${sinks.*}` / `${vars.*}` references and connectors that run a program, and (from a remote hub) to name local paths, local or private network addresses, `file:` URLs, listeners, settings that turn off verification or this machine's own credentials; without it such a template is refused. Repeatable; `'*'` trusts all. |
| `--sort name\|stars\|updated` | *(list)* Order by id, by stars (most starred first), or by the newest version's date. Stars, dates and open issues come from the catalog's `index.json` (`trust`) and are shown as columns; `--json` includes each entry's `trust` block. |
| `--overlay <id\|path>` | *(compose / check, and `run` / `validate`)* A `kind: deployment` overlay applied over the pairing: a path, or an id under `<hub>/deployments/`. `check` also verifies every stream it names exists; `lint` accepts deployment files and flags literal credentials. |
| `--out <file>` | *(compose / matrix)* Write to a file instead of stdout. |
| `--param <NAME=VALUE>` | *(compose / rows)* A declared param value. A source template's `for_each` stream repeats once per item of a list param, so `compose` refuses until every such list is passed (`--param tables='["orders"]'`) — the printed config holds real rows; `rows` lists placeholder items without it. |
| `rows <source\|pipeline.yaml>` | List a catalog source template's streams (with `--sink`, their write resolution and guarantees against that sink) or a pipeline file's matrix rows — the same report as `GET /v1/templates/{id}/rows`. The selection flags preview a run set (exit≠0 when it would be refused); `--state` also reads each row's status from the composed run's state store. |
| `--format table\|markdown\|json` | *(matrix)* Terminal table, the docs page, or `index.json`. |
| `import openapi <URL\|PATH>` | Create a draft source template from an OpenAPI 3.x / Swagger 2.0 document: `source-templates/<owner>/<name>.yaml` and `tests/<owner>/<name>/suite.yaml` under `--out` (default `.`). Deterministic; refuses to overwrite a changed file without `--force` and prints the diff. What it maps, and the decision report: [Importing a template](/faucet-stream/cookbook/template-hub/#importing-a-template-from-an-openapi-description). |
| `--owner <login>` / `--name <name>` | *(import)* The namespace (required) and the template name (default: a slug of `info.title`). |
| `--include <glob>` / `--exclude <glob>` | *(import)* Path filters (`*`, `?`), repeatable. More than 200 `GET` operations need `--include`. |
| `--server <index\|url>` | *(import)* The `servers[]` entry that becomes the `api_root` default (default: the first). |
| `--test-sink <path>` | *(import)* The sink template the draft suite composes with, from the hub root (default `sink-templates/faucet-hq/sqlite.yaml`). |
| `--dry-run` / `--force` / `--allow-remote-refs` | *(import)* Print instead of writing; replace changed files; follow `$ref`s to other hosts or absolute locations (refused by default). |
| `--format yaml\|json` | *(import)* `yaml`: the report on stderr (and the files on stdout with `--dry-run`); `json`: one document with the report, both files and their paths. |
| `--json` | Machine-readable output. |

`check` and `lint` exit non-zero on any incompatible stream / finding, so both
gate a catalog in CI. `check` (and the matrix) also refuses a pairing whose
streams — or the items of a `for_each` stream — render the same `per_stream`
destination ([Template Hub](/faucet-stream/cookbook/template-hub/#a-sink-template)).

## `notify`

*(requires the `notify` build feature)*

```bash
faucet notify test pipeline.yaml --event run_failure
faucet notify test --event circuit_open        # auto-discover faucet.yaml
```

Fires one **synthetic** event through the config's `notifications:` rules using
the real delivery path (no pipeline runs) — the fast way to confirm a Slack /
PagerDuty / webhook channel is wired correctly. `--event` accepts any event
kind (`run_failure`, `run_success`, `sla_breach`, `circuit_open`,
`contract_abort`, `dlq_threshold`, `scheduler_stuck`, `profile_drift`,
`change_requested`, `budget_exceeded`, `connection_needs_reauth`,
`log_export_failed`). The event
carries the row `faucet-notify-test`, so it never shares a real run's PagerDuty
dedup key; a failure-class test incident is resolved right after the trigger
unless `--keep-open`. Exits non-zero when no rule delivered the event or any
delivery failed. `--profile` / `FAUCET_PROFILE` selects an overlay. See the
[Notifications](/faucet-stream/cookbook/notifications/) cookbook page.

## `logs`

*(requires the `otel` build feature)*

```bash
faucet logs ship                                   # auto-discover faucet.yaml
faucet logs ship pipeline.yaml --spool /var/lib/faucet/logs
faucet logs ship --spool ./spool --endpoint http://collector:4318 --protocol http --json
```

Delivers every undelivered run-log line `faucet run` / `faucet schedule` left
in a spool directory ([Shipping logs](/faucet-stream/operations/observability/#shipping-logs)),
using the config's `observability.otel` collector and `observability.logs`
settings; `--endpoint` / `--protocol` / `--spool` override them (with no config,
`--endpoint` is required). Runs another process is shipping (its `.lock` is
held) are left alone. Stops after `--timeout-secs` (default 60). The exit code
is the number of runs this pass left undelivered (0 = everything shipped);
runs a live process is still writing are reported (`in_progress_elsewhere` in
`--json`) but not counted — suitable for a cron job or a sidecar.

## `mirror`

*(Formerly `faucet replicate`, still accepted as an alias.)*

```bash
faucet mirror pipeline.yaml                 # bulk snapshot, then stream CDC; Ctrl-C to stop
faucet mirror                               # auto-discover faucet.yaml in cwd
faucet mirror pipeline.yaml --env-file prod.env
faucet mirror pipeline.yaml --no-env-file
faucet mirror app.yaml --profile prod       # apply a named profile overlay
faucet mirror status pipeline.yaml          # per-table phase / progress / lag / last error
faucet mirror status pipeline.yaml --json
```

`faucet mirror status` reads the mirror's state store (it does not connect to
the source) and prints one line per table — phase, snapshot progress, change
records routed, lag and the last error; `--json` emits the same report as
[`GET /v1/mirror/{name}`](/faucet-stream/reference/http-api/#mirror-status). With a
[`mirror.tables`](/faucet-stream/reference/config/#multi-table-mirror-mirrortables) block one
`faucet mirror` replicates a whole set of tables over one change stream.

Bulk-snapshots a database table and then hands off to **change-data-capture from
a position captured *before* the snapshot**, producing a true mirror (no gap, no
duplicate rows) when paired with `write_mode: upsert`. The config must contain a
top-level `mirror:` block (see [config reference](/faucet-stream/reference/config/#mirror));
`faucet run` ignores that block, exactly as it ignores `schedule:`.

It runs two phases in order:

1. **Bulk snapshot** — the `replication.snapshot.source` (a non-CDC query reader)
   back-fills the destination through the same sink and pipeline-level transforms.
2. **CDC handoff** — the `pipeline.source` CDC connector streams every change
   committed after the captured position over the snapshot baseline.

When `replication.continuous` is `true` (the default) the CDC phase is a
**long-running foreground process** — stop it with Ctrl-C or SIGTERM; the
in-flight page flushes at the next page boundary before the process exits. With
`continuous: false` it drains CDC once and exits. A [durable state
backend](/faucet-stream/cookbook/state/#state-stores) (`file` / `redis` / `postgres`, not
`memory`) is required so an interrupted run resumes correctly.

Flags:

| Flag | Purpose |
|------|---------|
| `--profile <name>` | Select a named overlay from `profiles:` (also settable via `FAUCET_PROFILE`; the flag wins). Same semantics as `run` / `validate`. |
| `--env-file <path>` / `--no-env-file` | Same `.env` handling as `run` / `validate`. |

See the [replication cookbook](/faucet-stream/cookbook/replication/) for the correctness
model, the resume behaviour, and the per-database retention caveats.

## `backfill`

```bash
faucet backfill pipeline.yaml --from 2026-06-01 --to 2026-07-01 --window 1d
faucet backfill pipeline.yaml --from 2026-06-01 --to 2026-07-01 --window 1d --dry-run
faucet backfill pipeline.yaml --from 2026-06-01 --to 2026-07-01 --window 1d --resume
faucet backfill pipeline.yaml --from-bookmark '42' --to-bookmark '99' --bookmark-field seq
```

Replays a bounded historical window: chunks `[from, to)` into contiguous
half-open window units, runs each through the normal pipeline path with its
`${backfill.*}` tokens substituted and the `${now.*}` clock set to the window
start, and records durable, resumable progress in the config's `state:` store.
Each unit has a scoped state key (`{name}::backfill::{range_hash}::{unit}`) that
keeps its bookmark separate from the forward-sync bookmark. Delivery is
at-least-once. Pair it with `write_mode: upsert`. The exit code is the
failed-unit count when units fail.

| Flag | Purpose |
|------|---------|
| `--from` / `--to` | Wall-clock range: RFC3339 or `YYYY-MM-DD` (midnight in `--timezone`). Half-open. |
| `--window <dur>` | Chunk size (`45s`, `30m`, `6h`, `1d`, `1w`). Default: the config's `backfill.window`; omitted = one unit. |
| `--from-bookmark <v>` | Bookmark mode: seed the scoped state key with this value (JSON or bare string) and run one unit. Requires a `state:` block. |
| `--to-bookmark <v>` / `--bookmark-field <f>` | Upper bookmark bound: drop records whose field orders after the bound. |
| `--concurrency <n>` | Max window units in flight. Default: `backfill.concurrency`, else 1. |
| `--timezone <IANA>` | Date-boundary / `${now.*}` timezone. Default: `backfill.timezone`, else UTC. |
| `--row <id>` | Which root row to backfill (required when the config has several). |
| `--into <sink>` | Redirect writes to a named `pipeline.sinks` template (staging-first). |
| `--dry-run` | Print the planned units without executing. |
| `--resume` / `--restart` | Continue from matching saved progress / reset progress for this configuration and replay the range. |
| `--json` | Machine-readable plan/report. |
| `--profile` / `--env-file` / `--no-env-file` | Same semantics as `run` / `validate`. |

See the [backfill cookbook](/faucet-stream/cookbook/backfill/) and the
[`backfill:` config block](/faucet-stream/reference/config/#backfill).

## `feed`

`faucet feed <verb>` manages [feeds](/faucet-stream/cookbook/feeds/) straight
in their stores, the way `faucet template` manages templates: `--store <url>`
(or `FAUCET_FEED_STORE`) names the run history a server keeps its feed
definitions in, and the events are in the feed store that history implies (or
a `--feed-store NAME=URL`). It starts no delivery runs; a server does.

```bash
export FAUCET_FEED_STORE=postgres://faucet@db/faucet
faucet feed create -f orders-feed.yaml
faucet feed token create orders shop            # the token is printed once
echo '{"order_id": 1}' | faucet feed push orders
faucet feed list
faucet feed show orders
faucet feed pause orders archive --reason "warehouse maintenance"
faucet feed replay orders archive --to-time 2026-11-15T00:00:00Z
faucet feed skip orders archive --from 41 --reason "malformed order"
```

`skip --from <seq>` names the position you read: the skip applies only while the
delivery is still there, so running it again cannot skip a second event.
Without `--from` the skip is relative to the position and is deprecated.

The verbs are `list`, `show`, `create`, `apply`, `delete`, `pause`, `resume`,
`deliver-now`, `replay`, `skip`, `recover`, `adopt-store`, `events`, `tail`, `stats`,
`cursor`, `push`, `send` and `token create|list|revoke`. `send` posts events
to a running server over HTTP as a sender would and needs no `--store`. Every
verb and flag is in the
[feeds reference](/faucet-stream/reference/feeds/#faucet-feed). Requires the
`feeds` Cargo feature.

## `schedule`

```bash
faucet schedule pipeline.yaml                  # run on cron schedule, foreground; Ctrl-C to stop
faucet schedule pipeline.yaml --once           # run exactly once now, then exit
faucet schedule pipeline.yaml --env-file prod.env
faucet schedule pipeline.yaml --no-env-file
faucet schedule app.yaml --profile prod        # schedule with a named profile overlay applied
```

Runs a pipeline on a recurring cron schedule in a **long-running foreground process**. The config
must contain a top-level `schedule:` block (without one, faucet errors and suggests `faucet run`).
Requires the `schedule` Cargo feature (included in `full`).

- Stop with Ctrl-C or SIGTERM; an in-flight run is cancelled at its next page boundary and flushes
  for up to `shutdown_grace_secs` (default 30), then the process exits 130 (0 when no run was in
  flight).
- `--once` ignores cron timing and runs the pipeline exactly once immediately — handy for testing
  a scheduled config or for one-shot container invocations.
- Missed ticks are skipped, not backfilled. A run that starts late emits
  `faucet_schedule_run_lateness_seconds` for monitoring.

Flags:

| Flag | Purpose |
|------|---------|
| `--once` | Run exactly once now, then exit. Ignores cron timing. |
| `--profile <name>` | Select a named overlay from `profiles:` (also settable via `FAUCET_PROFILE`; the flag wins). Same semantics as `run` / `validate`. |
| `--env-file <path>` / `--no-env-file` | Same `.env` handling as `run` / `validate`. |

See the [scheduling cookbook](/faucet-stream/cookbook/scheduling/) for worked examples, the overlap-policy
decision tree, the resilience/supervisor model, and the full metric set to scrape.

## `serve`

```bash
FAUCET_SERVE_AUTH_TOKEN=s3cret faucet serve --listen 0.0.0.0:8080
faucet serve --no-auth                             # explicit opt-in; required if no token
faucet serve --history sqlite:/var/lib/faucet/runs.db --default-config defaults.yaml
```

Runs a **long-running HTTP control plane** that accepts pipeline configs over REST, executes them
under bounded concurrency (reusing the same executor as `faucet run`), and exposes status / cancel /
list / SSE-logs endpoints plus `/healthz`, `/readyz`, and `/metrics`. Requires the `serve` Cargo
feature (included in `full`).

Unlike the other commands, `serve` takes **no config file** — configs arrive per request. Auth is
mandatory: pass `--auth-token`/`FAUCET_SERVE_AUTH_TOKEN`, the `--read-token`/`--write-token`/`--admin-token` trio, or `--no-auth` to explicitly disable it
(absent both, startup fails).

Selected flags (`faucet serve --help` for the full list):

| Flag | Purpose |
|------|---------|
| `--listen <addr>` | Bind address (default `127.0.0.1:8080`; env `FAUCET_SERVE_LISTEN`). |
| `--auth-token <t>` / `--no-auth` | Bearer token (prefer the env var) or explicit no-auth opt-in. |
| `--allow-unauthenticated-network` | With `--no-auth`, allow a non-loopback `--listen` (`0.0.0.0`, `::`, a LAN address). Without it that combination refuses to start; with it the server logs a warning. Env: `FAUCET_SERVE_ALLOW_UNAUTHENTICATED_NETWORK`. |
| `--auth-config <path>` | RBAC principals file (`{ name, token, role }`; roles `viewer`/`operator`/`admin`) — enables role enforcement + the `GET /v1/audit` log. Tokens resolve `${env:}` / `${file:}` / secret-manager references at startup; an unresolvable one refuses the start. Mutually exclusive with `--auth-token`/`--no-auth`. |
| `--allow-unverified-tls` | Let a config submitted over HTTP or MCP turn off certificate or host-key verification (`insecure_skip_verify`, `trust_server_certificate`, SFTP `known_hosts: {mode: insecure}`, …). Off by default (`403`); never for a tenant. See [Reference policy](/faucet-stream/reference/http-api/#reference-policy). |
| `--policy-trust-caller-attributes` | Trust the sink `attributes` of configs submitted over HTTP or MCP (and of template sinks a caller's param values choose) for data-flow policy, as if the operator wrote them. Off by default: such attributes never satisfy a `require` rule and every `when.sink`-scoped rule applies to such a sink. Only for a server whose every caller is the policy owner. Env: `FAUCET_SERVE_POLICY_TRUST_CALLER_ATTRIBUTES`. See [Who may set attributes](/faucet-stream/cookbook/policies/#who-may-set-attributes). |
| `--allow-host-credentials` | Let a config submitted over HTTP or MCP authenticate with the server's own identity: its environment, instance or workload role, application-default credentials, local credential files, OS authentication. Off by default (`403`); never for a tenant; also lets a caller's template params reach such a connector. Keep it off on a server that runs callers' configs with an IRSA, workload-identity or managed-identity role. Env: `FAUCET_SERVE_ALLOW_HOST_CREDENTIALS`. See [Reference policy](/faucet-stream/reference/http-api/#reference-policy). |
| `--allow-listen <ADDR:PORTS>` | Where a config submitted over HTTP or MCP may open a listener (a `webhook` source's `listen_addr`, any field annotated `x-faucet-resource: listen`): `ADDR:PORT` or `ADDR:FIRST-LAST`, an IPv6 address in brackets (`[::]` also covers `0.0.0.0`). Repeatable or comma-separated; `FAUCET_SERVE_ALLOW_LISTEN`. Default `127.0.0.1:29100-29199,[::1]:29100-29199`; `none` allows no listener. The server's own `--listen` port is never available. Never for a tenant. See [Listeners](/faucet-stream/reference/http-api/#listeners). |
| `--allow-subprocess-connectors` | Let a config submitted over HTTP or MCP use connectors that run a program on the host (`singer`). Off by default (`422`); configs for a tenant are refused regardless, registered templates are always allowed. See [Subprocess connectors](/faucet-stream/reference/http-api/#subprocess-connectors). |
| `--grafana-url <URL>` | Base URL of a Grafana with faucet's dashboards imported (`observability/grafana/`). `GET /v1/overview` returns a link per section to the matching dashboard over the same range (the console's [Overview](/faucet-stream/cookbook/web-console/#overview) does not show them). An `http(s)` URL without credentials, a query or a fragment. Env `FAUCET_SERVE_GRAFANA_URL`. |
| `--allow-path-root <dir>` | Directory a config submitted over HTTP or MCP may read or write local files under (connector paths, `${file:}`, state / DLQ / lineage files). Repeatable. Default: the working directory and the system temp directory. See [Reference policy](/faucet-stream/reference/http-api/#reference-policy). |
| `--allow-url-scheme <scheme>` / `--allow-url-host <host>` | Restrict the URLs a submitted config may connect to (repeatable or comma-separated; `*.example.com` matches subdomains). Default: any, except link-local and cloud-metadata hosts, which are reachable only when listed. |
| `--allow-env <name>` | Environment variable a submitted config may read through `${env:}` / `${secret:}` (`NAME` or `PREFIX*`). Default: none. |
| `--allow-secret-scheme <scheme>` | Secret-manager scheme (`vault`, `aws-sm`, `gcp-sm`, `azure-kv`) a submitted config may resolve with the server's credentials. Default: none. |
| `--tenant-path-root <dir>` | Confine the local paths of a config submitted for a tenant to `<dir>/<tenant id>`. Default: `<data dir>/tenants` (`$FAUCET_DATA_DIR`, else `~/.faucet`), so a tenant never shares a directory with another tenant or with the server's working and temp directories. With persistence off and a read-only root filesystem the directory is not writable: mount a volume or set `--tenant-path-root`. |
| `--tenant-allow-internal-host <host\|cidr>` | A host or CIDR network (`10.1.0.0/16`) a config submitted for a tenant may reach although it is loopback, private or link-local. Repeatable or comma-separated; exact hosts and CIDR networks only, no wildcards. Default: none. A tenant's literal URLs are refused when private at submit time, and every run of a tenant (a template's run included) executes under the same refusal: the HTTP clients drop private resolved addresses and refuse private redirect hops. The private hosts an operator's template names literally in its stored body are allowed for that template's runs without listing them here; a host that arrives through a param, a tenant connection or a notification is never allowed by that rule. A tenant's connections, its notification channels (when saved and when sent), and the run's lineage transport are held to the same refusal. A connector that dials with its own driver (PostgreSQL, Redis, Kafka, …), and a tenant's own state store, are checked at submit time by their literal host and the addresses it resolves to, and checked again when the run starts: each name is resolved then (at most 16 at a time, 5 seconds each, so a run naming N hosts whose lookups all hang waits up to ⌈N/16⌉ × 5 seconds before it fails), and a name that does not answer, or no longer passes, fails the run with an error naming the connector field and host. A name re-pointed between that start check and the connection is the residual, because the driver does its own lookup. Separate from `--allow-url-host`, which lists hosts for every submitted config and does not open an internal host to tenants. |
| `--read-token <t>` / `--write-token <t>` / `--admin-token <t>` | The three-token shorthand for the same RBAC (`viewer` / `operator` / `admin`) with no file to author — prefer the env vars `FAUCET_SERVE_{READ,WRITE,ADMIN}_TOKEN`. Any subset may be set; mutually exclusive with `--auth-token` / `--auth-config` / `--no-auth`. See the [role × route matrix](/faucet-stream/reference/http-api/#role--route-matrix). |
| `--max-concurrent-runs <n>` / `--max-queued-runs <n>` | Concurrency + queue caps (429 past the queue). |
| `--max-run-concurrency <n>` | The most connections or fetches one run may ask for (`concurrency` on a submit); default 1024. A larger request is refused (422); a stored run above it is clamped when it executes. |
| `--header-read-timeout-secs <n>` | A client has this long (default 15) from the first byte of a request head to send all of it, else the connection is closed. An idle keep-alive connection is closed after 75 s. Must be > 0. |
| `--request-body-idle-timeout-secs <n>` | A request body may stall this long (default 30) between reads before the request is cut; responses such as the log tail are not affected. Must be > 0. |
| `--request-body-total-timeout-secs <n>` | A request body must be complete this long (default 300) after the request reached its handler, however steadily it trickles in; the idle timeout above only bounds the gaps. Raise it for large uploads over slow links. Must be > 0. |
| `--write-timeout-secs <n>` | A response write may make no progress this long (default 30) before the connection is dropped: a client that stops reading, including an SSE tail, is cut. Must be > 0. |
| `--max-connections-per-peer <n>` | Connections one client may hold at once, counted per IPv4 address (an IPv4-mapped IPv6 address counts as its IPv4 address) and per IPv6 /64 (default half of `--max-connections`); further ones are answered `503`. `0` disables the cap. Behind a proxy every client shares the proxy's address, so leave this high or `0` there. The `503` answers themselves are bounded (64 at once); past that a refused connection is closed without an answer. |
| `--max-connections <n>` | Connections served at once (default 4096); more are answered `503` with `Retry-After` and closed, so health probes still get an answer. |
| `--shutdown-connection-grace-secs <n>` | After the runs drained on a shutdown signal, connections still open after this long (default 10) are dropped. |
| `--run-log-level <level>` | The level per-run logs (live tail, durable store, OTLP shipping) are captured at: `error`, `warn`, `info`, `debug`, `trace` or `off`. Default: the server's own `--log-level`. Set it to keep `info` run logs while stderr is quieted. |
| `--refuse-trigger-loops` | Refuse to start when the catalog suggests a `dataset_updated` trigger loop. Default: warn (`faucet_serve_dataset_trigger_loop_suspected`) and let the run-time chain-depth and fire-rate guards enforce. |
| `--history <url>` | Where the run history lives: runs and their logs, the audit log, idempotency keys, the catalog, usage, templates, change requests, tenants, schedules and policy versions. **Default: a SQLite file, `$FAUCET_DATA_DIR/history.db`** (`~/.faucet/history.db` when `FAUCET_DATA_DIR` is unset; `/var/lib/faucet/history.db` in the container image), created with its directory (`0700`) on first start. A directory that cannot be used refuses to start, naming the fix — the server never falls back to memory on its own — and a second server on the same default file refuses too (give it its own `FAUCET_DATA_DIR`). `sqlite:<path>` or a `postgres://…` URL (Postgres for several replicas or `--cluster`) chooses another store. `memory` keeps nothing across a restart: an explicit opt-in that warns at start, shows in `/readyz` (`history: {kind, persistent: false}`) and as a banner in the console, and refuses policy edits. Env: `FAUCET_SERVE_HISTORY` — prefer it for a URL with a password, which `ps` would otherwise show. See [Backup and restore](/faucet-stream/operations/backup/). |
| `--default-config <path>` | Workspace defaults merged under every submitted run. |
| `--cors-origin <origin>` | Allow-list a browser origin (repeatable; CORS off by default). |
| `--allowed-host <host>` | A host name clients reach the server by (repeatable or comma-separated; `*` for any; env `FAUCET_SERVE_ALLOWED_HOSTS`). Set, any other `Host` gets `403`. Unset, only a `--no-auth` server on loopback checks `Host` (allowing `localhost`, `127.0.0.1`, `[::1]` and its listen address). Health and metrics probes are exempt. |
| `--allowed-origin <origin>` | A browser origin (`https://app.example`) that may send `POST`/`PUT`/`PATCH`/`DELETE` besides the server's own and the `--cors-origin` list (repeatable; env `FAUCET_SERVE_ALLOWED_ORIGINS`). A state-changing request with any other `Origin` gets `403`. |
| `--lease-ttl-secs <n>` | Run-ownership lease TTL (default 30, at least 3: the lease is renewed every ttl/3) for multi-instance orphan fencing on a shared persistent backend — set above worst-case stalls. See the [serve cookbook](/faucet-stream/cookbook/serve/#multi-instance-orphan-recovery-run-ownership-leases). |
| `--metrics-idle-timeout-secs <n>` | Counter and histogram series not updated for this many seconds leave `/metrics` until emitted again (default 86400; env `FAUCET_SERVE_METRICS_IDLE_TIMEOUT_SECS`). Gauges never expire. `0` keeps every series. |
| `--cluster` | Enable cluster mode: instances pull-balance `pending` runs from the shared `--history` DB and provide crash-failover. Requires an explicit `--history` every replica shares (`postgres://…`; `sqlite:<path>` only when every replica runs on one host): the default per-host SQLite file is refused, since replicas on different hosts would each keep their own. See [Running a cluster](/faucet-stream/cookbook/cluster/). |
| `--cluster-poll-secs <n>` | Claim-loop poll interval in seconds (default `2`). Also the maximum lag before a cross-instance cancel is propagated to the executing instance. |
| `--cluster-max-attempts <n>` | Maximum total attempts (including crash-failovers) before a run is poisoned and marked `failed` (default `3`). |
| `--pool <name>` | An execution pool this replica serves (#957). Repeatable or comma-separated; env `FAUCET_SERVE_POOLS`. Default: `default` only. A clustered replica claims only runs (and shards) in its pools; a submission to a pool no live member serves — or, unclustered, one this server does not serve — is a `422`. See [Execution pools](/faucet-stream/cookbook/cluster/#execution-pools). |
| `--pool-wait-timeout-secs <n>` | With `--cluster`: fail a pending run whose pool no live member has served for `n` seconds (error `pool_unavailable`). Unset: such runs stay pending. Must be > 0. |
| `--body-limit-bytes` / `--shutdown-grace-secs` / `--retain-terminal-runs-secs` / `--idempotency-retention-secs` | Tuning knobs. |
| `--shutdown-inline-grace-secs` | After the drain window, how long shutdown still waits for a rollback, verify repair or DLQ replay running inside a request (they have no cancel signal and must finish their rewind). Default 30; raise it together with the Helm `terminationGracePeriodSeconds`. New ones are refused while the server drains. |
| `--no-ui` | Disable the embedded web console at runtime even when the binary was built with `serve-ui`. |
| `--local-output-retention-days <n>` | How long the local files a run's sinks wrote (jsonl/csv/parquet) are kept before the retention GC reclaims them (default `7`; env `FAUCET_LOCAL_SINK_OUTPUT_RETENTION_DAYS`). `0` disables the automatic sweep. See [Local output retention](#local-output-retention). |
| `--local-output-in-flight-grace-secs <n>` | Never delete a local output touched within this many seconds — the guard against unlinking a file a run is still writing (default `60`; env `FAUCET_LOCAL_SINK_OUTPUT_IN_FLIGHT_GRACE_SECS`). Raise it above the longest expected gap between a slow source's pages; `0` disables it. |
| `--preview-local-outputs` | Serve **dataset previews** of the local files this server's sinks wrote — read their first N rows back into the console (env `FAUCET_SERVE_PREVIEW_LOCAL_OUTPUTS`). **Off by default**: it returns file *contents* over HTTP, so it is a local-testing convenience. See [Dataset preview](#dataset-preview-of-local-outputs). |
| `--preview-default-rows <n>` | Rows a preview loads when the request omits `row_count_to_load` — the soft cap (default `500`; env `FAUCET_SERVE_PREVIEW_DEFAULT_ROWS`). `0` = the whole dataset by default. |
| `--preview-max-rows <n>` | Ceiling on one preview's rows — the hard cap (default `5000`; env `FAUCET_SERVE_PREVIEW_MAX_ROWS`). A larger `row_count_to_load` is clamped to it, never honoured. **`0` lifts the ceiling**, which is what makes `row_count_to_load=all` load an entire dataset. |
| `--otel-config <path>` | OTLP export for the server: a YAML/JSON file in the shape of a pipeline config's [`observability.otel`](/faucet-stream/operations/observability/) block (env `FAUCET_SERVE_OTEL_CONFIG`). Traces of every run, with `export: [metrics]` the metrics `/metrics` serves, and with `export: [logs]` every run's log lines ([Shipping logs](/faucet-stream/operations/observability/#shipping-logs)). Requires the `otel` Cargo feature. |
| `--log-buffer-max-age-secs <n>` | With log shipping on: undelivered run-log lines older than this are dropped and counted (default `604800`, env `FAUCET_SERVE_LOG_BUFFER_MAX_AGE_SECS`). |
| `--log-buffer-max-bytes <n>` | With log shipping on: bound on undelivered run-log bytes; past it the oldest go first (default `1073741824`, env `FAUCET_SERVE_LOG_BUFFER_MAX_BYTES`). |
| `--log-link-template <url>` | Link to a run's logs in the log service, shown in the console and returned by the log endpoint once the local copy aged out. Placeholders `{run_id} {pipeline} {row} {tenant} {started_at} {ended_at}` (env `FAUCET_SERVE_LOG_LINK_TEMPLATE`). |
| `--log-export-notify-after-secs <n>` | Emit `log_export_failed` once a run's log export has been failing this long (default `300`). |
| `--triggers <path>` | Path to a YAML triggers file that defines event-driven watchers (object-arrival / webhook / queue-depth). Requires the `triggers` Cargo feature. See [Triggers reference](/faucet-stream/reference/triggers/). |
| `--schedules <path>` | Path to a YAML/JSON schedules file: registered templates to run on a cron, read-only in the console (schedules made through the API or console live in the run history). Requires the `schedule` and `templates` Cargo features. See [Schedules](/faucet-stream/cookbook/schedules/). |
| `--tenant-schedule-min-interval-secs <n>` | Shortest gap allowed between the ticks of a schedule a tenant owns (default and minimum `300`). Every schedule ticks at most every 5 minutes; this flag can only raise the floor for tenants. |
| `--feeds <path>` | Feeds file (YAML/JSON): event feeds senders push into and the deliveries that run pipelines over them. Read-only at runtime and wins over a stored feed of the same name. Needs a build with the `feeds` feature and a run history that survives a restart (refused with `--history memory`). Nothing feed-related runs until a feed exists. |
| `--feed-store <name>=<url>` | Define a named feed store (`sqlite:<path>` or `postgres://…`; repeatable). The `default` store follows the run history: a `feeds.db` beside a SQLite history file, or the history's PostgreSQL database through its own connection pool. A SQLite store takes one server: a cluster is refused with one. |
| `--tenant-delivery-min-interval-secs <n>` | Shortest gap allowed between two runs of a delivery of a tenant's feed (default `10`). |
| `--feeds-listen <addr>` | Serve the feed ingest routes (`POST /v1/feeds/{name}/events` and the tenant form) and `/healthz` on their own listener, so senders reach only them; the main listener then serves no ingest route. Unset: the main listener serves them. Env `FAUCET_SERVE_FEEDS_LISTEN`. See [A second listener for senders](/faucet-stream/cookbook/feeds/#a-second-listener-for-senders). |
| `--feeds-allowed-host <host>` | A host name the feeds listener answers for (repeatable; `*` = any). Without one it answers for any host. Refused without `--feeds-listen`. |
| `--feeds-max-request-bytes <n>` | The largest ingest request body the server reads, whatever a feed's `ingest.max_request_bytes` says. Default 64 MiB. |
| `--feeds-request-timeout-secs <n>` | How long an ingest request may take to send its body. Default `30`. |
| `--feeds-max-concurrent-requests <n>` | Ingest requests handled at once; past it senders get `503` and retry. Default `256`. |
| `--policy <path>` | A [data-flow policy](/faucet-stream/cookbook/policies/#where-the-policy-lives) file, read and validated at start. Under `--policy-store server` (the default) it only seeds an empty store as version 1; once a version is stored, that version stays in force and a differing file is reported (`file_drift`), not applied. Under `--policy-store file` it is the policy, read-only in the console and API. Every submission is checked against the policy in force (merged with the config's own block). Requires the `policy` feature. |
| `--policy-store server\|file` | Where the server policy lives (default `server`). `server`: the newest approved version in the run-history store is in force, changed through approved `policy_update` change requests (`POST /v1/policy`, **Policy → Edit policy**); editing needs a persistent `--history` (on the in-memory history edits answer `409`). `file`: the `--policy` file is the policy, re-read on every start; edits answer `409`; refused without `--policy`. |
| `--require-approval <kind>` | Require an approved [change request](/faucet-stream/cookbook/approvals/) before these actions happen: `run` (`POST /v1/runs` and template triggers answer with a pending request; backfills are refused; creating or editing a schedule becomes a change request, and only approved or `--schedules`-file schedules tick, see [Trust and approvals](/faucet-stream/cookbook/schedules/#trust-and-approvals)), `template_register`, `template_launch`, `template_delete`, `template_deprecate` (the last two are also gated by `template_launch`), `schedule`, `feed` (creating, editing or deleting a [feed](/faucet-stream/cookbook/feeds/#approvals) or one of its deliveries; under `run`, a feed change that adds or edits a delivery is gated too). Repeatable or comma-separated. Who may approve is the `approvals:` block of `--auth-config`. The template kinds gate the lifecycle routes and MCP tools (`409`); `template_register`, `template_launch` and `template_deprecate` cannot be combined with `--templates-sync`. |
| `--approval-expiry-secs <n>` | How long a pending change request stays approvable when `approvals.expire_secs` does not say. Default `86400`; at most `315360000` (ten years). |
| `--vault-key <key>` | Key that seals secrets at rest (AES-256-GCM; env `FAUCET_VAULT_KEY`): [tenant connection](/faucet-stream/cookbook/embedded-integrations/) credentials, and on a `--cluster` server the `secret: true` params a [template trigger](/faucet-stream/cookbook/cluster/#3-per-run-secret-template-params-need-a-vault-key) supplies; and for [feeds](/faucet-stream/cookbook/feeds/#sealing), sealed event payloads, the signature secret of a feed made through the API and a delivery's secret template params. At least 32 bytes of random key material (`openssl rand -hex 32`); a shorter key is refused at startup, and so is a key that is set but empty (unset it to run without a vault). Each sealed value is bound to its owner (tenant + connection, or the run id), so a row copied onto another record does not open. On a `--cluster` server it also seals each pending run's stored config whole before it is written to the shared history. Every cluster member needs the same key. Without it the server refuses to store or open tenant connections, a clustered server refuses template triggers that supply a `secret: true` param, and stored configs are kept as submitted. Requires the `encryption` feature (tenants also need `tenants`). |
| `--vault-previous-key <key>` | A previous vault key, tried when opening credentials or sealed params sealed before a rotation; never used to seal. Repeatable. Env: `FAUCET_VAULT_PREVIOUS_KEYS`, a comma-separated list, which keeps the keys out of the process arguments. |
| `--connect-providers <path>` | Hosted OAuth connect providers (a YAML/JSON file), validated at startup; needs `--vault-key`. |
| `--callback-concurrency <n>` | Completion callbacks this replica delivers at once (default 8), so one hung receiver no longer delays the others. |
| `--callback-host-concurrency <n>` | Deliveries in flight to one receiver host (default 1: one delivery at a time to a receiver from one replica; the order is best effort, because a retry or a deferral can reorder and replicas do not coordinate). A delivery that finds its receiver at the limit is put back with its attempt returned and retried after two seconds; the worker goes on to the other receivers' deliveries meanwhile (at most 64 such hand-backs per pass). |
| `--callback-allow-host <host>` | Restrict per-run completion callbacks to these hosts. Repeatable. Entries are normalised (case, a trailing dot, the brackets of an IPv6 literal); an entry with a scheme, path or port is refused at startup. Unset = any host except link-local / cloud-metadata addresses, which are always refused unless named here. See [Completion callbacks](/faucet-stream/reference/http-api/#completion-callbacks). |

### Optional embedded web console (`serve-ui`)

When built with the `serve-ui` Cargo feature, `faucet serve` also serves a
browser-based web console at `/` (and static assets at `/assets/*`):

```bash
cargo install faucet-cli --features serve-ui
FAUCET_SERVE_AUTH_TOKEN=s3cret faucet serve --listen 127.0.0.1:8080
# Open http://127.0.0.1:8080/ in a browser.
```

The static shell is public; all `/v1` data is bearer-gated as usual. The
browser is prompted for the token on first load; it is stored in `localStorage`
and sent on every `/v1` call. Pass `--no-ui` to disable the console at runtime
without rebuilding.

`serve-ui` implies `serve` and is included in the `full` aggregate. It ships
three additional bearer-gated endpoints:

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/v1/schemas` | Catalog of compiled sources, sinks, transforms, and state-store kinds. |
| `GET` | `/v1/schemas/{kind}/{name}` | JSON Schema for one connector, transform, pipeline block, or state store's `config` (`kind` ∈ `source`/`sink`/`transform`/`block`/`state`). 404 for unknown. |
| `POST` | `/v1/doctor` | Validate + probe a submitted config without running it. 200 (pass) / 422 (fail). Body: `{ "config": "…", "config_format": "yaml" }`. |

These endpoints require `serve` and are available regardless of `--no-ui`. See
the [web console guide](/faucet-stream/cookbook/web-console/) for the full walkthrough and
the [HTTP API reference](/faucet-stream/reference/http-api/) for the complete endpoint/schema
reference.

### Local output retention

A long-running `serve` used for local iteration accumulates real files —
`out.jsonl`, `rows.csv`, directories of rolled parquet parts. `serve` therefore
runs a **retention GC** for them: faucet records every local file its sinks open,
and a background sweeper deletes the ones past their window (default **7 days**,
`--local-output-retention-days` / `FAUCET_LOCAL_SINK_OUTPUT_RETENTION_DAYS`; `0`
disables the sweep). A pipeline can override the window for its own outputs with
the [`local_outputs:` block](/faucet-stream/reference/config/#local_outputs). Requires the `catalog`
feature; the ledger lives in the `--history` backend, so use a persistent one for
it to survive a restart.

**The one guarantee that matters:** it deletes *only* files faucet recorded as
its own sink outputs. Never a glob, never a directory — not even for "clean all"
— and never a file faucet *wrote to* but did not *create*. Point a sink at an
existing export and its record is marked `external`, which no scope will delete.

**Nor a file that is still being written.** Two checks guard that: an output whose
run is currently executing is skipped, and — because a *new* run rewriting a path
the ledger still attributes to the previous run has an id no row names yet — so is
any file touched within `--local-output-in-flight-grace-secs` (default 60). That
is a bound rather than a lock: a writer that goes quiet for longer than the grace
between pages can still, rarely, have its file taken, so raise the window for slow
sources.

Run history, catalog entries, and lineage are never touched. Data artifacts are
disposable; the record of what ran is durable — so a cleaned output keeps its
record, marked `expired`, and its run still shows in the Runs tab.

On-demand cleanup is available three ways:

| Surface | What it does |
|---|---|
| Console → **Datasets** → *Local outputs* | Per-output "delete now", "purge older than N days", and "clean all" (confirmed). Read for `viewer`; deleting needs `operator`. |
| `POST /v1/local-outputs/cleanup`, `DELETE /v1/local-outputs/{id}` | The same, over HTTP — see the [HTTP API reference](/faucet-stream/reference/http-api/#local-sink-outputs). |
| [`faucet cleanup`](#cleanup) | The same, from the CLI, against a `catalog:` store. |

### Dataset preview of local outputs

"12 records written" and "here are the 12 records" are different pieces of
information, and only one of them tells you whether the transform did what you
meant. With `--preview-local-outputs`, the console's **Datasets → Local outputs**
panel grows a *Preview* control on each tracked file / jsonl / csv / parquet output: it
reads the first N rows back and renders them as a table, so a local iteration loop
never leaves the browser.

It is a **source-backed capped read**, not a file reader. The server builds the
matching *source* connector for the output's kind (`file` → `source-file`,
`csv` → `source-csv`, `parquet` → `source-parquet`, `jsonl` → its JSON Lines
reader), pulls one page,
and stops — so previewing a 4 GiB `out.jsonl` reads its first few kilobytes.
Rows past the cap are never decoded, and a preview always says when it capped.
Each source is given the connector's defaults, which are the matching sink's
defaults — so faucet reads its own output back exactly. (jsonl and parquet are
self-describing; a CSV file does not carry its delimiter or whether row 1 is a
header, so a csv output is read comma-delimited with a header row, as the csv
sink writes it.) `.gz` / `.zst` outputs are decompressed on the way in.

**Local testing only, and off by default.** The endpoint is inert unless the flag
is set; without it every request is a `403` naming the flag, for every role. Two
properties make it safe to switch on locally:

- **No path ever comes from the request.** A preview names the *ledger id* of an
  output the server already tracks; the path comes from the row the sink wrote —
  so pointing the read at another file is not blocked, it is unrepresentable.
- **Every read is bounded**, by the two caps below and by a 30-second ceiling.

| Knob | Env | Default | Meaning |
|---|---|---|---|
| `--preview-default-rows` | `FAUCET_SERVE_PREVIEW_DEFAULT_ROWS` | 500 | Rows loaded when `row_count_to_load` is omitted (soft cap). |
| `--preview-max-rows` | `FAUCET_SERVE_PREVIEW_MAX_ROWS` | 5000 | Ceiling; a larger `row_count_to_load` is **clamped**, never honoured. |

Both are surfaced in the Helm chart (`serve.preview.*`), so a deployment can raise
or lower them without a rebuild, and both are reported on
`GET /v1/local-outputs` so the console labels its own control with the server's
real limits. Setting the soft cap above the hard cap clamps it with a warning
rather than refusing to boot — the ceiling always wins.

#### Limit, not limit/offset

There is no `offset` and no cursor, and that is a reading of what these sources
are rather than a missing feature. A `.jsonl` or `.csv` file is a sequential byte
stream with no row index, so `OFFSET 500` can only be implemented as *read the
first 500 records and throw them away* — exactly what asking for 1000 records and
keeping the tail costs. Paging would add a cursor, a state contract, and a "did
the file change between pages?" problem while buying nothing. **"Show me more" is
spelled "raise the limit"**, and because the engine *stops* rather than
truncating, raising it is cheap.

#### Reading a whole dataset

`row_count_to_load=all` (or `0`) asks for every row. Whether that is served in
full is the operator's call, not the client's:

```bash
# Previews capped at 5000 rows — a client cannot ask for more.
faucet serve --preview-local-outputs

# No ceiling: `all` really means all. The console's "All rows" button then
# loads the whole file.
faucet serve --preview-local-outputs --preview-max-rows 0
```

With a ceiling configured, `all` resolves *to the ceiling* — which is the point of
having one. With `--preview-max-rows 0` the response reports `row_limit: null`
and `preview_max_rows: null`, and the console offers "All rows" as something that
will genuinely load everything.

**Unlimited is not unbounded.** An uncapped read is unlimited in *rows* only: it
is still paged, and still stops at a response-size budget (64 MiB) and a
30-second deadline. A read stopped by any of the three bounds comes back as a
*partial answer that names the bound* — `capped_by` is `rows`, `bytes`, or
`time`, and absent when the response is the whole dataset. So asking for a
dataset larger than the server can hold gets you as much of it as fits plus the
reason it stopped, never an out-of-memory or a silently clipped table. (Only a
single page that never returns at all — 60s — fails the request, as a `503`.)

The paging is what makes those bounds work, and it is not incidental: both are
checked as pages arrive, so a read that arrives all at once cannot be
interrupted. That is why an unlimited preview asks its source for pages of 1000
rows rather than for one unbounded page.

**An `external` output is never previewed.** faucet wrote to that file but did not
create it, so its contents are not faucet's to serve — the read-side twin of the
retention GC's refusal to delete it. The output stays listed, with state
`external`, and the console renders no Preview control for it. Every served
preview also writes a `local_output.preview` audit entry (principal, output, row
count): this is the one read on the control plane that returns pipeline *data*
rather than metadata, so it is the one read worth recording.

These caps govern the **serve** preview only. `faucet preview` is a local,
deliberate, single-user command with its own `--limit` flag: a different trust
model, deliberately not sharing a knob.

Reading needs `LocalOutputRead` (`viewer` and up) — the same scope that already
lists these files. That means enabling the flag lets every viewer see the data
those pipelines wrote, which is the other reason it is opt-in. An output cleaned
by retention previews as a `409` explaining that the file is gone and the run
record was kept, never a 500. See
[`GET /v1/local-outputs/{id}/preview`](/faucet-stream/reference/http-api/#local-sink-outputs).

:::note
⚠️ `serve` executes arbitrary client-supplied configs with the server's identity (secrets, files,
network egress). Run single-tenant, authenticated, behind egress controls. See the
[serve cookbook](/faucet-stream/cookbook/serve/) for the security model and the
[HTTP API reference](/faucet-stream/reference/http-api/) for endpoints.
:::

## Environment-only mode

`faucet run --from-env` assembles a pipeline from a `FAUCET_*` snapshot
(`FAUCET_SOURCE_*`, `FAUCET_SINK_*`, `FAUCET_STATE_*`, `FAUCET_TRANSFORM_<N>_*`),
which is handy for containerized deployments where everything comes from the
environment. Nested/tagged-enum fields use a `*_JSON` suffix.

:::note
The complete config grammar (matrix, templates, vars, execution) lives in
[`cli/README.md`](https://github.com/faucet-hq/faucet-stream/blob/main/cli/README.md).
:::

## Shell completions

`faucet` supports tab-completion in two ways.

**Static script** — generate a completion script for your shell and install it
the way that shell expects:

```bash
faucet completions bash   > /etc/bash_completion.d/faucet     # bash
faucet completions zsh    > ~/.zfunc/_faucet                  # zsh (dir on $fpath)
faucet completions fish   > ~/.config/fish/completions/faucet.fish
faucet completions powershell >> $PROFILE                     # powershell
```

This completes subcommand names, flags, fixed-choice values, and file paths.

**Dynamic (recommended)** — let the binary compute completions at completion
time, so it stays in sync with the build and becomes **config-aware**. Add one
line to your shell rc:

```bash
echo 'source <(COMPLETE=bash faucet)' >> ~/.bashrc     # bash
echo 'source <(COMPLETE=zsh  faucet)' >> ~/.zshrc      # zsh
echo 'COMPLETE=fish faucet | source'  >> ~/.config/fish/config.fish
```

With the dynamic hook enabled you get runtime-aware candidates:

- `faucet schema source <TAB>` / `sink` / `transform` — the connectors and
  transforms **compiled into this binary** (a slim build lists only its own).
- `faucet run --select <TAB>` / `--only` / `--skip` — the **matrix row ids**
  from the `faucet.yaml` in the current directory.
- `faucet run --status <TAB>` — the readiness ladder
  (`mandatory active available draft archived`).
- `faucet run --tag <TAB>` — the tags present in the current config.

The config-aware providers are best-effort and read-only: they parse and expand
the local config but never resolve secrets, hit the network, or open a
connector, and fall back to no suggestions if no config is present.

## `migrate`

`faucet migrate [config]` upgrades a config written against an older `faucet`
grammar to the current shape, in place. It is **idempotent** — running it on an
already-current config changes nothing.

```bash
faucet migrate                 # migrate the discovered faucet.yaml
faucet migrate old.yaml        # migrate a specific file (rewrites it)
faucet migrate old.yaml --stdout   # print the migrated config, don't write
faucet migrate --check         # exit non-zero if a migration is needed (CI)
```

Rules applied today:

- **Top-level `source:` / `sink:` → `pipeline:`** — the pre-`pipeline` block
  shape is wrapped into a `pipeline:` map (moving `transforms:` / `state:` too).
- **Legacy auth → `{ type, config }`** — an `auth:` / `credentials:` block of
  the old `{ type, <fields…> }` shape has its fields folded into a `config:`
  sub-map, matching the current adjacently-tagged form.

Each rule is a pure, unit-tested transform. Comments are not preserved (the
config is parsed and re-serialized).

### `migrate --state`

`faucet migrate --state [config]` upgrades the pipeline's **stored state**
instead of the config: every row's bookmark is rewritten into the versioned
state envelope and, when the row's source changed its bookmark shape, migrated
to the current shape (#736). See [Upgrading faucet safely](/faucet-stream/operations/upgrading/).

```bash
faucet migrate --state orders.yaml            # rewrite every row's bookmark
faucet migrate --state orders.yaml --check    # report only; exit non-zero if any key needs work
faucet migrate --state orders.yaml --row cdc --json
```

| Flag | Meaning |
|---|---|
| `--state` | Migrate stored state rather than the config file. |
| `--check` | Report without writing; exits non-zero when a key is not current. |
| `--row <id>` | Only this matrix row. |
| `--json` | Machine-readable report (`pipeline`, `check`, `keys[]` with `row`, `key`, `owner`, `action` = `current` / `enveloped` / `migrated` / `refused`, `from_schema`, `to_schema`, `detail`). |
| `--force` | Accepted for compatibility. Migration reserves the pipeline namespace and requires an idle pipeline. |
| `--profile <name>` | Select a `profiles:` overlay (also `FAUCET_PROFILE`), so the deployed state store is the one migrated. |
| `--env-file <path>` / `--no-env-file` | The `.env` used for `${env:…}` in the config. |

A key this release cannot read (written by a newer faucet, or by another
source) is reported as `refused`, left untouched, and makes the command exit
non-zero.

## `doctor --offline`

Beyond its connectivity probes, `faucet doctor` can run a **static, offline**
config lint — no network, no credentials — ideal for CI:

```bash
faucet doctor --offline            # lint the discovered config
faucet doctor --offline --json     # machine-readable findings
```

It flags: a connector `auth: { ref }` that points at a provider missing from the
`auth:` catalog (**error**); an `auth:` provider nothing references (**warning**);
a `vars:` entry never interpolated (**warning**); and a file/append sink
(`jsonl`/`csv`/`stdout`) with `batch_size: 0`, which is a no-op (**warning**).
The command exits non-zero on any lint *error* (warnings don't fail). Secret and
`${env:…}` resolution is validated separately at config load (and by
`faucet validate`).

## `fmt`

`faucet fmt [config…]` rewrites a config into a canonical form — a stable key
order (a curated priority for well-known blocks like `version`/`name`/`pipeline`,
then alphabetical), so diffs stay meaningful and reviews stay quiet. Running it
twice is always a no-op, so `--check` is a cheap CI gate.

```bash
faucet fmt pipeline.yaml            # rewrite in place
faucet fmt pipeline.yaml --stdout   # print, don't write
faucet fmt pipeline.yaml --check    # exit non-zero if not already canonical (CI)
```

Comments are not preserved (the file is parsed and re-serialized); `!include` tags are kept, the output is the same from every build, and the file is replaced atomically.

## `explain`

`faucet explain [config]` narrates, in plain English, what a pipeline does —
source → transforms → sink, write mode/key, matrix expansion, delivery
guarantee. It is built entirely from the resolved config: **fully offline, zero
I/O, no source touched**, and secrets are never printed (only a curated
allowlist of structural fields is surfaced, and the output is scrubbed).

```bash
faucet explain pipeline.yaml          # prose
faucet explain pipeline.yaml --json   # structured
faucet explain pipeline.yaml --rows   # narrate every row of a large matrix
```

## `history`

`faucet history [config]` prints the recent run history recorded in the config's
`catalog:` store (the same backend `faucet serve` history and `faucet plan
--diff` use) — status, duration, throughput — without standing up `faucet
serve`. Read-only; requires the `catalog` build feature.

```bash
faucet history                 # table, newest first (default 20)
faucet history --limit 50      # more rows
faucet history --row us        # only runs with an invocation for row `us`
faucet history --json          # machine-readable
```

Run records are written by `faucet serve`; point `history` at the same store.
A run belongs to the pipeline when its `pipeline` label (else its name) matches
the config, the same rule `faucet status` uses; `--row` pages back through the
store (up to 50 pages) until the limit is met, and prints a note when older runs
were not searched. When the catalog store is unreachable the command fails with
an error rather than showing the empty in-memory fallback; every command that
reads the catalog (`catalog`, `usage`, `plan --impact` / `--diff`, `cleanup`)
does the same.

## `cleanup`

*(requires the `catalog` build feature — included in `full`)*

Reclaims the **local files** a pipeline's sinks wrote — `out.jsonl`, `rows.csv`,
a directory of rolled parquet parts. The manual half of the retention GC
`faucet serve` runs on a timer (see
[Local output retention](#local-output-retention)).

```bash
faucet cleanup                          # outputs past their retention window (7d default)
faucet cleanup --older-than-days 3      # regardless of per-pipeline overrides
faucet cleanup --dataset 3f2a9c1e0b7d4a55   # one dataset's outputs
faucet cleanup --run 01a033bc-30f1-74a2-…   # clean up after one run
faucet cleanup --output 9f2b1c4d5e6f7a8b    # one file
faucet cleanup --all --dry-run          # what "clean all" would remove
faucet cleanup --all --yes              # every tracked output (confirmed)
faucet cleanup --store sqlite:./faucet-catalog.db --json
faucet cleanup --all --yes --in-flight-grace-secs 0   # nothing is running
```

The ledger of outputs lives in the config's `catalog:` store — the same one
`faucet run` / `schedule` / `mirror` record into and `faucet serve --history`
browses — so `--store` can point at a server's store directly.

**Which pipeline's outputs.** With a config, every scope except `--output` is
limited to that config's pipeline (its `name:`, else the file stem) — other
pipelines sharing the store keep their files and their own retention.
`--pipeline <name>` names another one; with `--store` and no `--pipeline`, the
sweep covers every pipeline in the ledger.

**`--retention-days` vs `--older-than-days`** — easy to conflate, and they do
different things:

| Flag | Kind | Meaning |
|---|---|---|
| `--retention-days <n>` | *policy* | The window the bare (expired-only) sweep measures against, overriding the config's `local_outputs.retention_days`. Reads `FAUCET_LOCAL_SINK_OUTPUT_RETENTION_DAYS` when unset, so it matches the `faucet serve` default. `0` = keep forever. It applies only to outputs that recorded no window of their own: a run that recorded `local_outputs.retention_days` keeps that window (use `--older-than-days` to purge regardless). |
| `--older-than-days <n>` | *scope* | Selects everything older than `n` days **ignoring every retention setting**, including per-pipeline overrides. `0` matches every output and needs `--yes`. |

So `--retention-days 3` means "treat 3 days as this store's policy and collect
what that policy has expired"; `--older-than-days 3` means "delete anything older
than 3 days, whatever the policy says".

**What it will and will not delete.** Only paths faucet recorded as its own sink
outputs. Never a glob, never a directory, and never a file faucet *wrote to* but
did not *create* — point a sink at an existing export and its ledger row is
marked `external`, which no scope (including `--all`) will delete. Run history,
catalog entries, and lineage are untouched: a cleaned output keeps its record,
marked `expired`.

`--all` deletes files that are still inside their retention window, so it
requires `--yes` (or `--dry-run`) — as does `--older-than-days 0`, which matches
every output and is `--all` under another name. Every scope reports what it
skipped and why — a "0 files" answer always comes with the reason.

**Files being written are skipped.** An output touched within
`--in-flight-grace-secs` (default 60) is left alone and reported as `in_flight`,
because a writer may still hold it — including a `faucet serve` in another
process sharing this store, whose runs this command cannot see. Pass
`--in-flight-grace-secs 0` when you know nothing is running.

## `run --output`

`faucet run … --output json` (or `ndjson`) emits a machine-readable end-of-run
summary instead of the human line, keeping stdout otherwise clean (logs stay on
stderr) so `faucet run` is composable in CI / cron / Slack:

```bash
faucet run pipeline.yaml --output json      # one JSON document: per-row + totals
faucet run pipeline.yaml --output ndjson     # one JSON object per matrix row
```

The document's own `status` is `ok`, `failed` or `cancelled`; `cancelled`
(a SIGTERM / Ctrl-C stop, exit code 130) wins over the other two and does not
change any row's status. Each row reports `status` (`ok`, `failed`, or `skipped` for a row that never
ran because its parent or a `depends_on` row failed — counted under
`totals.skipped`, not `totals.failed`), `error` (the failure message, redacted),
`rows_in` / `rows_out`, `duration_ms`, `dlq_count`, `bookmark` (after the run),
`batches` (how its sink writes ended — see
[batch outcomes](/faucet-stream/cookbook/dlq/#seeing-what-happened-to-each-batch)),
`source_lag` (how far the source was behind its head at the end) and `run_id`
(what [`faucet rollback --run`](/faucet-stream/cookbook/rollback/) takes). `rows_in` is
`null` unless a `lineage:` or `catalog:` block turns input sampling on. The
exit code is unchanged (non-zero on failure). Secret material
is scrubbed from the output. With log shipping on (`export: [logs]`), the JSON
document also carries `log_export` — whether the run's log lines reached the
collector (`status`, `pending_lines`, `dropped_lines`, `last_error`) — and the
text output ends with `logs: exported` or `logs: N lines pending — run "faucet
logs ship"`.
