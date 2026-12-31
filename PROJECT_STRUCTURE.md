# Project structure

Where everything lives in the faucet-stream repository. For how the pieces fit
together at run time, see the [architecture guide](docs/architecture/README.md);
to start contributing, see [CONTRIBUTING.md](CONTRIBUTING.md).

The workspace has <!--COUNT:crates-->117<!--/COUNT--> crates: <!--COUNT:sources-->44<!--/COUNT-->
source connectors, <!--COUNT:sinks-->35<!--/COUNT--> sink connectors and
<!--COUNT:common-->27<!--/COUNT--> shared connector libraries, plus the core, auth, state,
lineage, transform and test crates below.

```
Cargo.toml                    — workspace manifest
crates/
  core/                       — faucet-core: shared types, traits, pipeline, transforms, config
    src/schema_quality.rs     — the config schema quality checker (rules for typed, documented config schemas)
    src/file_format/container/avro_schema.rs — inferred Avro schema checks across files
    tests/fixtures/orc/       — ORC timestamp, writer-zone and decoder regression fixtures
  auth/                       — faucet-auth: shared OAuth2 / token-endpoint providers
  registry/                   — faucet-registry: build any connector from its `type:` name + JSON config, and the shared auth catalog (for embedders; the CLI re-exports it)
  source/                     — source connectors (rest, graphql, xml, grpc, *-cdc, kafka, s3, azure-blob, redshift, clickhouse, pubsub, delta, databricks, iceberg, dynamodb, oracle, oracle-cdc, singer, duckdb, sqs, nats, rabbitmq, sftp, file, feed, …)
    postgres/src/columnar.rs  — scalar Arrow batches from the PostgreSQL query cursor
    mysql/src/columnar.rs     — scalar Arrow batches from the MySQL query cursor
    duckdb/src/columnar.rs    — scalar Arrow batches conformed from DuckDB's own Arrow chunks
    mssql/src/columnar.rs     — scalar Arrow batches from the SQL Server row stream
    redshift/src/columnar.rs  — scalar Arrow batches from the Redshift wire-protocol cursor (experimental)
    clickhouse/src/columnar.rs — scalar Arrow batches from the ClickHouse typed compact response
    oracle/src/columnar.rs    — scalar Arrow batches from the Oracle row cursor (experimental)
    databricks/src/columnar.rs — scalar Arrow batches from the Databricks JSON result chunks
    spanner/src/columnar.rs   — scalar Arrow batches from the Cloud Spanner row stream
  sink/                       — sink connectors (bigquery, iceberg, delta, databricks, dynamodb, oracle, postgres, parquet, kafka, redshift, clickhouse, pubsub, azure-blob, duckdb, sqs, nats, rabbitmq, sftp, singer, …)
  common/                     — shared connector libraries (bigquery, elasticsearch, gcs, kafka, snowflake, mssql, kinesis, spanner, delta, redshift, pubsub, clickhouse, azure, s3, sqs, nats, rabbitmq, sftp, iceberg, dynamodb, databricks, oracle, singer, redis, file, sql — the shared SQL dialects and sink engine, feed — the durable feed store: `FeedStore`, SQLite and PostgreSQL backends, conformance suite)
  state/                      — Redis- and Postgres-backed StateStore backends
  lineage/                    — faucet-lineage: OpenLineage event emission
  transform-sql/              — faucet-transform-sql: embedded DuckDB SQL transform
  transform-wasm/             — faucet-transform-wasm: WebAssembly (wasmtime) per-record transform
  conformance/                — faucet-conformance: connector conformance harness + engine reliability suites
  interop-tests/              — unpublished: tests that need two connectors (round trips, fidelity)
faucet-stream/                — umbrella crate with feature-gated re-exports
cli/                          — faucet-cli: `faucet` binary, YAML/JSON pipeline runner
  src/executor/handoff.rs     — durable parent records and deferred matrix bookmark settlement
  src/json_document.rs        — duplicate-key checks for pipeline JSON and environment config values
  src/serve/feeds/            — feeds for `faucet serve`: ingest, the delivery scheduler, the stores and the management rules (`src/commands/feed.rs` is the `faucet feed` command)
  examples/                   — ready-to-run pipeline YAMLs
  tests/schema_quality.rs     — the schema quality gate over every `faucet schema` target, and the snapshot checks
  examples/project_users_to_stdout.yaml — projection cookbook example over data/users.jsonl
  examples/rest_files_readback.yaml — reads the dated JSON Lines parts from rest_to_file.yaml
  examples/postgres_to_parquet.yaml — opt-in PostgreSQL scalar batches to Parquet
  examples/mysql_to_parquet.yaml — opt-in MySQL scalar batches to Parquet
  examples/redshift_to_parquet.yaml — opt-in Redshift scalar batches to Parquet
  examples/duckdb_to_parquet.yaml — opt-in DuckDB scalar batches to Parquet
  examples/mssql_to_parquet.yaml — opt-in SQL Server scalar batches to Parquet
  examples/clickhouse_to_parquet.yaml — opt-in ClickHouse scalar batches to Parquet
  examples/oracle_to_parquet.yaml — opt-in Oracle scalar batches to Parquet (experimental)
  examples/databricks_to_parquet.yaml — opt-in Databricks scalar batches to Parquet
  examples/spanner_to_parquet.yaml — opt-in Cloud Spanner scalar batches to Parquet
  examples/feeds/             — a feeds file for `faucet serve --feeds` and its delivery pipeline
  tests/                      — assert_cmd + wiremock + testcontainers integration tests
    postgres_columnar.rs     — PostgreSQL row and Parquet parity through the CLI
    mysql_columnar.rs        — MySQL row and Parquet parity through the CLI
    duckdb_columnar.rs       — DuckDB row and Parquet parity through the CLI
    mssql_columnar.rs        — SQL Server row and Parquet parity through the CLI
    redshift_columnar.rs     — Redshift row and Parquet parity through the CLI
    clickhouse_columnar.rs   — ClickHouse row and Parquet parity through the CLI
    databricks_columnar.rs   — Databricks row and Parquet parity through the CLI (canned API responses)
    serve_history_damaged_values.rs — SQLite run-history corruption and repair tests
hub/                          — Template Hub: sink templates + example source templates
skills/                       — agent skills (Claude Code / Codex plugin), versioned with faucet-cli
  .claude-plugin/ .codex-plugin/ — plugin manifests (version = faucet-cli)
  faucet-connector/examples/  — example connector crates (not workspace members, never published)
.claude-plugin/ .agents/      — marketplace manifests pointing at skills/
schemas/                      — committed JSON Schema for pipeline configs (editor validation)
  faucet.schema.json          — the composed schema of a whole config document
  targets/<class>/<name>.json — one generated snapshot per `faucet schema` target (see targets/README.md)
  breaking-accepted.txt       — breaking config schema changes accepted for the next major
examples/                     — repo-level examples: docker-compose infra stack + run index
  orchestration/              — ELT recipe: faucet (EL) + dbt (T) + Airflow/Dagster
  wasm-transforms/            — reference `wasm` transform modules (hand-written .wat, Rust, AssemblyScript)
fuzz/                         — cargo-fuzz targets (own workspace, nightly, never published)
fuzz/seeds/<target>/          — committed regression inputs, zipped as each target's seed corpus
.clusterfuzzlite/             — ClusterFuzzLite build for fuzz/ (run on PRs by cflite_pr.yml)
benchmarks/                   — benchmark harness and configs
  postgres-parquet/           — PostgreSQL to Parquet parity and timing probe
observability/                — Prometheus alert rules and Grafana dashboards
Dockerfile                    — multi-stage image build (name-based connector selection)
deploy/                       — container + Kubernetes assets
  helm/faucet-stream/         — Helm chart (serve Deployment and/or run Job/CronJob)
  helm/faucet-stream/ci/      — chart test values (`# expect:` lines; ci/fail/ = must be refused)
  helm/faucet-stream/examples/ — example values (everything.yaml: every serve feature on)
  helm/test-chart.sh          — renders the chart test values and checks their expectations
  otel/                       — log-shipping recipes (Alloy → Loki, OTel Collector → S3/GCS/Azure)
supply-chain/                 — cargo-vet audits, imports and exemptions (checked by `cargo vet --locked` in CI)
scripts/                      — helper and CI-check scripts (try-local.sh, build-image.sh, chaos/run.sh, release-plan.py, flip-release.sh, image-smoke.sh, publish-waves.sh, coverage-inventory.py, packaged-includes.py, …); each release or CI decision with logic has a stdlib `test_*.py`
  conformance-evidence/       — Rust AST evidence for the conformance coverage gate
  schema-breaking.py          — classifies schema snapshot changes against the newest release tag (test_schema_breaking.py)
  schema-quality-allow.txt    — ledger of reasoned exceptions to the config schema quality gate
docs/site/                    — Astro Starlight documentation site (pages under docs/site/src/content/docs, generated reference pages under docs/site/generated)
rfcs/                         — design RFCs
.github/workflows/            — ci.yml, release-plz.yml, release-latest.yml, docs.yml, docker-images.yml, chaos.yml, codeql.yml, scorecard.yml, …
.github/codeql/               — codeql-config.yml (CodeQL scan scope: test code excluded)
.github/assets/               — brand assets: logo, wordmark, social-preview banner, favicon
```
