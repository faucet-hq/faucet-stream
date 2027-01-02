# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.13.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.12.0...faucet-stream-v1.13.0) - 2027-01-02

### Bug Fixes

- Observability, operator tooling and distribution reliability (#1168 batch 6)

### Features

- *(sql)* Opt-in columnar (Arrow) reads for SQL sources, shipped where measured faster ([#1193](https://github.com/faucet-hq/faucet-stream/pull/1193))

## [1.12.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.11.2...faucet-stream-v1.12.0) - 2026-12-21

### Bug Fixes

- Iceberg vended credentials, single-precision cursors, DST schedules and tzdata 2026f, plus the #1100/#1093 follow-ups ([#1121](https://github.com/faucet-hq/faucet-stream/pull/1121))

### Documentation

- *(benchmarks)* Publish verified local measurements
- *(benchmarks)* Refresh verified performance results
- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Features

- *(postgres)* Support opt-in scalar Arrow reads to Parquet
- Feeds, durable push ingestion for faucet serve ([#1085](https://github.com/faucet-hq/faucet-stream/pull/1085))

## [1.11.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.11.1...faucet-stream-v1.11.2) - 2026-11-12

### Bug Fixes

- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.11.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.11.0...faucet-stream-v1.11.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

### Other

- Update README.md ([#1015](https://github.com/faucet-hq/faucet-stream/pull/1015))
- Update README.md ([#1014](https://github.com/faucet-hq/faucet-stream/pull/1014))

## [1.11.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.10.0...faucet-stream-v1.11.0) - 2026-10-29

### Bug Fixes

- *(deps)* Zip 9.0.5, OSV config for the fuzz lockfile, MSRV badge, SPDX-named license file ([#992](https://github.com/faucet-hq/faucet-stream/pull/992))
- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Documentation

- *(bench)* Refresh published benchmark figures (Oct 2026) and pin Meltano in the harness ([#913](https://github.com/faucet-hq/faucet-stream/pull/913))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

### Miscellaneous

- Upgrade the Rust toolchain to 1.99.1 (MSRV 1.99, async-trait 0.1.92) ([#969](https://github.com/faucet-hq/faucet-stream/pull/969))

## [1.10.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.9.3...faucet-stream-v1.10.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))
- Per-change mirror replay skip, duckdb 1.10506; agent skills with requires_faucet; Helm values for every serve feature ([#858](https://github.com/faucet-hq/faucet-stream/pull/858))

### Documentation

- Correct cdc_unwrap TOAST marker note and list keys_case `dot` mode ([#848](https://github.com/faucet-hq/faucet-stream/pull/848))

### Features

- Lossless incremental replication for postgres/mysql, and durable OTLP log shipping ([#852](https://github.com/faucet-hq/faucet-stream/pull/852))
- *(image)* The full image carries every feature, plus an opt-in full-oracle tag ([#847](https://github.com/faucet-hq/faucet-stream/pull/847))

## [1.9.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.9.2...faucet-stream-v1.9.3) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))

### Documentation

- Link the faucet-stream LinkedIn company page ([#842](https://github.com/faucet-hq/faucet-stream/pull/842))

## [1.9.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.9.1...faucet-stream-v1.9.2) - 2026-10-06

### Bug Fixes

- *(docs.rs)* Cap docs.rs build parallelism for faucet-stream and faucet-cli ([#805](https://github.com/faucet-hq/faucet-stream/pull/805))

## [1.9.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.9.0...faucet-stream-v1.9.1) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))

## [1.9.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.8.0...faucet-stream-v1.9.0) - 2026-09-29

### Documentation

- *(readme)* Describe the example pipeline in grouped bullets ([#759](https://github.com/faucet-hq/faucet-stream/pull/759))
- *(readme)* Restore all ten badges ([#757](https://github.com/faucet-hq/faucet-stream/pull/757))
- *(readme)* Rewrite around a governed ETL pipeline ([#744](https://github.com/faucet-hq/faucet-stream/pull/744))
- *(hub)* Examples use full owner/name template ids ([#690](https://github.com/faucet-hq/faucet-stream/pull/690))

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- REST/GraphQL source gaps, silent-data-loss fixes and Google service-account auth ([#760](https://github.com/faucet-hq/faucet-stream/pull/760))
- Multi-table faucet mirror over a table set, and prebuilt Windows binaries ([#758](https://github.com/faucet-hq/faucet-stream/pull/758))
- Local file source and sink, Avro/ORC formats, Singer target bridge, source throttling metrics and template row selection ([#745](https://github.com/faucet-hq/faucet-stream/pull/745))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- Oracle (source, LogMiner CDC, sink), Iceberg source, DynamoDB (source + Streams CDC, sink) and Databricks sink ([#739](https://github.com/faucet-hq/faucet-stream/pull/739))
- *(serve)* Multi-tenant embedded integrations — tenants, sealed connections, hosted OAuth, fan-out ([#738](https://github.com/faucet-hq/faucet-stream/pull/738))
- Change requests (plan → approve → run), run budgets, and cost & usage accounting ([#730](https://github.com/faucet-hq/faucet-stream/pull/730))
- Data-flow policies (`policy:` / `--policy`) and change impact analysis (`plan --impact`)
- Learned column profiles with drift detection (`profiling:`) ([#726](https://github.com/faucet-hq/faucet-stream/pull/726))
- RabbitMQ connector pair, GCS emulator suites in CI, integration-coverage gate, sectioned trigger form ([#699](https://github.com/faucet-hq/faucet-stream/pull/699))
- *(hub)* Hosted Template Hub — remote --hub catalogs, hub sync origins, registry matrix ([#681](https://github.com/faucet-hq/faucet-stream/pull/681))
- *(templates)* Kind-aware registry — source × sink templates compose at trigger time (RFC 0008) ([#680](https://github.com/faucet-hq/faucet-stream/pull/680))
- *(cli)* Template Hub — source/sink-split templates composed at run time
- Arrow-columnar REST→BigQuery, vectorized transforms, lighter lineage UX ([#672](https://github.com/faucet-hq/faucet-stream/pull/672))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))
- Generic REST discovery, partitioned typed OData, byte-passthrough loads + BigQuery/serve upgrades ([#650](https://github.com/faucet-hq/faucet-stream/pull/650))

## [1.8.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.7.5...faucet-stream-v1.8.0) - 2026-08-23

### Features

- Meltano-migration connector gaps — REST pagination/records, graphql/sql/auth/transform features, overwrite fan-out fix (#547–#558) ([#563](https://github.com/faucet-hq/faucet-stream/pull/563))
- Config-driven parity — REST headers/async-url, XML decode/paging, flow-auth sign/capture (#539–#544) ([#545](https://github.com/faucet-hq/faucet-stream/pull/545))
- Rest partitions fan-out + repeated query params, cross_join transform, ClickHouse staged load (#535/#536/#534/#528) ([#537](https://github.com/faucet-hq/faucet-stream/pull/537))
- Datetime window slicing, tree_flatten, staged-load foundation, persistent run logs, chained discovery (#527–#531) ([#532](https://github.com/faucet-hq/faucet-stream/pull/532))
- *(transforms)* Inbuilt reshape transforms — json_encode, unpivot, lookup ([#520](https://github.com/faucet-hq/faucet-stream/pull/520))
- *(source-rest)* Add response_format json|csv|excel for authed file bodies ([#508](https://github.com/faucet-hq/faucet-stream/pull/508))
- MTLS, ES overwrite, OAuth1, and completeness reconciliation ([#506](https://github.com/faucet-hq/faucet-stream/pull/506))

## [1.7.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.7.4...faucet-stream-v1.7.5) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-source-graphql, faucet-source-xml, faucet-source-grpc, faucet-source-postgres, faucet-source-mysql, faucet-source-gcs, faucet-source-s3, faucet-source-mongodb, faucet-source-redis, faucet-source-sqlite, faucet-source-csv, faucet-source-elasticsearch, faucet-source-parquet, faucet-sink-postgres, faucet-sink-snowflake, faucet-sink-mysql, faucet-sink-sqlite, faucet-sink-gcs, faucet-sink-s3, faucet-sink-mongodb, faucet-sink-redis, faucet-sink-csv, faucet-sink-http, faucet-sink-kafka, faucet-sink-stdout, faucet-sink-parquet, faucet-source-duckdb, faucet-source-sftp, faucet-auth, faucet-lineage, faucet-transform-sql, faucet-transform-wasm, faucet-common-bigquery, faucet-common-gcs, faucet-common-kafka, faucet-common-snowflake, faucet-common-kinesis, faucet-common-spanner, faucet-common-redshift, faucet-common-pubsub, faucet-common-clickhouse, faucet-common-azure, faucet-source-rest, faucet-source-singer, faucet-source-kafka, faucet-source-kinesis, faucet-source-mssql, faucet-source-mongodb-cdc, faucet-source-mysql-cdc, faucet-source-mssql-cdc, faucet-source-redshift, faucet-source-pubsub, faucet-source-clickhouse, faucet-source-azure-blob, faucet-source-webhook, faucet-source-websocket, faucet-source-postgres-cdc, faucet-source-bigquery, faucet-source-snowflake, faucet-source-spanner, faucet-source-delta, faucet-source-databricks, faucet-sink-bigquery, faucet-sink-jsonl, faucet-sink-mssql, faucet-sink-elasticsearch, faucet-sink-kinesis, faucet-sink-iceberg, faucet-sink-delta, faucet-sink-spanner, faucet-sink-redshift, faucet-sink-pubsub, faucet-sink-clickhouse, faucet-sink-azure-blob, faucet-sink-duckdb, faucet-common-sqs, faucet-source-sqs, faucet-sink-sqs, faucet-common-nats, faucet-source-nats, faucet-sink-nats, faucet-common-sftp, faucet-sink-sftp, faucet-state-redis, faucet-state-postgres

## [1.7.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.7.3...faucet-stream-v1.7.4) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-sink-bigquery, faucet-sink-postgres, faucet-sink-mysql, faucet-sink-sqlite, faucet-sink-mssql, faucet-sink-mongodb, faucet-sink-elasticsearch, faucet-sink-spanner, faucet-auth, faucet-lineage, faucet-transform-sql, faucet-transform-wasm, faucet-common-bigquery, faucet-common-gcs, faucet-common-kafka, faucet-common-snowflake, faucet-common-kinesis, faucet-common-spanner, faucet-common-redshift, faucet-common-pubsub, faucet-common-clickhouse, faucet-common-azure, faucet-source-rest, faucet-source-singer, faucet-source-graphql, faucet-source-xml, faucet-source-grpc, faucet-source-kafka, faucet-source-kinesis, faucet-source-postgres, faucet-source-mysql, faucet-source-mssql, faucet-source-gcs, faucet-source-s3, faucet-source-mongodb, faucet-source-mongodb-cdc, faucet-source-mysql-cdc, faucet-source-mssql-cdc, faucet-source-redshift, faucet-source-pubsub, faucet-source-clickhouse, faucet-source-azure-blob, faucet-source-redis, faucet-source-webhook, faucet-source-websocket, faucet-source-sqlite, faucet-source-csv, faucet-source-elasticsearch, faucet-source-parquet, faucet-source-postgres-cdc, faucet-source-bigquery, faucet-source-snowflake, faucet-source-spanner, faucet-source-delta, faucet-source-databricks, faucet-sink-jsonl, faucet-sink-snowflake, faucet-sink-gcs, faucet-sink-s3, faucet-sink-redis, faucet-sink-csv, faucet-sink-http, faucet-sink-kafka, faucet-sink-kinesis, faucet-sink-stdout, faucet-sink-parquet, faucet-sink-iceberg, faucet-sink-delta, faucet-sink-redshift, faucet-sink-pubsub, faucet-sink-clickhouse, faucet-sink-azure-blob, faucet-source-duckdb, faucet-sink-duckdb, faucet-common-sqs, faucet-source-sqs, faucet-sink-sqs, faucet-common-nats, faucet-source-nats, faucet-sink-nats, faucet-common-sftp, faucet-source-sftp, faucet-sink-sftp, faucet-state-redis, faucet-state-postgres

## [1.7.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.7.2...faucet-stream-v1.7.3) - 2026-08-10

### Miscellaneous

- Updated the following local packages: faucet-source-postgres, faucet-source-mysql, faucet-source-mssql, faucet-source-gcs, faucet-source-s3, faucet-source-mongodb, faucet-source-sqlite, faucet-source-elasticsearch, faucet-source-bigquery, faucet-source-snowflake, faucet-source-spanner, faucet-sink-gcs, faucet-sink-s3

## [1.7.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.7.1...faucet-stream-v1.7.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-transform-sql, faucet-transform-wasm, faucet-common-spanner, faucet-source-graphql, faucet-source-postgres, faucet-source-redshift, faucet-source-sqlite, faucet-source-spanner, faucet-sink-mysql, faucet-sink-mssql, faucet-sink-redshift, faucet-sink-duckdb, faucet-source-sqs, faucet-auth, faucet-common-bigquery, faucet-common-gcs, faucet-common-kafka, faucet-common-snowflake, faucet-common-kinesis, faucet-common-redshift, faucet-common-pubsub, faucet-common-clickhouse, faucet-common-azure, faucet-source-rest, faucet-source-singer, faucet-source-grpc, faucet-source-kafka, faucet-source-kinesis, faucet-source-mysql, faucet-source-mssql, faucet-source-gcs, faucet-source-s3, faucet-source-mongodb, faucet-source-mongodb-cdc, faucet-source-mysql-cdc, faucet-source-mssql-cdc, faucet-source-pubsub, faucet-source-clickhouse, faucet-source-azure-blob, faucet-source-redis, faucet-source-webhook, faucet-source-websocket, faucet-source-csv, faucet-source-elasticsearch, faucet-source-parquet, faucet-source-postgres-cdc, faucet-source-bigquery, faucet-source-snowflake, faucet-source-delta, faucet-source-databricks, faucet-sink-bigquery, faucet-sink-postgres, faucet-sink-jsonl, faucet-sink-snowflake, faucet-sink-sqlite, faucet-sink-gcs, faucet-sink-s3, faucet-sink-mongodb, faucet-sink-redis, faucet-sink-csv, faucet-sink-elasticsearch, faucet-sink-http, faucet-sink-kafka, faucet-sink-kinesis, faucet-sink-stdout, faucet-sink-parquet, faucet-sink-iceberg, faucet-sink-delta, faucet-sink-spanner, faucet-sink-pubsub, faucet-sink-clickhouse, faucet-sink-azure-blob, faucet-source-duckdb, faucet-common-sqs, faucet-sink-sqs, faucet-common-nats, faucet-source-nats, faucet-sink-nats, faucet-common-sftp, faucet-source-sftp, faucet-sink-sftp, faucet-state-redis, faucet-state-postgres

## [1.7.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.6.0...faucet-stream-v1.7.0) - 2026-08-01

### Features

- *(deploy)* Dockerfile + Helm chart for container/Kubernetes deployment ([#439](https://github.com/faucet-hq/faucet-stream/pull/439))

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.5.0...faucet-stream-v1.6.0) - 2026-07-31

### Bug Fixes

- Keep transform additions a minor release — pin touched crates to 1.x

### Documentation

- Single source of truth for connector/crate counts
- *(gtm)* Elevate Singer on-ramp, fix conformance + connector-count drift
- *(readme)* Keep downloads badge link on faucet-stream
- *(readme)* Point downloads badge at faucet-core

### Features

- *(transform-wasm)* Add WebAssembly (wasmtime) per-record transform ([#124](https://github.com/faucet-hq/faucet-stream/pull/124)) ([#426](https://github.com/faucet-hq/faucet-stream/pull/426))
- *(transforms)* [**breaking**] Hash / json_parse / coalesce / split / join, value_case title+capitalize, keys_case dot, stdout csv (#403–#409) — faucet-core 2.0.0 ([#418](https://github.com/faucet-hq/faucet-stream/pull/418))
- *(connectors)* Add DuckDB, SQS, NATS, SFTP connector pairs + Airtable REST recipe

### Testing

- *(conformance)* Wire the battery into delta/clickhouse/pubsub/azure-blob; fix databricks tier (#396, #397)

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.4.0...faucet-stream-v1.5.0) - 2026-07-24

### Documentation

- Architecture-review follow-ups — ADRs, SDK streaming docs, build_pipeline refactor, Arrow benchmark ([#324](https://github.com/faucet-hq/faucet-stream/pull/324)) ([#373](https://github.com/faucet-hq/faucet-stream/pull/373))
- WS-11 — Airflow/Dagster+dbt orchestration recipe & evergreen posts ([#314](https://github.com/faucet-hq/faucet-stream/pull/314)) ([#361](https://github.com/faucet-hq/faucet-stream/pull/361))
- Reconcile counts, annotate benchmark, per-page SEO (closes #335, #336, #337) ([#339](https://github.com/faucet-hq/faucet-stream/pull/339))
- Upgrade Mermaid diagrams to V2 role-coded style ([#340](https://github.com/faucet-hq/faucet-stream/pull/340))
- Brand all GitHub-viewed Mermaid diagrams with the faucet teal theme ([#338](https://github.com/faucet-hq/faucet-stream/pull/338))
- Brand the docs site with the faucet-stream teal (#14B8A6) ([#332](https://github.com/faucet-hq/faucet-stream/pull/332))
- Architecture learning path, interactive docs site, platform/governance repositioning (+ release-plz retry fix) ([#326](https://github.com/faucet-hq/faucet-stream/pull/326))

### Features

- Live `run` progress + Arrow BigQuery & Snowflake paths (#385, #380, #381) ([#395](https://github.com/faucet-hq/faucet-stream/pull/395))
- Arrow columnar path for S3, GCS, and Databricks — RFC 0002 Phase 4 ([#375](https://github.com/faucet-hq/faucet-stream/pull/375)) ([#382](https://github.com/faucet-hq/faucet-stream/pull/382))
- *(cli)* Config-change preview — `faucet plan --diff` ([#374](https://github.com/faucet-hq/faucet-stream/pull/374)) ([#378](https://github.com/faucet-hq/faucet-stream/pull/378))
- *(connectors)* Redshift, Pub/Sub, ClickHouse, Azure Blob, and SQL Server CDC ([#362](https://github.com/faucet-hq/faucet-stream/pull/362))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.3.0...faucet-stream-v1.4.0) - 2026-07-17

### Features

- *(databricks)* Databricks SQL query source via Statement Execution API ([#320](https://github.com/faucet-hq/faucet-stream/pull/320))
- *(delta)* Apache Delta Lake source + sink via delta-rs ([#319](https://github.com/faucet-hq/faucet-stream/pull/319))
- Encryption at rest for state/DLQ + live TUI for faucet run ([#315](https://github.com/faucet-hq/faucet-stream/pull/315))
- Google Cloud Spanner source + sink connectors ([#312](https://github.com/faucet-hq/faucet-stream/pull/312))
- Connector conformance battery + tiers, FCP spec, sink-bound benchmark, sink config fixes ([#307](https://github.com/faucet-hq/faucet-stream/pull/307))
- *(cli)* Plugin loading, schema config, connector scaffolding + registry, plan/dev, hot reload ([#306](https://github.com/faucet-hq/faucet-stream/pull/306))
- AWS Kinesis source + sink connectors and shipped Grafana dashboards / Prometheus alerts
- Faucet discover (live source introspection) + faucet backfill (resumable historical replay)

### Testing

- *(conformance)* Promote connectors to Tier-1 with the full conformance battery ([#311](https://github.com/faucet-hq/faucet-stream/pull/311))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.2.0...faucet-stream-v1.3.0) - 2026-07-10

### Features

- Typed delivery guarantees, effectively-once coverage expansion, and prebuilt binary distribution ([#294](https://github.com/faucet-hq/faucet-stream/pull/294))
- Singer tap bridge + conformance battery (+ docs precision & Meltano benchmark) ([#289](https://github.com/faucet-hq/faucet-stream/pull/289))

### Miscellaneous

- *(dist)* Homebrew tap homebrew-faucet-stream, formula faucet-cli ([#295](https://github.com/faucet-hq/faucet-stream/pull/295))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.1.1...faucet-stream-v1.2.0) - 2026-07-08

### Documentation

- Ship interactive local demo (try-local.sh) + quickstart & console screenshots ([#288](https://github.com/faucet-hq/faucet-stream/pull/288))

### Features

- *(masking)* PII detection + column-level masking policies ([#206](https://github.com/faucet-hq/faucet-stream/pull/206))
- *(cli)* Depends_on — completion ordering between matrix rows ([#276](https://github.com/faucet-hq/faucet-stream/pull/276))
- *(cli)* Data-freshness & volume SLA monitoring with anomaly alerts ([#275](https://github.com/faucet-hq/faucet-stream/pull/275))
- *(cli)* Faucet test — fixture-based offline pipeline testing ([#273](https://github.com/faucet-hq/faucet-stream/pull/273))
- *(core)* Data contracts — versioned output schema/constraints enforced per page ([#272](https://github.com/faucet-hq/faucet-stream/pull/272))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-stream-v1.1.0...faucet-stream-v1.1.1) - 2026-06-22

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-lineage, faucet-common-gcs, faucet-source-rest, faucet-source-graphql, faucet-source-xml, faucet-source-postgres, faucet-source-mysql, faucet-source-mssql, faucet-source-gcs, faucet-source-s3, faucet-source-mongodb-cdc, faucet-source-mysql-cdc, faucet-source-redis, faucet-source-sqlite, faucet-source-csv, faucet-source-parquet, faucet-source-postgres-cdc, faucet-source-snowflake, faucet-sink-bigquery, faucet-sink-postgres, faucet-sink-snowflake, faucet-sink-mysql, faucet-sink-sqlite, faucet-sink-mssql, faucet-sink-csv, faucet-sink-elasticsearch, faucet-sink-http, faucet-sink-kafka, faucet-sink-parquet, faucet-sink-iceberg, faucet-auth, faucet-transform-sql, faucet-common-bigquery, faucet-common-kafka, faucet-common-snowflake, faucet-source-grpc, faucet-source-kafka, faucet-source-mongodb, faucet-source-webhook, faucet-source-websocket, faucet-source-elasticsearch, faucet-source-bigquery, faucet-sink-jsonl, faucet-sink-gcs, faucet-sink-s3, faucet-sink-mongodb, faucet-sink-redis, faucet-sink-stdout, faucet-state-redis, faucet-state-postgres
