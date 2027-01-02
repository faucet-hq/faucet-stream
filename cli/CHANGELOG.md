# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.20.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.19.0...faucet-cli-v1.20.0) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- Audit #1190 part A — connector and core correctness, serve core, history, automation and dataset triggers ([#1194](https://github.com/faucet-hq/faucet-stream/pull/1194))
- Review follow-ups to the batch 6 observability fixes ([#1168](https://github.com/faucet-hq/faucet-stream/pull/1168)) ([#1181](https://github.com/faucet-hq/faucet-stream/pull/1181))
- Observability, operator tooling and distribution reliability (#1168 batch 6)
- CDC, API and messaging connector reliability (#1168 batch 5)
- Address batch 4 SQL, warehouse and document connector findings
- Address batch 3 serve, control plane and console findings
- Address batch 2 runtime and state reliability findings
- *(reliability)* Address 82 Batch 1 audit findings
- *(security)* Harden callbacks, MCP input and docs dependencies ([#1166](https://github.com/faucet-hq/faucet-stream/pull/1166))

### Features

- *(sql)* Opt-in columnar (Arrow) reads for SQL sources, shipped where measured faster ([#1193](https://github.com/faucet-hq/faucet-stream/pull/1193))
- *(serve)* Dataset_updated trigger — run a pipeline when the datasets it reads get new writes ([#1188](https://github.com/faucet-hq/faucet-stream/pull/1188))

### Dependencies

- Bumped with: faucet-auth 1.5.3 → 1.5.4, faucet-common-azure 1.2.6 → 1.2.7, faucet-common-bigquery 1.3.2 → 1.3.3, faucet-common-clickhouse 1.2.4 → 1.2.5, faucet-common-databricks 1.1.5 → 1.1.6, faucet-common-delta 1.3.4 → 1.3.5, faucet-common-elasticsearch 1.2.3 → 1.2.4, faucet-common-feed 1.0.0 → 1.0.1, faucet-common-file 1.2.0 → 1.2.1, faucet-common-iceberg 1.2.3 → 1.2.4, faucet-common-kafka 1.3.3 → 1.3.4, faucet-common-kinesis 1.2.2 → 1.2.3, faucet-common-mssql 1.3.3 → 1.3.4, faucet-common-nats 1.2.5 → 1.2.6, faucet-common-oracle 1.2.2 → 1.2.3, faucet-common-pubsub 1.3.2 → 1.3.3, faucet-common-redis 1.0.2 → 1.0.3, faucet-common-redshift 1.2.5 → 1.2.6, faucet-common-s3 1.0.4 → 1.0.5, faucet-common-sftp 2.0.1 → 2.0.2, faucet-common-singer 1.1.4 → 1.1.5, faucet-common-snowflake 1.3.3 → 1.3.4, faucet-common-spanner 1.2.5 → 1.2.6, faucet-common-sql 1.1.3 → 1.1.4, faucet-common-sqs 1.2.2 → 1.2.3, faucet-core 1.18.0 → 1.19.0, faucet-lineage 2.5.0 → 2.5.1, faucet-registry 1.1.0 → 1.2.0, faucet-sink-azure-blob 1.2.6 → 1.2.7, faucet-sink-bigquery 1.10.3 → 1.10.4, faucet-sink-clickhouse 1.4.3 → 1.4.4, faucet-sink-csv 1.6.2 → 1.6.3, faucet-sink-databricks 1.2.3 → 1.2.4, faucet-sink-delta 1.4.4 → 1.4.5, faucet-sink-duckdb 1.4.2 → 1.4.3, faucet-sink-dynamodb 1.2.3 → 1.2.4, faucet-sink-elasticsearch 1.8.3 → 1.8.4, faucet-sink-file 1.2.0 → 1.2.1, faucet-sink-gcs 1.6.3 → 1.6.4, faucet-sink-http 1.6.3 → 1.6.4, faucet-sink-iceberg 1.7.3 → 1.7.4, faucet-sink-jsonl 1.6.2 → 1.6.3, faucet-sink-kafka 1.7.3 → 1.7.4, faucet-sink-kinesis 1.3.3 → 1.3.4, faucet-sink-mongodb 1.9.3 → 1.9.4, faucet-sink-mssql 1.8.3 → 1.8.4, faucet-sink-mysql 1.10.3 → 1.10.4, faucet-sink-nats 1.2.4 → 1.2.5, faucet-sink-oracle 1.2.3 → 1.2.4, faucet-sink-parquet 1.6.3 → 1.6.4, faucet-sink-postgres 1.10.3 → 1.10.4, faucet-sink-pubsub 1.3.3 → 1.3.4, faucet-sink-rabbitmq 1.1.4 → 1.1.5, faucet-sink-redis 1.6.3 → 1.6.4, faucet-sink-redshift 1.4.3 → 1.4.4, faucet-sink-s3 1.7.3 → 1.7.4, faucet-sink-sftp 1.2.5 → 1.2.6, faucet-sink-singer 1.1.4 → 1.1.5, faucet-sink-snowflake 1.8.3 → 1.8.4, faucet-sink-spanner 1.4.3 → 1.4.4, faucet-sink-sqlite 1.10.3 → 1.10.4, faucet-sink-sqs 1.3.3 → 1.3.4, faucet-sink-stdout 1.6.2 → 1.6.3, faucet-source-azure-blob 1.2.6 → 1.2.7, faucet-source-bigquery 1.7.3 → 1.7.4, faucet-source-clickhouse 1.2.5 → 1.3.0, faucet-source-csv 1.7.3 → 1.7.4, faucet-source-databricks 1.3.5 → 1.3.6, faucet-source-delta 1.4.5 → 1.4.6, faucet-source-duckdb 1.4.3 → 1.5.0, faucet-source-dynamodb 1.2.3 → 1.2.4, faucet-source-elasticsearch 1.7.3 → 1.7.4, faucet-source-feed 1.0.0 → 1.0.1, faucet-source-file 1.2.2 → 1.2.3, faucet-source-gcs 1.9.3 → 1.9.4, faucet-source-graphql 1.8.3 → 1.8.4, faucet-source-grpc 1.6.3 → 1.6.4, faucet-source-iceberg 1.2.3 → 1.2.4, faucet-source-kafka 1.6.3 → 1.6.4, faucet-source-kinesis 1.3.3 → 1.3.4, faucet-source-mongodb 1.8.3 → 1.8.4, faucet-source-mongodb-cdc 1.5.3 → 1.5.4, faucet-source-mssql 1.7.3 → 1.8.0, faucet-source-mssql-cdc 1.2.5 → 1.2.6, faucet-source-mysql 1.9.3 → 1.10.0, faucet-source-mysql-cdc 1.5.3 → 1.5.4, faucet-source-nats 1.2.4 → 1.2.5, faucet-source-oracle 1.2.3 → 1.2.4, faucet-source-oracle-cdc 1.2.3 → 1.2.4, faucet-source-parquet 1.7.3 → 1.7.4, faucet-source-postgres 1.11.0 → 1.12.0, faucet-source-postgres-cdc 1.6.3 → 1.6.4, faucet-source-pubsub 1.3.3 → 1.3.4, faucet-source-rabbitmq 1.1.4 → 1.1.5, faucet-source-redis 1.6.2 → 1.6.3, faucet-source-redshift 1.3.3 → 1.3.4, faucet-source-rest 1.9.3 → 1.9.4, faucet-source-s3 1.11.3 → 1.11.4, faucet-source-sftp 1.3.5 → 1.3.6, faucet-source-singer 1.3.4 → 1.3.5, faucet-source-snowflake 1.6.3 → 1.6.4, faucet-source-spanner 1.3.5 → 1.4.0, faucet-source-sqlite 1.9.3 → 1.9.4, faucet-source-sqs 1.3.3 → 1.3.4, faucet-source-webhook 1.5.0 → 1.5.1, faucet-source-websocket 1.4.3 → 1.4.4, faucet-source-xml 1.9.3 → 1.9.4, faucet-state-postgres 1.5.3 → 1.5.4, faucet-state-redis 1.3.2 → 1.3.3, faucet-transform-sql 1.5.3 → 1.5.4, faucet-transform-wasm 1.2.3 → 1.2.4

## [1.19.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.18.2...faucet-cli-v1.19.0) - 2026-12-21

### Bug Fixes

- *(cli)* Restore stars from Template Hub discussion upvotes
- *(cli)* Surface Template Hub discussion posts ([#1153](https://github.com/faucet-hq/faucet-stream/pull/1153))
- *(serve)* Make clustered recovery durable
- Restore connector scaffold builds and trim benchmark dependencies
- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reject silent Parquet, ORC, and run-history data loss
- *(file,schedule,sftp)* Fix lock fence/release races, bump croner 5.0.2 ([#1120](https://github.com/faucet-hq/faucet-stream/pull/1120)) and russh 0.66 ([#818](https://github.com/faucet-hq/faucet-stream/pull/818)) ([#1141](https://github.com/faucet-hq/faucet-stream/pull/1141))
- Resolve main CI failures, advisories, and OpenSSF vulns ([#1137](https://github.com/faucet-hq/faucet-stream/pull/1137))
- Iceberg reads that outlive vended credentials, v3 deletion vectors, ORC writer zones and damaged history timestamps ([#1128](https://github.com/faucet-hq/faucet-stream/pull/1128))
- Feed delete recovery, schedule hold after upgrade, and Scorecard config for the vendored chrono-tz ([#1123](https://github.com/faucet-hq/faucet-stream/pull/1123))
- Iceberg vended credentials, single-precision cursors, DST schedules and tzdata 2026f, plus the #1100/#1093 follow-ups ([#1121](https://github.com/faucet-hq/faucet-stream/pull/1121))
- Follow-up fixes and tests after the reliability pass ([#1097](https://github.com/faucet-hq/faucet-stream/pull/1097))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))
- *(webhook)* Review follow-ups — declared consumes_destructively capability, per-run paths, page cap ([#1081](https://github.com/faucet-hq/faucet-stream/pull/1081))
- Webhook answers after commit, numeric schedule versions, self-closing advisory issue, coverage cache budget ([#1074](https://github.com/faucet-hq/faucet-stream/pull/1074))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Features

- *(postgres)* Support opt-in scalar Arrow reads to Parquet
- Feeds, durable push ingestion for faucet serve ([#1085](https://github.com/faucet-hq/faucet-stream/pull/1085))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

### Testing

- *(cli)* Fix a race between the log-capture and env-interpolation tests ([#1084](https://github.com/faucet-hq/faucet-stream/pull/1084))

### Dependencies

- Bumped with: faucet-auth 1.5.2 → 1.5.3, faucet-common-azure 1.2.5 → 1.2.6, faucet-common-clickhouse 1.2.3 → 1.2.4, faucet-common-databricks 1.1.4 → 1.1.5, faucet-common-dynamodb 1.2.2 → 1.2.3, faucet-common-elasticsearch 1.2.2 → 1.2.3, faucet-common-file 1.1.4 → 1.2.0, faucet-common-gcs 1.3.2 → 1.3.3, faucet-common-iceberg 1.2.2 → 1.2.3, faucet-common-kafka 1.3.2 → 1.3.3, faucet-common-mssql 1.3.2 → 1.3.3, faucet-common-nats 1.2.4 → 1.2.5, faucet-common-rabbitmq 1.1.4 → 1.1.5, faucet-common-redshift 1.2.4 → 1.2.5, faucet-common-s3 1.0.3 → 1.0.4, faucet-common-sftp 2.0.0 → 2.0.1, faucet-common-singer 1.1.3 → 1.1.4, faucet-common-snowflake 1.3.2 → 1.3.3, faucet-common-spanner 1.2.4 → 1.2.5, faucet-common-sql 1.1.2 → 1.1.3, faucet-core 1.17.0 → 1.18.0, faucet-lineage 2.4.2 → 2.5.0, faucet-registry 1.0.2 → 1.1.0, faucet-sink-azure-blob 1.2.5 → 1.2.6, faucet-sink-bigquery 1.10.2 → 1.10.3, faucet-sink-clickhouse 1.4.2 → 1.4.3, faucet-sink-databricks 1.2.2 → 1.2.3, faucet-sink-delta 1.4.3 → 1.4.4, faucet-sink-duckdb 1.4.1 → 1.4.2, faucet-sink-dynamodb 1.2.2 → 1.2.3, faucet-sink-elasticsearch 1.8.2 → 1.8.3, faucet-sink-file 1.1.4 → 1.2.0, faucet-sink-gcs 1.6.2 → 1.6.3, faucet-sink-http 1.6.2 → 1.6.3, faucet-sink-iceberg 1.7.2 → 1.7.3, faucet-sink-kafka 1.7.2 → 1.7.3, faucet-sink-kinesis 1.3.2 → 1.3.3, faucet-sink-mongodb 1.9.2 → 1.9.3, faucet-sink-mssql 1.8.2 → 1.8.3, faucet-sink-mysql 1.10.2 → 1.10.3, faucet-sink-nats 1.2.3 → 1.2.4, faucet-sink-oracle 1.2.2 → 1.2.3, faucet-sink-parquet 1.6.2 → 1.6.3, faucet-sink-postgres 1.10.2 → 1.10.3, faucet-sink-pubsub 1.3.2 → 1.3.3, faucet-sink-rabbitmq 1.1.3 → 1.1.4, faucet-sink-redis 1.6.2 → 1.6.3, faucet-sink-redshift 1.4.2 → 1.4.3, faucet-sink-s3 1.7.2 → 1.7.3, faucet-sink-sftp 1.2.4 → 1.2.5, faucet-sink-singer 1.1.3 → 1.1.4, faucet-sink-snowflake 1.8.2 → 1.8.3, faucet-sink-spanner 1.4.2 → 1.4.3, faucet-sink-sqlite 1.10.2 → 1.10.3, faucet-sink-sqs 1.3.2 → 1.3.3, faucet-source-azure-blob 1.2.5 → 1.2.6, faucet-source-bigquery 1.7.2 → 1.7.3, faucet-source-clickhouse 1.2.4 → 1.2.5, faucet-source-csv 1.7.2 → 1.7.3, faucet-source-databricks 1.3.4 → 1.3.5, faucet-source-delta 1.4.4 → 1.4.5, faucet-source-duckdb 1.4.2 → 1.4.3, faucet-source-dynamodb 1.2.2 → 1.2.3, faucet-source-elasticsearch 1.7.2 → 1.7.3, faucet-source-file 1.2.1 → 1.2.2, faucet-source-gcs 1.9.2 → 1.9.3, faucet-source-graphql 1.8.2 → 1.8.3, faucet-source-grpc 1.6.2 → 1.6.3, faucet-source-iceberg 1.2.2 → 1.2.3, faucet-source-kafka 1.6.2 → 1.6.3, faucet-source-kinesis 1.3.2 → 1.3.3, faucet-source-mongodb 1.8.2 → 1.8.3, faucet-source-mongodb-cdc 1.5.2 → 1.5.3, faucet-source-mssql 1.7.2 → 1.7.3, faucet-source-mssql-cdc 1.2.4 → 1.2.5, faucet-source-mysql 1.9.2 → 1.9.3, faucet-source-mysql-cdc 1.5.2 → 1.5.3, faucet-source-nats 1.2.3 → 1.2.4, faucet-source-oracle 1.2.2 → 1.2.3, faucet-source-oracle-cdc 1.2.2 → 1.2.3, faucet-source-parquet 1.7.2 → 1.7.3, faucet-source-postgres 1.10.2 → 1.11.0, faucet-source-postgres-cdc 1.6.2 → 1.6.3, faucet-source-pubsub 1.3.2 → 1.3.3, faucet-source-rabbitmq 1.1.3 → 1.1.4, faucet-source-redshift 1.3.2 → 1.3.3, faucet-source-rest 1.9.2 → 1.9.3, faucet-source-s3 1.11.2 → 1.11.3, faucet-source-sftp 1.3.4 → 1.3.5, faucet-source-singer 1.3.3 → 1.3.4, faucet-source-snowflake 1.6.2 → 1.6.3, faucet-source-spanner 1.3.4 → 1.3.5, faucet-source-sqlite 1.9.2 → 1.9.3, faucet-source-sqs 1.3.2 → 1.3.3, faucet-source-webhook 1.4.2 → 1.5.0, faucet-source-websocket 1.4.2 → 1.4.3, faucet-source-xml 1.9.2 → 1.9.3, faucet-state-postgres 1.5.2 → 1.5.3, faucet-transform-sql 1.5.2 → 1.5.3

## [1.18.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.18.0...faucet-cli-v1.18.2) - 2026-11-13

### Bug Fixes

- *(release)* Publish the 1.18.1 changes: 1.18.1 is listed here but never reached crates.io, so 1.18.2 is the first release since 1.17.0 with prebuilt macOS arm64 binaries, the Homebrew formula and provenance

## [1.18.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.18.0...faucet-cli-v1.18.1) - 2026-11-12

### Bug Fixes

- *(release)* Build the macOS arm64 binary on a supported runner, so prebuilt binaries, the Homebrew formula and provenance are published again (1.18.0 shipped to crates.io and the container registry only)

## [1.18.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.17.0...faucet-cli-v1.18.0) - 2026-11-12

### Bug Fixes

- *(core)* Compare hosts in connection strings the way their clients read them ([#1065](https://github.com/faucet-hq/faucet-stream/pull/1065))
- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Per-request file checks, connection write fence, redirect headers, connection-string grammar, bounded SFTP listings ([#1060](https://github.com/faucet-hq/faucet-stream/pull/1060))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))
- *(serve)* #1048 review fixes, 5-minute schedule floor, durable degraded history ([#1053](https://github.com/faucet-hq/faucet-stream/pull/1053))
- *(serve-ui)* Show pipeline block and state store schemas on the Schemas page ([#1039](https://github.com/faucet-hq/faucet-stream/pull/1039))

### Features

- *(serve)* Schedules and Policy in the console, tenant schedules and policies, persistent history by default ([#1048](https://github.com/faucet-hq/faucet-stream/pull/1048))
- *(serve-ui)* Add a Feeds page marked soon ([#1045](https://github.com/faucet-hq/faucet-stream/pull/1045))

### Dependencies

- Bumped with: faucet-auth 1.5.1 → 1.5.2, faucet-common-azure 1.2.4 → 1.2.5, faucet-common-bigquery 1.3.1 → 1.3.2, faucet-common-clickhouse 1.2.2 → 1.2.3, faucet-common-databricks 1.1.3 → 1.1.4, faucet-common-delta 1.3.3 → 1.3.4, faucet-common-dynamodb 1.2.1 → 1.2.2, faucet-common-elasticsearch 1.2.1 → 1.2.2, faucet-common-file 1.1.3 → 1.1.4, faucet-common-gcs 1.3.1 → 1.3.2, faucet-common-iceberg 1.2.1 → 1.2.2, faucet-common-kafka 1.3.1 → 1.3.2, faucet-common-kinesis 1.2.1 → 1.2.2, faucet-common-mssql 1.3.1 → 1.3.2, faucet-common-nats 1.2.3 → 1.2.4, faucet-common-oracle 1.2.1 → 1.2.2, faucet-common-pubsub 1.3.1 → 1.3.2, faucet-common-rabbitmq 1.1.3 → 1.1.4, faucet-common-redis 1.0.1 → 1.0.2, faucet-common-redshift 1.2.3 → 1.2.4, faucet-common-s3 1.0.2 → 1.0.3, faucet-common-singer 1.1.2 → 1.1.3, faucet-common-snowflake 1.3.1 → 1.3.2, faucet-common-spanner 1.2.3 → 1.2.4, faucet-common-sql 1.1.1 → 1.1.2, faucet-common-sqs 1.2.1 → 1.2.2, faucet-core 1.16.0 → 1.17.0, faucet-lineage 2.4.1 → 2.4.2, faucet-registry 1.0.1 → 1.0.2, faucet-sink-azure-blob 1.2.4 → 1.2.5, faucet-sink-bigquery 1.10.1 → 1.10.2, faucet-sink-clickhouse 1.4.1 → 1.4.2, faucet-sink-csv 1.6.1 → 1.6.2, faucet-sink-databricks 1.2.1 → 1.2.2, faucet-sink-delta 1.4.2 → 1.4.3, faucet-sink-duckdb 1.4.0 → 1.4.1, faucet-sink-dynamodb 1.2.1 → 1.2.2, faucet-sink-elasticsearch 1.8.1 → 1.8.2, faucet-sink-file 1.1.3 → 1.1.4, faucet-sink-gcs 1.6.1 → 1.6.2, faucet-sink-http 1.6.1 → 1.6.2, faucet-sink-iceberg 1.7.1 → 1.7.2, faucet-sink-jsonl 1.6.1 → 1.6.2, faucet-sink-kafka 1.7.1 → 1.7.2, faucet-sink-kinesis 1.3.1 → 1.3.2, faucet-sink-mongodb 1.9.1 → 1.9.2, faucet-sink-mssql 1.8.1 → 1.8.2, faucet-sink-mysql 1.10.1 → 1.10.2, faucet-sink-nats 1.2.2 → 1.2.3, faucet-sink-oracle 1.2.1 → 1.2.2, faucet-sink-parquet 1.6.1 → 1.6.2, faucet-sink-postgres 1.10.1 → 1.10.2, faucet-sink-pubsub 1.3.1 → 1.3.2, faucet-sink-rabbitmq 1.1.2 → 1.1.3, faucet-sink-redis 1.6.1 → 1.6.2, faucet-sink-redshift 1.4.1 → 1.4.2, faucet-sink-s3 1.7.1 → 1.7.2, faucet-sink-sftp 1.2.3 → 1.2.4, faucet-sink-singer 1.1.2 → 1.1.3, faucet-sink-snowflake 1.8.1 → 1.8.2, faucet-sink-spanner 1.4.1 → 1.4.2, faucet-sink-sqlite 1.10.1 → 1.10.2, faucet-sink-sqs 1.3.1 → 1.3.2, faucet-sink-stdout 1.6.1 → 1.6.2, faucet-source-azure-blob 1.2.4 → 1.2.5, faucet-source-bigquery 1.7.1 → 1.7.2, faucet-source-clickhouse 1.2.3 → 1.2.4, faucet-source-csv 1.7.1 → 1.7.2, faucet-source-databricks 1.3.3 → 1.3.4, faucet-source-delta 1.4.3 → 1.4.4, faucet-source-duckdb 1.4.1 → 1.4.2, faucet-source-dynamodb 1.2.1 → 1.2.2, faucet-source-elasticsearch 1.7.1 → 1.7.2, faucet-source-file 1.2.0 → 1.2.1, faucet-source-gcs 1.9.1 → 1.9.2, faucet-source-graphql 1.8.1 → 1.8.2, faucet-source-grpc 1.6.1 → 1.6.2, faucet-source-iceberg 1.2.1 → 1.2.2, faucet-source-kafka 1.6.1 → 1.6.2, faucet-source-kinesis 1.3.1 → 1.3.2, faucet-source-mongodb 1.8.1 → 1.8.2, faucet-source-mongodb-cdc 1.5.1 → 1.5.2, faucet-source-mssql 1.7.1 → 1.7.2, faucet-source-mssql-cdc 1.2.3 → 1.2.4, faucet-source-mysql 1.9.1 → 1.9.2, faucet-source-mysql-cdc 1.5.1 → 1.5.2, faucet-source-nats 1.2.2 → 1.2.3, faucet-source-oracle 1.2.1 → 1.2.2, faucet-source-oracle-cdc 1.2.1 → 1.2.2, faucet-source-parquet 1.7.1 → 1.7.2, faucet-source-postgres 1.10.1 → 1.10.2, faucet-source-postgres-cdc 1.6.1 → 1.6.2, faucet-source-pubsub 1.3.1 → 1.3.2, faucet-source-rabbitmq 1.1.2 → 1.1.3, faucet-source-redis 1.6.1 → 1.6.2, faucet-source-redshift 1.3.1 → 1.3.2, faucet-source-rest 1.9.1 → 1.9.2, faucet-source-s3 1.11.1 → 1.11.2, faucet-source-sftp 1.3.3 → 1.3.4, faucet-source-singer 1.3.2 → 1.3.3, faucet-source-snowflake 1.6.1 → 1.6.2, faucet-source-spanner 1.3.3 → 1.3.4, faucet-source-sqlite 1.9.1 → 1.9.2, faucet-source-sqs 1.3.1 → 1.3.2, faucet-source-webhook 1.4.1 → 1.4.2, faucet-source-websocket 1.4.1 → 1.4.2, faucet-source-xml 1.9.1 → 1.9.2, faucet-state-postgres 1.5.1 → 1.5.2, faucet-state-redis 1.3.1 → 1.3.2, faucet-transform-sql 1.5.1 → 1.5.2, faucet-transform-wasm 1.2.2 → 1.2.3

## [1.17.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.16.0...faucet-cli-v1.17.0) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))
- #1007 review findings, history pool, MSSQL reconnect stack, code-scanning and advisories ([#1018](https://github.com/faucet-hq/faucet-stream/pull/1018))

### Features

- Web console redesign + Overview, Grafana dashboards, one GitHub release per release PR, demo template tests ([#1007](https://github.com/faucet-hq/faucet-stream/pull/1007))

### Testing

- Kinesis LocalStack tests fail fast ([#999](https://github.com/faucet-hq/faucet-stream/pull/999)), and fixture-heavy unit tests move out of CodeQL's scan ([#1001](https://github.com/faucet-hq/faucet-stream/pull/1001))

### Dependencies

- Bumped with: faucet-auth 1.5.0 → 1.5.1, faucet-common-azure 1.2.3 → 1.2.4, faucet-common-bigquery 1.3.0 → 1.3.1, faucet-common-clickhouse 1.2.1 → 1.2.2, faucet-common-databricks 1.1.2 → 1.1.3, faucet-common-delta 1.3.2 → 1.3.3, faucet-common-dynamodb 1.2.0 → 1.2.1, faucet-common-elasticsearch 1.2.0 → 1.2.1, faucet-common-file 1.1.2 → 1.1.3, faucet-common-gcs 1.3.0 → 1.3.1, faucet-common-iceberg 1.2.0 → 1.2.1, faucet-common-kafka 1.3.0 → 1.3.1, faucet-common-kinesis 1.2.0 → 1.2.1, faucet-common-mssql 1.3.0 → 1.3.1, faucet-common-nats 1.2.2 → 1.2.3, faucet-common-oracle 1.2.0 → 1.2.1, faucet-common-pubsub 1.3.0 → 1.3.1, faucet-common-rabbitmq 1.1.2 → 1.1.3, faucet-common-redis 1.0.0 → 1.0.1, faucet-common-redshift 1.2.2 → 1.2.3, faucet-common-s3 1.0.1 → 1.0.2, faucet-common-sftp 1.1.2 → 1.1.3, faucet-common-singer 1.1.1 → 1.1.2, faucet-common-snowflake 1.3.0 → 1.3.1, faucet-common-spanner 1.2.2 → 1.2.3, faucet-common-sql 1.1.0 → 1.1.1, faucet-common-sqs 1.2.0 → 1.2.1, faucet-core 1.15.0 → 1.16.0, faucet-lineage 2.4.0 → 2.4.1, faucet-registry 1.0.0 → 1.0.1, faucet-sink-azure-blob 1.2.3 → 1.2.4, faucet-sink-bigquery 1.10.0 → 1.10.1, faucet-sink-clickhouse 1.4.0 → 1.4.1, faucet-sink-csv 1.6.0 → 1.6.1, faucet-sink-databricks 1.2.0 → 1.2.1, faucet-sink-delta 1.4.1 → 1.4.2, faucet-sink-duckdb 1.3.0 → 1.4.0, faucet-sink-dynamodb 1.2.0 → 1.2.1, faucet-sink-elasticsearch 1.8.0 → 1.8.1, faucet-sink-file 1.1.2 → 1.1.3, faucet-sink-gcs 1.6.0 → 1.6.1, faucet-sink-http 1.6.0 → 1.6.1, faucet-sink-iceberg 1.7.0 → 1.7.1, faucet-sink-jsonl 1.6.0 → 1.6.1, faucet-sink-kafka 1.7.0 → 1.7.1, faucet-sink-kinesis 1.3.0 → 1.3.1, faucet-sink-mongodb 1.9.0 → 1.9.1, faucet-sink-mssql 1.8.0 → 1.8.1, faucet-sink-mysql 1.10.0 → 1.10.1, faucet-sink-nats 1.2.1 → 1.2.2, faucet-sink-oracle 1.2.0 → 1.2.1, faucet-sink-parquet 1.6.0 → 1.6.1, faucet-sink-postgres 1.10.0 → 1.10.1, faucet-sink-pubsub 1.3.0 → 1.3.1, faucet-sink-rabbitmq 1.1.1 → 1.1.2, faucet-sink-redis 1.6.0 → 1.6.1, faucet-sink-redshift 1.4.0 → 1.4.1, faucet-sink-s3 1.7.0 → 1.7.1, faucet-sink-sftp 1.2.2 → 1.2.3, faucet-sink-singer 1.1.1 → 1.1.2, faucet-sink-snowflake 1.8.0 → 1.8.1, faucet-sink-spanner 1.4.0 → 1.4.1, faucet-sink-sqlite 1.10.0 → 1.10.1, faucet-sink-sqs 1.3.0 → 1.3.1, faucet-sink-stdout 1.6.0 → 1.6.1, faucet-source-azure-blob 1.2.3 → 1.2.4, faucet-source-bigquery 1.7.0 → 1.7.1, faucet-source-clickhouse 1.2.2 → 1.2.3, faucet-source-csv 1.7.0 → 1.7.1, faucet-source-databricks 1.3.2 → 1.3.3, faucet-source-delta 1.4.2 → 1.4.3, faucet-source-duckdb 1.4.0 → 1.4.1, faucet-source-dynamodb 1.2.0 → 1.2.1, faucet-source-elasticsearch 1.7.0 → 1.7.1, faucet-source-file 1.1.2 → 1.2.0, faucet-source-gcs 1.9.0 → 1.9.1, faucet-source-graphql 1.8.0 → 1.8.1, faucet-source-grpc 1.6.0 → 1.6.1, faucet-source-iceberg 1.2.0 → 1.2.1, faucet-source-kafka 1.6.0 → 1.6.1, faucet-source-kinesis 1.3.0 → 1.3.1, faucet-source-mongodb 1.8.0 → 1.8.1, faucet-source-mongodb-cdc 1.5.0 → 1.5.1, faucet-source-mssql 1.7.0 → 1.7.1, faucet-source-mssql-cdc 1.2.2 → 1.2.3, faucet-source-mysql 1.9.0 → 1.9.1, faucet-source-mysql-cdc 1.5.0 → 1.5.1, faucet-source-nats 1.2.1 → 1.2.2, faucet-source-oracle 1.2.0 → 1.2.1, faucet-source-oracle-cdc 1.2.0 → 1.2.1, faucet-source-parquet 1.7.0 → 1.7.1, faucet-source-postgres 1.10.0 → 1.10.1, faucet-source-postgres-cdc 1.6.0 → 1.6.1, faucet-source-pubsub 1.3.0 → 1.3.1, faucet-source-rabbitmq 1.1.1 → 1.1.2, faucet-source-redis 1.6.0 → 1.6.1, faucet-source-redshift 1.3.0 → 1.3.1, faucet-source-rest 1.9.0 → 1.9.1, faucet-source-s3 1.11.0 → 1.11.1, faucet-source-sftp 1.3.2 → 1.3.3, faucet-source-singer 1.3.1 → 1.3.2, faucet-source-snowflake 1.6.0 → 1.6.1, faucet-source-spanner 1.3.2 → 1.3.3, faucet-source-sqlite 1.9.0 → 1.9.1, faucet-source-sqs 1.3.0 → 1.3.1, faucet-source-webhook 1.4.0 → 1.4.1, faucet-source-websocket 1.4.0 → 1.4.1, faucet-source-xml 1.9.0 → 1.9.1, faucet-state-postgres 1.5.0 → 1.5.1, faucet-state-redis 1.3.0 → 1.3.1, faucet-transform-sql 1.5.0 → 1.5.1, faucet-transform-wasm 1.2.1 → 1.2.2

## [1.16.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.15.1...faucet-cli-v1.16.0) - 2026-10-29

### Bug Fixes

- Template param path checks, run-request depends_on, YAML on yaml_serde, DuckDB writers, OpenTelemetry 0.33, MSSQL on tiberius 0.13 ([#993](https://github.com/faucet-hq/faucet-stream/pull/993))
- *(deps)* Zip 9.0.5, OSV config for the fuzz lockfile, MSRV badge, SPDX-named license file ([#992](https://github.com/faucet-hq/faucet-stream/pull/992))
- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Fresh-resolve pin, last #930 finding, dependency cleanup, YAML module, template for_each and pair bootstrap ([#954](https://github.com/faucet-hq/faucet-stream/pull/954))
- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))
- *(dist)* Ship the full feature set in the prebuilt binaries ([#942](https://github.com/faucet-hq/faucet-stream/pull/942))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))
- Typed warehouse tables, sealed cluster secret params, execution pools, run label filter, Iceberg REST + Kafka codec fixes ([#966](https://github.com/faucet-hq/faucet-stream/pull/966))

### Miscellaneous

- Upgrade the Rust toolchain to 1.99.1 (MSRV 1.99, async-trait 0.1.92) ([#969](https://github.com/faucet-hq/faucet-stream/pull/969))

## [1.15.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.15.0...faucet-cli-v1.15.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))
- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

### Miscellaneous

- Enable database features only in the respective connectors ([#901](https://github.com/faucet-hq/faucet-stream/pull/901))

## [1.15.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.14.0...faucet-cli-v1.15.0) - 2026-10-17

### Bug Fixes

- *(serve)* Deployment and chaos-test follow-ups — readiness, migration race, schedule catch-up, chart upgrades, console, arm64 images, dependency fixes ([#917](https://github.com/faucet-hq/faucet-stream/pull/917))

### Features

- *(hub)* Faucet hub import openapi — draft a source template from an API description ([#922](https://github.com/faucet-hq/faucet-stream/pull/922))

## [1.14.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.13.3...faucet-cli-v1.14.0) - 2026-10-15

### Bug Fixes

- *(core)* Second-review fixes for the RFC 0014 family drivers; instruction-count pipeline budget ([#897](https://github.com/faucet-hq/faucet-stream/pull/897))
- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))
- Per-change mirror replay skip, duckdb 1.10506; agent skills with requires_faucet; Helm values for every serve feature ([#858](https://github.com/faucet-hq/faucet-stream/pull/858))

### Documentation

- Correct cdc_unwrap TOAST marker note and list keys_case `dot` mode ([#848](https://github.com/faucet-hq/faucet-stream/pull/848))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))
- Lossless incremental replication for postgres/mysql, and durable OTLP log shipping ([#852](https://github.com/faucet-hq/faucet-stream/pull/852))
- *(image)* The full image carries every feature, plus an opt-in full-oracle tag ([#847](https://github.com/faucet-hq/faucet-stream/pull/847))

## [1.13.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.13.2...faucet-cli-v1.13.3) - 2026-10-08

### Upgrade notes

This release closes the 730 findings of the production-readiness audit (#789) and 15 bug issues. Most changes are fixes; these change behaviour you may notice:

- **Composed Template Hub pipelines get new state keys** (`{source}.{sink}::{stream}`), so each existing composed pipeline starts once from an empty bookmark. Set `state_scope: source` in the deployment overlay to keep the old keys.
- **Concurrent runs of the same row are refused** while another run holds its lease (also across `faucet serve` runs); pass `faucet run --force` to take over. A crashed run's lease on the same host is taken over automatically.
- **An interrupted `faucet run` / `faucet schedule` flushes at the next page boundary and exits 130.**
- **Postgres / MySQL JSON columns:** a number a float can't hold exactly fails the run; set `json_big_numbers: string` to keep the exact digits as a string.
- **BigQuery sink:** a record field the table has no column for fails the write (it was dropped silently); `bulk_load.write_disposition` other than `WRITE_APPEND` is refused; job waits default to 1 h and cancel on timeout.
- **REST source:** credentials go only to `base_url`'s origin or the new `trusted_hosts`; https → http links fail.
- **Validation is stricter:** unknown transform config keys, unknown shared `auth:` provider keys, unresolved secret directives, community hub templates that read env/secrets without `--trust`, and `hub lint` / `template register` on templates `faucet validate` would reject are all refused. `faucet validate` checks topology configs offline.
- **Parquet / Iceberg / Delta sources:** decimals are exact strings, NaN/Infinity are strings, nulls are `null`. Object-store sources skip `_SUCCESS`, `.crc`, `_temporary/` and folder markers (new `include` glob) and refuse objects over 2 GiB.
- **`json_encode`** writes sorted keys again (as before 1.13.2).
- **Encrypted state and encrypted JSON Lines files** use a new format older faucet versions can't read (older files are still read).
- **`faucet serve`:** the vault key must be at least 32 bytes; a history database written by a newer binary refuses to start; shutdown returns a draining 503 and a clustered shutdown requeues unfinished runs; callbacks no longer follow redirects.
- **Prebuilt binaries** now include `mcp`, notifications, the secrets managers, the catalog and both persistent history backends.

Full lists per area: the "Behaviour changes" sections of [#827](https://github.com/faucet-hq/faucet-stream/pull/827), [#839](https://github.com/faucet-hq/faucet-stream/pull/839) and [#840](https://github.com/faucet-hq/faucet-stream/pull/840).


### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- MEDIUM/LOW security findings from the #789 audit (serve, supply chain, auth, secrets) ([#827](https://github.com/faucet-hq/faucet-stream/pull/827))
- Close the API source, file and messaging findings of the production-readiness audit (#789 group D)
- Close the core engine and CLI runtime findings of the production-readiness audit (#789 group B)
- Close the security and trust-boundary findings of the production-readiness audit (#789 group A)

### Testing

- *(cli)* The pipeline_test_cmd matrix fixture appends to its shared jsonl sink ([#816](https://github.com/faucet-hq/faucet-stream/pull/816))

## [1.13.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.13.1...faucet-cli-v1.13.2) - 2026-10-06

### Bug Fixes

- *(docs.rs)* Cap docs.rs build parallelism for faucet-stream and faucet-cli ([#805](https://github.com/faucet-hq/faucet-stream/pull/805))

## [1.13.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.13.0...faucet-cli-v1.13.1) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))

## [1.13.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.12.0...faucet-cli-v1.13.0) - 2026-09-29

### Bug Fixes

- *(hub)* An unchanged template is the newest version whatever commit index.json names ([#689](https://github.com/faucet-hq/faucet-stream/pull/689))
- SQLite write-lock contention, topology cooldown, LPT dispatch, JSON logs (issue audit #580+) ([#667](https://github.com/faucet-hq/faucet-stream/pull/667))
- Three inert config knobs — connector config validation, delta target_file_size, object-store concurrency ([#665](https://github.com/faucet-hq/faucet-stream/pull/665))
- Replace every message-grep classification with a typed one, and close the core retry gate ([#656](https://github.com/faucet-hq/faucet-stream/pull/656))
- *(serve)* Bound the unlimited preview path; refuse external outputs ([#643](https://github.com/faucet-hq/faucet-stream/pull/643))
- *(serve-ui)* Wider schemas page, no timestamp wrap, single-dash tz label ([#607](https://github.com/faucet-hq/faucet-stream/pull/607))
- *(serve-ui)* Repair templates UI — actions row, search, sortable header ([#598](https://github.com/faucet-hq/faucet-stream/pull/598))

### Documentation

- *(hub)* Examples use full owner/name template ids ([#690](https://github.com/faucet-hq/faucet-stream/pull/690))
- *(hub)* Stars are discussion upvotes ([#687](https://github.com/faucet-hq/faucet-stream/pull/687))
- Add the canonical verb registry and finish the coverage-policy change ([#655](https://github.com/faucet-hq/faucet-stream/pull/655))

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Response-driven rate-limit waits, Shopify bulk operations and the Connector Hub export ([#774](https://github.com/faucet-hq/faucet-stream/pull/774))
- REST/GraphQL source gaps, silent-data-loss fixes and Google service-account auth ([#760](https://github.com/faucet-hq/faucet-stream/pull/760))
- Multi-table faucet mirror over a table set, and prebuilt Windows binaries ([#758](https://github.com/faucet-hq/faucet-stream/pull/758))
- Local file source and sink, Avro/ORC formats, Singer target bridge, source throttling metrics and template row selection ([#745](https://github.com/faucet-hq/faucet-stream/pull/745))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- Oracle (source, LogMiner CDC, sink), Iceberg source, DynamoDB (source + Streams CDC, sink) and Databricks sink ([#739](https://github.com/faucet-hq/faucet-stream/pull/739))
- *(serve)* Multi-tenant embedded integrations — tenants, sealed connections, hosted OAuth, fan-out ([#738](https://github.com/faucet-hq/faucet-stream/pull/738))
- Change requests (plan → approve → run), run budgets, and cost & usage accounting ([#730](https://github.com/faucet-hq/faucet-stream/pull/730))
- Data-flow policies (`policy:` / `--policy`) and change impact analysis (`plan --impact`)
- Learned column profiles with drift detection (`profiling:`) ([#726](https://github.com/faucet-hq/faucet-stream/pull/726))
- Content verification (`faucet verify`) and run rollback (`faucet rollback`) ([#725](https://github.com/faucet-hq/faucet-stream/pull/725))
- *(templates)* Admin-only template lifecycle with a role-aware console, per-version deprecation, and cross-hub composition ([#700](https://github.com/faucet-hq/faucet-stream/pull/700))
- RabbitMQ connector pair, GCS emulator suites in CI, integration-coverage gate, sectioned trigger form ([#699](https://github.com/faucet-hq/faucet-stream/pull/699))
- Deployment overlays, template version deprecation, first-run tables, one-meaning vocabulary ([#693](https://github.com/faucet-hq/faucet-stream/pull/693))
- *(hub)* Trust signals for templates — stars, freshness, issues; hub list --sort ([#686](https://github.com/faucet-hq/faucet-stream/pull/686))
- *(hub)* The official template set is the faucet-hq namespace ([#684](https://github.com/faucet-hq/faucet-stream/pull/684))
- *(hub)* Owner-scoped template ids (owner/name), catalog versions with @stable/@newest/@N ([#683](https://github.com/faucet-hq/faucet-stream/pull/683))
- *(hub)* Hosted Template Hub — remote --hub catalogs, hub sync origins, registry matrix ([#681](https://github.com/faucet-hq/faucet-stream/pull/681))
- *(templates)* Kind-aware registry — source × sink templates compose at trigger time (RFC 0008) ([#680](https://github.com/faucet-hq/faucet-stream/pull/680))
- *(cli)* Template Hub — source/sink-split templates composed at run time
- *(templates)* Host + sync pipeline templates from remote origins (RFC 0006)
- *(core)* Run governance on the columnar fast path ([#673](https://github.com/faucet-hq/faucet-stream/pull/673))
- Arrow-columnar REST→BigQuery, vectorized transforms, lighter lineage UX ([#672](https://github.com/faucet-hq/faucet-stream/pull/672))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))
- Generic REST discovery, partitioned typed OData, byte-passthrough loads + BigQuery/serve upgrades ([#650](https://github.com/faucet-hq/faucet-stream/pull/650))
- *(serve,serve-ui)* Source-backed dataset preview for local sink outputs ([#642](https://github.com/faucet-hq/faucet-stream/pull/642))
- *(serve)* Retention GC for local sink outputs + Datasets-page cleanup controls ([#596](https://github.com/faucet-hq/faucet-stream/pull/596))
- *(serve-ui)* Timezone selector, templates sort/filter, inline-markdown descriptions + polish ([#603](https://github.com/faucet-hq/faucet-stream/pull/603))
- *(serve-ui)* Themed date picker, dropdown chevrons, and schema/template polish ([#601](https://github.com/faucet-hq/faucet-stream/pull/601))

### Testing

- Cover the three pure decisions that were only reachable through I/O ([#659](https://github.com/faucet-hq/faucet-stream/pull/659))

## [1.12.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.11.0...faucet-cli-v1.12.0) - 2026-08-24

### Features

- *(cli,serve)* Template clean-config view (--clean, ?clean API, UI toggle) ([#593](https://github.com/faucet-hq/faucet-stream/pull/593))
- BigQuery auto-create-table + Meltano-migration connector/CLI gaps (#567–#569, #573) ([#577](https://github.com/faucet-hq/faucet-stream/pull/577))
- *(serve-ui)* Search box on the Templates list ([#574](https://github.com/faucet-hq/faucet-stream/pull/574))

## [1.11.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.10.0...faucet-cli-v1.11.0) - 2026-08-23

### Features

- Meltano-migration connector gaps — REST pagination/records, graphql/sql/auth/transform features, overwrite fan-out fix (#547–#558) ([#563](https://github.com/faucet-hq/faucet-stream/pull/563))
- Config-driven parity — REST headers/async-url, XML decode/paging, flow-auth sign/capture (#539–#544) ([#545](https://github.com/faucet-hq/faucet-stream/pull/545))
- Rest partitions fan-out + repeated query params, cross_join transform, ClickHouse staged load (#535/#536/#534/#528) ([#537](https://github.com/faucet-hq/faucet-stream/pull/537))
- Datetime window slicing, tree_flatten, staged-load foundation, persistent run logs, chained discovery (#527–#531) ([#532](https://github.com/faucet-hq/faucet-stream/pull/532))
- Response-decode + async-job (rest), scoped overwrite, run/lineage metadata columns ([#526](https://github.com/faucet-hq/faucet-stream/pull/526))
- *(source)* Composable auth flows, OData mode + $metadata discovery, server-side incremental push-down ([#524](https://github.com/faucet-hq/faucet-stream/pull/524))
- *(transforms)* Inbuilt reshape transforms — json_encode, unpivot, lookup ([#520](https://github.com/faucet-hq/faucet-stream/pull/520))
- *(cli)* Discovery-driven request matrix (discover + for_each cross-product) ([#509](https://github.com/faucet-hq/faucet-stream/pull/509))
- *(source-rest)* Add response_format json|csv|excel for authed file bodies ([#508](https://github.com/faucet-hq/faucet-stream/pull/508))
- MTLS, ES overwrite, OAuth1, and completeness reconciliation ([#506](https://github.com/faucet-hq/faucet-stream/pull/506))
- *(sinks)* Add write_mode: overwrite (full-refresh) across data-storage sinks ([#493](https://github.com/faucet-hq/faucet-stream/pull/493))

## [1.10.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.9.0...faucet-cli-v1.10.0) - 2026-08-16

### Features

- *(cli)* --json for list/validate, schema --list, connector labels, and validation & test hardening ([#491](https://github.com/faucet-hq/faucet-stream/pull/491))
- *(sources)* Fail-fast config validation for csv/duckdb/elasticsearch/gcs/graphql ([#489](https://github.com/faucet-hq/faucet-stream/pull/489))

## [1.9.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.8.1...faucet-cli-v1.9.0) - 2026-08-15

### Features

- Generic range partitioning with bound discovery ([#486](https://github.com/faucet-hq/faucet-stream/pull/486))
- Scoped cleanup — delete records missing from a source's completeness claim ([#484](https://github.com/faucet-hq/faucet-stream/pull/484))
- *(serve)* Per-run completion callbacks, with run identity in the notify payload ([#482](https://github.com/faucet-hq/faucet-stream/pull/482))

## [1.8.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.8.0...faucet-cli-v1.8.1) - 2026-08-10

### Miscellaneous

- Updated the following local packages: faucet-source-postgres, faucet-source-mysql, faucet-source-mssql, faucet-source-gcs, faucet-source-s3, faucet-source-mongodb, faucet-source-sqlite, faucet-source-elasticsearch, faucet-source-bigquery, faucet-source-snowflake, faucet-source-spanner, faucet-sink-gcs, faucet-sink-s3

## [1.8.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.7.1...faucet-cli-v1.8.0) - 2026-08-09

### Bug Fixes

- Second-pass audit — wide-integer corruption in the Arrow/SQL shim and SQL binds, backfill DST windows (#460, #461, #462) ([#463](https://github.com/faucet-hq/faucet-stream/pull/463))
- Resolve the fourth hardening audit — topology governance bypass, SQS at-most-once, control-plane secret leaks ([#456](https://github.com/faucet-hq/faucet-stream/pull/456)) ([#457](https://github.com/faucet-hq/faucet-stream/pull/457))

### Features

- *(conformance,xml)* Registry-allowlist parity + capability matrix ([#465](https://github.com/faucet-hq/faucet-stream/pull/465)), soap: ergonomics block ([#468](https://github.com/faucet-hq/faucet-stream/pull/468)) ([#469](https://github.com/faucet-hq/faucet-stream/pull/469))
- *(topology)* Exactly-once delivery + per-node SLA/notify/lineage/catalog ([#464](https://github.com/faucet-hq/faucet-stream/pull/464))
- *(templates)* Release lifecycle (launch/rollback/deprecate) + console versions page ([#455](https://github.com/faucet-hq/faucet-stream/pull/455))
- *(serve)* Pipeline template registry + parameterized trigger API ([#452](https://github.com/faucet-hq/faucet-stream/pull/452))

## [1.7.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.6.0...faucet-cli-v1.7.0) - 2026-07-31

### Bug Fixes

- Keep transform additions a minor release — pin touched crates to 1.x

### Features

- *(transform-wasm)* Add WebAssembly (wasmtime) per-record transform ([#124](https://github.com/faucet-hq/faucet-stream/pull/124)) ([#426](https://github.com/faucet-hq/faucet-stream/pull/426))
- *(iceberg)* Additive schema evolution via iceberg-rust 0.10.0 ([#255](https://github.com/faucet-hq/faucet-stream/pull/255)); fix(cli): run summary → stderr ([#424](https://github.com/faucet-hq/faucet-stream/pull/424)) ([#425](https://github.com/faucet-hq/faucet-stream/pull/425))
- *(cli)* MCP server — agent-operable control plane ([#420](https://github.com/faucet-hq/faucet-stream/pull/420)) ([#422](https://github.com/faucet-hq/faucet-stream/pull/422))
- *(cli)* Topology mode — fan-out (tee), fan-in (merge), and cross-source join (#71, #72) ([#421](https://github.com/faucet-hq/faucet-stream/pull/421))
- *(transforms)* [**breaking**] Hash / json_parse / coalesce / split / join, value_case title+capitalize, keys_case dot, stdout csv (#403–#409) — faucet-core 2.0.0 ([#418](https://github.com/faucet-hq/faucet-stream/pull/418))
- *(connectors)* Add DuckDB, SQS, NATS, SFTP connector pairs + Airtable REST recipe

### Testing

- *(cli)* Whitelist SFTP_PASSWORD + AIRTABLE_* env for example-validate test

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.5.0...faucet-cli-v1.6.0) - 2026-07-24

### Documentation

- Architecture-review follow-ups — ADRs, SDK streaming docs, build_pipeline refactor, Arrow benchmark ([#324](https://github.com/faucet-hq/faucet-stream/pull/324)) ([#373](https://github.com/faucet-hq/faucet-stream/pull/373))

### Features

- Live `run` progress + Arrow BigQuery & Snowflake paths (#385, #380, #381) ([#395](https://github.com/faucet-hq/faucet-stream/pull/395))
- *(cli)* Tier-3 commands — fmt, explain, history, run --output json (#387,#389,#390,#391) ([#394](https://github.com/faucet-hq/faucet-stream/pull/394))
- *(cli)* `faucet migrate` + `doctor --offline` config linter (#388, #392) ([#393](https://github.com/faucet-hq/faucet-stream/pull/393))
- *(cli)* Shell tab-completion — `faucet completions` + dynamic (registry/config-aware) completion ([#383](https://github.com/faucet-hq/faucet-stream/pull/383)) ([#384](https://github.com/faucet-hq/faucet-stream/pull/384))
- Arrow columnar path for S3, GCS, and Databricks — RFC 0002 Phase 4 ([#375](https://github.com/faucet-hq/faucet-stream/pull/375)) ([#382](https://github.com/faucet-hq/faucet-stream/pull/382))
- *(cli)* Runtime matrix-row selection model (#370, #371, #376, #377) ([#379](https://github.com/faucet-hq/faucet-stream/pull/379))
- *(cli)* Config-change preview — `faucet plan --diff` ([#374](https://github.com/faucet-hq/faucet-stream/pull/374)) ([#378](https://github.com/faucet-hq/faucet-stream/pull/378))
- *(cli)* Surface connector conformance maturity tiers ([#330](https://github.com/faucet-hq/faucet-stream/pull/330)) ([#367](https://github.com/faucet-hq/faucet-stream/pull/367))
- *(connectors)* Redshift, Pub/Sub, ClickHouse, Azure Blob, and SQL Server CDC ([#362](https://github.com/faucet-hq/faucet-stream/pull/362))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.4.0...faucet-cli-v1.5.0) - 2026-07-17

### Bug Fixes

- Resolve #321 medium/low audit findings (quality/contract equality, CDC, pagination, serve, observability) ([#323](https://github.com/faucet-hq/faucet-stream/pull/323))
- Resolve #321 critical/high audit findings (exactly-once, cluster, transform-sql, compression) ([#322](https://github.com/faucet-hq/faucet-stream/pull/322))

### Features

- *(databricks)* Databricks SQL query source via Statement Execution API ([#320](https://github.com/faucet-hq/faucet-stream/pull/320))
- *(delta)* Apache Delta Lake source + sink via delta-rs ([#319](https://github.com/faucet-hq/faucet-stream/pull/319))
- Encryption at rest for state/DLQ + live TUI for faucet run ([#315](https://github.com/faucet-hq/faucet-stream/pull/315))
- Google Cloud Spanner source + sink connectors ([#312](https://github.com/faucet-hq/faucet-stream/pull/312))
- Connector conformance battery + tiers, FCP spec, sink-bound benchmark, sink config fixes ([#307](https://github.com/faucet-hq/faucet-stream/pull/307))
- *(cli)* Plugin loading, schema config, connector scaffolding + registry, plan/dev, hot reload ([#306](https://github.com/faucet-hq/faucet-stream/pull/306))
- AWS Kinesis source + sink connectors and shipped Grafana dashboards / Prometheus alerts
- Faucet discover (live source introspection) + faucet backfill (resumable historical replay)

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.3.0...faucet-cli-v1.4.0) - 2026-07-10

### Features

- Typed delivery guarantees, effectively-once coverage expansion, and prebuilt binary distribution ([#294](https://github.com/faucet-hq/faucet-stream/pull/294))
- Singer tap bridge + conformance battery (+ docs precision & Meltano benchmark) ([#289](https://github.com/faucet-hq/faucet-stream/pull/289))

### Miscellaneous

- *(dist)* Homebrew tap homebrew-faucet-stream, formula faucet-cli ([#295](https://github.com/faucet-hq/faucet-stream/pull/295))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.2.0...faucet-cli-v1.3.0) - 2026-07-08

### Features

- Persistent Data Movement Catalog — datasets, schema timelines & lineage graph ([#286](https://github.com/faucet-hq/faucet-stream/pull/286))
- *(cli)* DLQ replay & management — faucet dlq inspect / replay / discard ([#281](https://github.com/faucet-hq/faucet-stream/pull/281)) ([#285](https://github.com/faucet-hq/faucet-stream/pull/285))
- *(cli)* Notification & incident routing — Slack / PagerDuty / webhook ([#280](https://github.com/faucet-hq/faucet-stream/pull/280)) ([#284](https://github.com/faucet-hq/faucet-stream/pull/284))
- *(masking)* PII detection + column-level masking policies ([#206](https://github.com/faucet-hq/faucet-stream/pull/206))
- *(serve)* RBAC + audit log for the control plane ([#205](https://github.com/faucet-hq/faucet-stream/pull/205)) ([#277](https://github.com/faucet-hq/faucet-stream/pull/277))
- *(cli)* Depends_on — completion ordering between matrix rows ([#276](https://github.com/faucet-hq/faucet-stream/pull/276))
- *(cli)* Data-freshness & volume SLA monitoring with anomaly alerts ([#275](https://github.com/faucet-hq/faucet-stream/pull/275))
- *(cli)* Faucet test — fixture-based offline pipeline testing ([#273](https://github.com/faucet-hq/faucet-stream/pull/273))
- *(core)* Data contracts — versioned output schema/constraints enforced per page ([#272](https://github.com/faucet-hq/faucet-stream/pull/272))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-cli-v1.1.0...faucet-cli-v1.2.0) - 2026-06-22

### Bug Fixes

- Resolve all 18 Low reliability/data-integrity findings (F40–F57, #264) ([#267](https://github.com/faucet-hq/faucet-stream/pull/267))
- Resolve all 20 Medium reliability/data-integrity findings (F20–F39, #264) ([#266](https://github.com/faucet-hq/faucet-stream/pull/266))
- Resolve all Critical & High reliability/data-integrity findings ([#264](https://github.com/faucet-hq/faucet-stream/pull/264)) ([#265](https://github.com/faucet-hq/faucet-stream/pull/265))
- *(triggers)* Reject unknown fields in --triggers config ([#232](https://github.com/faucet-hq/faucet-stream/pull/232)) ([#246](https://github.com/faucet-hq/faucet-stream/pull/246))

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))

### Features

- Serve cluster Mode B — source-shard distribution across workers ([#230](https://github.com/faucet-hq/faucet-stream/pull/230)) ([#263](https://github.com/faucet-hq/faucet-stream/pull/263))
- *(observability)* OpenTelemetry (OTLP) trace + metric export ([#201](https://github.com/faucet-hq/faucet-stream/pull/201)) ([#259](https://github.com/faucet-hq/faucet-stream/pull/259))
- Schema-drift handling policy (warn/evolve/ignore/quarantine/fail) ([#194](https://github.com/faucet-hq/faucet-stream/pull/194))
- *(sink-kafka)* Exactly-once delivery via transactional producer ([#216](https://github.com/faucet-hq/faucet-stream/pull/216)) ([#253](https://github.com/faucet-hq/faucet-stream/pull/253))
- Unified resilience policy (retry / circuit-breaker / poison-pill) ([#252](https://github.com/faucet-hq/faucet-stream/pull/252))
- *(cli)* Add execution schema output ([#244](https://github.com/faucet-hq/faucet-stream/pull/244))
- *(sink-bigquery)* Write_mode upsert/delete via in-place MERGE ([#245](https://github.com/faucet-hq/faucet-stream/pull/245))
- Consistent snapshot → CDC replication handoff — faucet replicate ([#189](https://github.com/faucet-hq/faucet-stream/pull/189))
