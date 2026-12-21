# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-dynamodb-v1.2.2...faucet-common-dynamodb-v1.2.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-dynamodb-v1.2.1...faucet-common-dynamodb-v1.2.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-dynamodb-v1.2.0...faucet-common-dynamodb-v1.2.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-dynamodb-v1.1.0...faucet-common-dynamodb-v1.2.0) - 2026-10-29

### Bug Fixes

- Template param path checks, run-request depends_on, YAML on yaml_serde, DuckDB writers, OpenTelemetry 0.33, MSSQL on tiberius 0.13 ([#993](https://github.com/faucet-hq/faucet-stream/pull/993))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-dynamodb-v1.0.1...faucet-common-dynamodb-v1.1.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-dynamodb-v1.0.0...faucet-common-dynamodb-v1.0.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-common-dynamodb-v1.0.0) - 2026-09-29

### Features

- Oracle (source, LogMiner CDC, sink), Iceberg source, DynamoDB (source + Streams CDC, sink) and Databricks sink ([#739](https://github.com/faucet-hq/faucet-stream/pull/739))
