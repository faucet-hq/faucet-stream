# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.1.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-databricks-v1.1.5...faucet-common-databricks-v1.1.6) - 2027-01-02

### Bug Fixes

- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- Audit #1190 part A — connector and core correctness, serve core, history, automation and dataset triggers ([#1194](https://github.com/faucet-hq/faucet-stream/pull/1194))
- CDC, API and messaging connector reliability (#1168 batch 5)
- Address batch 4 SQL, warehouse and document connector findings

## [1.1.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-databricks-v1.1.4...faucet-common-databricks-v1.1.5) - 2026-12-21

### Bug Fixes

- Iceberg vended credentials, single-precision cursors, DST schedules and tzdata 2026f, plus the #1100/#1093 follow-ups ([#1121](https://github.com/faucet-hq/faucet-stream/pull/1121))

## [1.1.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-databricks-v1.1.3...faucet-common-databricks-v1.1.4) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-databricks-v1.1.2...faucet-common-databricks-v1.1.3) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-databricks-v1.1.1...faucet-common-databricks-v1.1.2) - 2026-10-29

### Bug Fixes

- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-databricks-v1.1.0...faucet-common-databricks-v1.1.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-databricks-v1.0.1...faucet-common-databricks-v1.1.0) - 2026-10-15

### Features

- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-databricks-v1.0.0...faucet-common-databricks-v1.0.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-common-databricks-v1.0.0) - 2026-09-29

### Features

- Oracle (source, LogMiner CDC, sink), Iceberg source, DynamoDB (source + Streams CDC, sink) and Databricks sink ([#739](https://github.com/faucet-hq/faucet-stream/pull/739))
