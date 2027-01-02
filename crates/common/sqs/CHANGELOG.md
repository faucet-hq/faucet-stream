# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).

## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sqs-v1.2.2...faucet-common-sqs-v1.2.3) - 2027-01-02

### Bug Fixes

- CDC, API and messaging connector reliability (#1168 batch 5)

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sqs-v1.2.1...faucet-common-sqs-v1.2.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sqs-v1.2.0...faucet-common-sqs-v1.2.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sqs-v1.1.1...faucet-common-sqs-v1.2.0) - 2026-10-29

### Bug Fixes

- Template param path checks, run-request depends_on, YAML on yaml_serde, DuckDB writers, OpenTelemetry 0.33, MSSQL on tiberius 0.13 ([#993](https://github.com/faucet-hq/faucet-stream/pull/993))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sqs-v1.1.0...faucet-common-sqs-v1.1.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sqs-v1.0.5...faucet-common-sqs-v1.1.0) - 2026-09-29

### Features

- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sqs-v1.0.4...faucet-common-sqs-v1.0.5) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sqs-v1.0.3...faucet-common-sqs-v1.0.4) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sqs-v1.0.2...faucet-common-sqs-v1.0.3) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sqs-v1.0.1...faucet-common-sqs-v1.0.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.0] - 2026-07-28

### Features

- Initial release: shared `SqsCredentials` auth enum + `build_client` helper for
  the AWS SQS source and sink connectors ([#412](https://github.com/faucet-hq/faucet-stream/issues/412)).
