# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.2.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.2.5...faucet-common-spanner-v1.2.6) - 2027-01-02

### Bug Fixes

- Address batch 4 SQL, warehouse and document connector findings

## [1.2.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.2.4...faucet-common-spanner-v1.2.5) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))

## [1.2.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.2.3...faucet-common-spanner-v1.2.4) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.2.2...faucet-common-spanner-v1.2.3) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.2.1...faucet-common-spanner-v1.2.2) - 2026-10-29

### Bug Fixes

- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.2.0...faucet-common-spanner-v1.2.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))
- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.1.1...faucet-common-spanner-v1.2.0) - 2026-10-15

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.1.0...faucet-common-spanner-v1.1.1) - 2026-10-08

### Bug Fixes

- Close the SQL and CDC connector findings of the production-readiness audit (#789 group C)

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.0.6...faucet-common-spanner-v1.1.0) - 2026-09-29

### Features

- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.0.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.0.5...faucet-common-spanner-v1.0.6) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.0.4...faucet-common-spanner-v1.0.5) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.0.3...faucet-common-spanner-v1.0.4) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.0.2...faucet-common-spanner-v1.0.3) - 2026-08-09

### Bug Fixes

- Resolve third-pass audit findings (contract DLQ index, GraphQL cycle guard, redshift null-row, spanner NUMERIC cursor) ([#467](https://github.com/faucet-hq/faucet-stream/pull/467))

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-spanner-v1.0.0...faucet-common-spanner-v1.0.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-common-spanner-v1.0.0) - 2026-07-17

### Features

- Google Cloud Spanner source + sink connectors ([#312](https://github.com/faucet-hq/faucet-stream/pull/312))
