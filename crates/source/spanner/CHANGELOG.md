# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.3.5...faucet-source-spanner-v1.4.0) - 2027-01-02

### Bug Fixes

- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- *(reliability)* Address 82 Batch 1 audit findings

### Features

- *(sql)* Opt-in columnar (Arrow) reads for SQL sources, shipped where measured faster ([#1193](https://github.com/faucet-hq/faucet-stream/pull/1193))

## [1.3.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.3.4...faucet-source-spanner-v1.3.5) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Iceberg vended credentials, single-precision cursors, DST schedules and tzdata 2026f, plus the #1100/#1093 follow-ups ([#1121](https://github.com/faucet-hq/faucet-stream/pull/1121))

## [1.3.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.3.3...faucet-source-spanner-v1.3.4) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.3.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.3.2...faucet-source-spanner-v1.3.3) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.3.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.3.1...faucet-source-spanner-v1.3.2) - 2026-10-29

### Bug Fixes

- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.3.0...faucet-source-spanner-v1.3.1) - 2026-10-22

### Bug Fixes

- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.2.1...faucet-source-spanner-v1.3.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.2.0...faucet-source-spanner-v1.2.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the SQL and CDC connector findings of the production-readiness audit (#789 group C)

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.1.3...faucet-source-spanner-v1.2.0) - 2026-09-29

### Features

- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.1.2...faucet-source-spanner-v1.1.3) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-spanner

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.1.1...faucet-source-spanner-v1.1.2) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-spanner

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.1.0...faucet-source-spanner-v1.1.1) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-spanner

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.0.3...faucet-source-spanner-v1.1.0) - 2026-08-10

### Features

- *(conformance)* Add discover-roundtrip and cancellation-flush integration checks ([#472](https://github.com/faucet-hq/faucet-stream/pull/472))

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.0.2...faucet-source-spanner-v1.0.3) - 2026-08-09

### Bug Fixes

- Resolve third-pass audit findings (contract DLQ index, GraphQL cycle guard, redshift null-row, spanner NUMERIC cursor) ([#467](https://github.com/faucet-hq/faucet-stream/pull/467))

### Testing

- *(conformance)* Adopt the new capability checks across all connectors ([#470](https://github.com/faucet-hq/faucet-stream/pull/470))

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-spanner-v1.0.0...faucet-source-spanner-v1.0.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-spanner

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-source-spanner-v1.0.0) - 2026-07-17

### Features

- Google Cloud Spanner source + sink connectors ([#312](https://github.com/faucet-hq/faucet-stream/pull/312))
