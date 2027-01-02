# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).

## [1.2.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.2.5...faucet-common-nats-v1.2.6) - 2027-01-02

### Bug Fixes

- Audit #1190 part A — connector and core correctness, serve core, history, automation and dataset triggers ([#1194](https://github.com/faucet-hq/faucet-stream/pull/1194))

### CI & Build

- Bump the cargo group across 2 directories with 64 updates ([#1187](https://github.com/faucet-hq/faucet-stream/pull/1187))

## [1.2.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.2.4...faucet-common-nats-v1.2.5) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))

## [1.2.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.2.3...faucet-common-nats-v1.2.4) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Per-request file checks, connection write fence, redirect headers, connection-string grammar, bounded SFTP listings ([#1060](https://github.com/faucet-hq/faucet-stream/pull/1060))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.2.2...faucet-common-nats-v1.2.3) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.2.1...faucet-common-nats-v1.2.2) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.2.0...faucet-common-nats-v1.2.1) - 2026-10-22

### Bug Fixes

- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.1.1...faucet-common-nats-v1.2.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.1.0...faucet-common-nats-v1.1.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- MEDIUM/LOW security findings from the #789 audit (serve, supply chain, auth, secrets) ([#827](https://github.com/faucet-hq/faucet-stream/pull/827))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.0.5...faucet-common-nats-v1.1.0) - 2026-09-29

### Features

- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.0.4...faucet-common-nats-v1.0.5) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.0.3...faucet-common-nats-v1.0.4) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.0.2...faucet-common-nats-v1.0.3) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-nats-v1.0.1...faucet-common-nats-v1.0.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.0] - 2026-07-28

### Features

- Initial release: shared NATS configuration types for the source and sink
  connectors — `NatsAuth` (secret-safe `Debug`), `NatsConnectionConfig`, and
  the `connect` client builder ([#411](https://github.com/faucet-hq/faucet-stream/issues/411)).
