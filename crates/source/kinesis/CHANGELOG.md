# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.3.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.3.3...faucet-source-kinesis-v1.3.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- CDC, API and messaging connector reliability (#1168 batch 5)
- *(reliability)* Address 82 Batch 1 audit findings

## [1.3.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.3.2...faucet-source-kinesis-v1.3.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

## [1.3.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.3.1...faucet-source-kinesis-v1.3.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.3.0...faucet-source-kinesis-v1.3.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

### Testing

- Kinesis LocalStack tests fail fast ([#999](https://github.com/faucet-hq/faucet-stream/pull/999)), and fixture-heavy unit tests move out of CodeQL's scan ([#1001](https://github.com/faucet-hq/faucet-stream/pull/1001))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.2.1...faucet-source-kinesis-v1.3.0) - 2026-10-29

### Bug Fixes

- Template param path checks, run-request depends_on, YAML on yaml_serde, DuckDB writers, OpenTelemetry 0.33, MSSQL on tiberius 0.13 ([#993](https://github.com/faucet-hq/faucet-stream/pull/993))
- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.2.0...faucet-source-kinesis-v1.2.1) - 2026-10-22

### Bug Fixes

- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.1.2...faucet-source-kinesis-v1.2.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.1.1...faucet-source-kinesis-v1.1.2) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the API source, file and messaging findings of the production-readiness audit (#789 group D)

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.1.0...faucet-source-kinesis-v1.1.1) - 2026-10-05

### Bug Fixes

- Build under a fresh dependency resolution ([#802](https://github.com/faucet-hq/faucet-stream/pull/802))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.0.6...faucet-source-kinesis-v1.1.0) - 2026-09-29

### Bug Fixes

- Replace every message-grep classification with a typed one, and close the core retry gate ([#656](https://github.com/faucet-hq/faucet-stream/pull/656))

### Features

- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.0.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.0.5...faucet-source-kinesis-v1.0.6) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-kinesis

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.0.4...faucet-source-kinesis-v1.0.5) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-kinesis

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.0.3...faucet-source-kinesis-v1.0.4) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-kinesis

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.0.2...faucet-source-kinesis-v1.0.3) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-kinesis

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-kinesis-v1.0.0...faucet-source-kinesis-v1.0.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-kinesis

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-source-kinesis-v1.0.0) - 2026-07-17

### Bug Fixes

- Resolve #321 critical/high audit findings (exactly-once, cluster, transform-sql, compression) ([#322](https://github.com/faucet-hq/faucet-stream/pull/322))

### Features

- AWS Kinesis source + sink connectors and shipped Grafana dashboards / Prometheus alerts

### Testing

- *(conformance)* Promote connectors to Tier-1 with the full conformance battery ([#311](https://github.com/faucet-hq/faucet-stream/pull/311))
