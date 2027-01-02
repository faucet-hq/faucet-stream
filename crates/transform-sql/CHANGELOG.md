# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.5.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.5.3...faucet-transform-sql-v1.5.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Address batch 2 runtime and state reliability findings

## [1.5.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.5.2...faucet-transform-sql-v1.5.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))

### Documentation

- *(benchmarks)* Refresh verified performance results
- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

## [1.5.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.5.1...faucet-transform-sql-v1.5.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.5.0...faucet-transform-sql-v1.5.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.4.1...faucet-transform-sql-v1.5.0) - 2026-10-29

### Bug Fixes

- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.4.0...faucet-transform-sql-v1.4.1) - 2026-10-22

### Bug Fixes

- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.3.1...faucet-transform-sql-v1.4.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.3.0...faucet-transform-sql-v1.3.1) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.2.0...faucet-transform-sql-v1.3.0) - 2026-09-29

### Bug Fixes

- Replace every message-grep classification with a typed one, and close the core retry gate ([#656](https://github.com/faucet-hq/faucet-stream/pull/656))

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.1.4...faucet-transform-sql-v1.2.0) - 2026-08-23

### Features

- Meltano-migration connector gaps — REST pagination/records, graphql/sql/auth/transform features, overwrite fan-out fix (#547–#558) ([#563](https://github.com/faucet-hq/faucet-stream/pull/563))

## [1.1.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.1.3...faucet-transform-sql-v1.1.4) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.1.2...faucet-transform-sql-v1.1.3) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.1.1...faucet-transform-sql-v1.1.2) - 2026-08-09

### Bug Fixes

- Second-pass audit — wide-integer corruption in the Arrow/SQL shim and SQL binds, backfill DST windows (#460, #461, #462) ([#463](https://github.com/faucet-hq/faucet-stream/pull/463))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.0.4...faucet-transform-sql-v1.1.0) - 2026-07-24

### Documentation

- Architecture-review follow-ups — ADRs, SDK streaming docs, build_pipeline refactor, Arrow benchmark ([#324](https://github.com/faucet-hq/faucet-stream/pull/324)) ([#373](https://github.com/faucet-hq/faucet-stream/pull/373))

### Features

- *(cli)* Config-change preview — `faucet plan --diff` ([#374](https://github.com/faucet-hq/faucet-stream/pull/374)) ([#378](https://github.com/faucet-hq/faucet-stream/pull/378))

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.0.3...faucet-transform-sql-v1.0.4) - 2026-07-17

### Bug Fixes

- Resolve #321 critical/high audit findings (exactly-once, cluster, transform-sql, compression) ([#322](https://github.com/faucet-hq/faucet-stream/pull/322))

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.0.2...faucet-transform-sql-v1.0.3) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.0.1...faucet-transform-sql-v1.0.2) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-transform-sql-v1.0.0...faucet-transform-sql-v1.0.1) - 2026-06-22

### Miscellaneous

- Updated the following local packages: faucet-core
