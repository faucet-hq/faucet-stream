# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.6.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.6.3...faucet-source-snowflake-v1.6.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- Address batch 4 SQL, warehouse and document connector findings

## [1.6.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.6.2...faucet-source-snowflake-v1.6.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.6.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.6.1...faucet-source-snowflake-v1.6.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.6.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.6.0...faucet-source-snowflake-v1.6.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.5.1...faucet-source-snowflake-v1.6.0) - 2026-10-29

### Bug Fixes

- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

### Miscellaneous

- Upgrade the Rust toolchain to 1.99.1 (MSRV 1.99, async-trait 0.1.92) ([#969](https://github.com/faucet-hq/faucet-stream/pull/969))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.5.0...faucet-source-snowflake-v1.5.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))
- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.4.1...faucet-source-snowflake-v1.5.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.4.0...faucet-source-snowflake-v1.4.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the core engine and CLI runtime findings of the production-readiness audit (#789 group B)

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.3.3...faucet-source-snowflake-v1.4.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Arrow-columnar REST→BigQuery, vectorized transforms, lighter lineage UX ([#672](https://github.com/faucet-hq/faucet-stream/pull/672))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.3.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.3.2...faucet-source-snowflake-v1.3.3) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-snowflake

## [1.3.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.3.1...faucet-source-snowflake-v1.3.2) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-snowflake

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.3.0...faucet-source-snowflake-v1.3.1) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-snowflake

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.2.3...faucet-source-snowflake-v1.3.0) - 2026-08-10

### Features

- *(conformance)* Add discover-roundtrip and cancellation-flush integration checks ([#472](https://github.com/faucet-hq/faucet-stream/pull/472))

## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.2.2...faucet-source-snowflake-v1.2.3) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-snowflake

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.2.0...faucet-source-snowflake-v1.2.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-snowflake

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.1.3...faucet-source-snowflake-v1.2.0) - 2026-07-17

### Features

- Faucet discover (live source introspection) + faucet backfill (resumable historical replay)

### Testing

- *(conformance)* Promote connectors to Tier-1 with the full conformance battery ([#311](https://github.com/faucet-hq/faucet-stream/pull/311))

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.1.2...faucet-source-snowflake-v1.1.3) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-snowflake

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.1.1...faucet-source-snowflake-v1.1.2) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-snowflake

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-snowflake-v1.1.0...faucet-source-snowflake-v1.1.1) - 2026-06-22

### Bug Fixes

- Resolve all Critical & High reliability/data-integrity findings ([#264](https://github.com/faucet-hq/faucet-stream/pull/264)) ([#265](https://github.com/faucet-hq/faucet-stream/pull/265))

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))
