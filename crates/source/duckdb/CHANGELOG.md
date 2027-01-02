# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.4.3...faucet-source-duckdb-v1.5.0) - 2027-01-02

### Bug Fixes

- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- Address batch 4 SQL, warehouse and document connector findings

### Features

- *(sql)* Opt-in columnar (Arrow) reads for SQL sources, shipped where measured faster ([#1193](https://github.com/faucet-hq/faucet-stream/pull/1193))

## [1.4.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.4.2...faucet-source-duckdb-v1.4.3) - 2026-12-21

### Bug Fixes

- Iceberg vended credentials, single-precision cursors, DST schedules and tzdata 2026f, plus the #1100/#1093 follow-ups ([#1121](https://github.com/faucet-hq/faucet-stream/pull/1121))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

## [1.4.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.4.1...faucet-source-duckdb-v1.4.2) - 2026-11-12

### Bug Fixes

- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.4.0...faucet-source-duckdb-v1.4.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.3.1...faucet-source-duckdb-v1.4.0) - 2026-10-29

### Bug Fixes

- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- Typed warehouse tables, sealed cluster secret params, execution pools, run label filter, Iceberg REST + Kafka codec fixes ([#966](https://github.com/faucet-hq/faucet-stream/pull/966))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.3.0...faucet-source-duckdb-v1.3.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.2.1...faucet-source-duckdb-v1.3.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))
- Per-change mirror replay skip, duckdb 1.10506; agent skills with requires_faucet; Helm values for every serve feature ([#858](https://github.com/faucet-hq/faucet-stream/pull/858))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.2.0...faucet-source-duckdb-v1.2.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the SQL and CDC connector findings of the production-readiness audit (#789 group C)
- Close the core engine and CLI runtime findings of the production-readiness audit (#789 group B)

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.1.1...faucet-source-duckdb-v1.2.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.1.0...faucet-source-duckdb-v1.1.1) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.0.3...faucet-source-duckdb-v1.1.0) - 2026-08-16

### Features

- *(sources)* Fail-fast config validation for csv/duckdb/elasticsearch/gcs/graphql ([#489](https://github.com/faucet-hq/faucet-stream/pull/489))

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.0.2...faucet-source-duckdb-v1.0.3) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-duckdb-v1.0.1...faucet-source-duckdb-v1.0.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.0] - 2026-07-28

### Features

- Initial release: DuckDB query source — opens a DuckDB file or in-memory
  database, runs a configured SQL query, and streams rows as JSON with
  bounded memory. Conformance battery wired ([#413](https://github.com/faucet-hq/faucet-stream/issues/413)).
