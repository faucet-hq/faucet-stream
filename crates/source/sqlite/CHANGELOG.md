# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.9.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.9.3...faucet-source-sqlite-v1.9.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- Address batch 4 SQL, warehouse and document connector findings

## [1.9.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.9.2...faucet-source-sqlite-v1.9.3) - 2026-12-21

### Bug Fixes

- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

## [1.9.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.9.1...faucet-source-sqlite-v1.9.2) - 2026-11-12

### Bug Fixes

- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.9.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.9.0...faucet-source-sqlite-v1.9.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.9.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.8.0...faucet-source-sqlite-v1.9.0) - 2026-10-29

### Bug Fixes

- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

### Miscellaneous

- Enable database features only in the respective connectors ([#901](https://github.com/faucet-hq/faucet-stream/pull/901))

## [1.8.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.7.1...faucet-source-sqlite-v1.8.0) - 2026-10-15

### Bug Fixes

- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.7.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.7.0...faucet-source-sqlite-v1.7.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the SQL and CDC connector findings of the production-readiness audit (#789 group C)
- Close the core engine and CLI runtime findings of the production-readiness audit (#789 group B)

## [1.7.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.6.1...faucet-source-sqlite-v1.7.0) - 2026-09-29

### Bug Fixes

- Three reliability bugs — overwrite bookmark ordering, kafka headers, source error typing ([#664](https://github.com/faucet-hq/faucet-stream/pull/664))

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.6.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.6.0...faucet-source-sqlite-v1.6.1) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.5.1...faucet-source-sqlite-v1.6.0) - 2026-08-16

### Features

- *(cli)* --json for list/validate, schema --list, connector labels, and validation & test hardening ([#491](https://github.com/faucet-hq/faucet-stream/pull/491))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.5.0...faucet-source-sqlite-v1.5.1) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.4.3...faucet-source-sqlite-v1.5.0) - 2026-08-10

### Features

- *(conformance)* Add discover-roundtrip and cancellation-flush integration checks ([#472](https://github.com/faucet-hq/faucet-stream/pull/472))

## [1.4.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.4.2...faucet-source-sqlite-v1.4.3) - 2026-08-09

### Bug Fixes

- Second-pass audit — wide-integer corruption in the Arrow/SQL shim and SQL binds, backfill DST windows (#460, #461, #462) ([#463](https://github.com/faucet-hq/faucet-stream/pull/463))

### Testing

- *(conformance)* Adopt the new capability checks across all connectors ([#470](https://github.com/faucet-hq/faucet-stream/pull/470))

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.4.0...faucet-source-sqlite-v1.4.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.3.0...faucet-source-sqlite-v1.4.0) - 2026-07-17

### Features

- Connector conformance battery + tiers, FCP spec, sink-bound benchmark, sink config fixes ([#307](https://github.com/faucet-hq/faucet-stream/pull/307))
- Faucet discover (live source introspection) + faucet backfill (resumable historical replay)

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.2.0...faucet-source-sqlite-v1.3.0) - 2026-07-10

### Features

- Singer tap bridge + conformance battery (+ docs precision & Meltano benchmark) ([#289](https://github.com/faucet-hq/faucet-stream/pull/289))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.1.1...faucet-source-sqlite-v1.2.0) - 2026-07-08

### Features

- Extend cluster Mode B sharding to mysql, mssql, sqlite, gcs, and parquet sources ([#271](https://github.com/faucet-hq/faucet-stream/pull/271))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-sqlite-v1.1.0...faucet-source-sqlite-v1.1.1) - 2026-06-22

### Bug Fixes

- Resolve all 20 Medium reliability/data-integrity findings (F20–F39, #264) ([#266](https://github.com/faucet-hq/faucet-stream/pull/266))

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))
- *(readme)* Use `cargo add` for install examples (no pinned versions) ([#240](https://github.com/faucet-hq/faucet-stream/pull/240))
