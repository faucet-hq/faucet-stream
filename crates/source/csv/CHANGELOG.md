# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.7.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.7.3...faucet-source-csv-v1.7.4) - 2027-01-02

### Bug Fixes

- Address batch 2 runtime and state reliability findings
- *(reliability)* Address 82 Batch 1 audit findings

## [1.7.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.7.2...faucet-source-csv-v1.7.3) - 2026-12-21

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.7.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.7.1...faucet-source-csv-v1.7.2) - 2026-11-12

### Bug Fixes

- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.7.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.7.0...faucet-source-csv-v1.7.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.7.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.6.0...faucet-source-csv-v1.7.0) - 2026-10-29

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.5.1...faucet-source-csv-v1.6.0) - 2026-10-15

### Features

- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.5.0...faucet-source-csv-v1.5.1) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.4.1...faucet-source-csv-v1.5.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- REST/GraphQL source gaps, silent-data-loss fixes and Google service-account auth ([#760](https://github.com/faucet-hq/faucet-stream/pull/760))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.4.0...faucet-source-csv-v1.4.1) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.3.4...faucet-source-csv-v1.4.0) - 2026-08-16

### Features

- *(cli)* --json for list/validate, schema --list, connector labels, and validation & test hardening ([#491](https://github.com/faucet-hq/faucet-stream/pull/491))
- *(sources)* Fail-fast config validation for csv/duckdb/elasticsearch/gcs/graphql ([#489](https://github.com/faucet-hq/faucet-stream/pull/489))

## [1.3.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.3.3...faucet-source-csv-v1.3.4) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.3.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.3.2...faucet-source-csv-v1.3.3) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.3.0...faucet-source-csv-v1.3.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.2.0...faucet-source-csv-v1.3.0) - 2026-07-17

### Features

- Connector conformance battery + tiers, FCP spec, sink-bound benchmark, sink config fixes ([#307](https://github.com/faucet-hq/faucet-stream/pull/307))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.1.2...faucet-source-csv-v1.2.0) - 2026-07-10

### Features

- Singer tap bridge + conformance battery (+ docs precision & Meltano benchmark) ([#289](https://github.com/faucet-hq/faucet-stream/pull/289))

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.1.1...faucet-source-csv-v1.1.2) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-csv-v1.1.0...faucet-source-csv-v1.1.1) - 2026-06-22

### Bug Fixes

- Resolve all 20 Medium reliability/data-integrity findings (F20–F39, #264) ([#266](https://github.com/faucet-hq/faucet-stream/pull/266))
- Resolve all Critical & High reliability/data-integrity findings ([#264](https://github.com/faucet-hq/faucet-stream/pull/264)) ([#265](https://github.com/faucet-hq/faucet-stream/pull/265))

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))
- *(readme)* Use `cargo add` for install examples (no pinned versions) ([#240](https://github.com/faucet-hq/faucet-stream/pull/240))
