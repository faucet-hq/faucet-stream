# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.6.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.6.3...faucet-sink-gcs-v1.6.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Address batch 4 SQL, warehouse and document connector findings
- *(reliability)* Address 82 Batch 1 audit findings

## [1.6.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.6.2...faucet-sink-gcs-v1.6.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Read JSON floats with correct rounding, plus the design-first follow-ups of the performance pass ([#1107](https://github.com/faucet-hq/faucet-stream/pull/1107))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

## [1.6.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.6.1...faucet-sink-gcs-v1.6.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.6.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.6.0...faucet-sink-gcs-v1.6.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.5.1...faucet-sink-gcs-v1.6.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Fresh-resolve pin, last #930 finding, dependency cleanup, YAML module, template for_each and pair bootstrap ([#954](https://github.com/faucet-hq/faucet-stream/pull/954))
- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.5.0...faucet-sink-gcs-v1.5.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))
- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.4.2...faucet-sink-gcs-v1.5.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.4.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.4.1...faucet-sink-gcs-v1.4.2) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the API source, file and messaging findings of the production-readiness audit (#789 group D)

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.4.0...faucet-sink-gcs-v1.4.1) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))
- *(release)* Move cross-connector tests into an unpublished crate so connectors never depend on each other ([#785](https://github.com/faucet-hq/faucet-stream/pull/785))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.3.1...faucet-sink-gcs-v1.4.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Local file source and sink, Avro/ORC formats, Singer target bridge, source throttling metrics and template row selection ([#745](https://github.com/faucet-hq/faucet-stream/pull/745))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- Change requests (plan → approve → run), run budgets, and cost & usage accounting ([#730](https://github.com/faucet-hq/faucet-stream/pull/730))
- Data-flow policies (`policy:` / `--policy`) and change impact analysis (`plan --impact`)
- RabbitMQ connector pair, GCS emulator suites in CI, integration-coverage gate, sectioned trigger form ([#699](https://github.com/faucet-hq/faucet-stream/pull/699))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.3.0...faucet-sink-gcs-v1.3.1) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-gcs, faucet-source-gcs

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.2.4...faucet-sink-gcs-v1.3.0) - 2026-08-16

### Features

- *(cli)* --json for list/validate, schema --list, connector labels, and validation & test hardening ([#491](https://github.com/faucet-hq/faucet-stream/pull/491))

## [1.2.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.2.3...faucet-sink-gcs-v1.2.4) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-gcs, faucet-source-gcs

## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.2.2...faucet-sink-gcs-v1.2.3) - 2026-08-10

### Miscellaneous

- Updated the following local packages: faucet-source-gcs

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.2.1...faucet-sink-gcs-v1.2.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-gcs, faucet-source-gcs

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.1.4...faucet-sink-gcs-v1.2.0) - 2026-07-24

### Features

- Arrow columnar path for S3, GCS, and Databricks — RFC 0002 Phase 4 ([#375](https://github.com/faucet-hq/faucet-stream/pull/375)) ([#382](https://github.com/faucet-hq/faucet-stream/pull/382))

## [1.1.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.1.3...faucet-sink-gcs-v1.1.4) - 2026-07-17

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-source-gcs, faucet-common-gcs

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.1.2...faucet-sink-gcs-v1.1.3) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-gcs, faucet-source-gcs

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.1.1...faucet-sink-gcs-v1.1.2) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-source-gcs, faucet-common-gcs

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-gcs-v1.1.0...faucet-sink-gcs-v1.1.1) - 2026-06-22

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-gcs, faucet-source-gcs
