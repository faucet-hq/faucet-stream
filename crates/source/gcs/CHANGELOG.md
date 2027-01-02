# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.9.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.9.3...faucet-source-gcs-v1.9.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- *(reliability)* Address 82 Batch 1 audit findings

## [1.9.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.9.2...faucet-source-gcs-v1.9.3) - 2026-12-21

### Bug Fixes

- Read JSON floats with correct rounding, plus the design-first follow-ups of the performance pass ([#1107](https://github.com/faucet-hq/faucet-stream/pull/1107))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.9.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.9.1...faucet-source-gcs-v1.9.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.9.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.9.0...faucet-source-gcs-v1.9.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.9.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.8.1...faucet-source-gcs-v1.9.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Fresh-resolve pin, last #930 finding, dependency cleanup, YAML module, template for_each and pair bootstrap ([#954](https://github.com/faucet-hq/faucet-stream/pull/954))
- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.8.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.8.0...faucet-source-gcs-v1.8.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))
- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.8.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.7.3...faucet-source-gcs-v1.8.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.7.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.7.2...faucet-source-gcs-v1.7.3) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the API source, file and messaging findings of the production-readiness audit (#789 group D)

## [1.7.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.7.1...faucet-source-gcs-v1.7.2) - 2026-10-05

### Bug Fixes

- Build under a fresh dependency resolution ([#802](https://github.com/faucet-hq/faucet-stream/pull/802))

## [1.7.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.7.0...faucet-source-gcs-v1.7.1) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))

## [1.7.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.6.1...faucet-source-gcs-v1.7.0) - 2026-09-29

### Bug Fixes

- Three inert config knobs — connector config validation, delta target_file_size, object-store concurrency ([#665](https://github.com/faucet-hq/faucet-stream/pull/665))
- Replace every message-grep classification with a typed one, and close the core retry gate ([#656](https://github.com/faucet-hq/faucet-stream/pull/656))

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Local file source and sink, Avro/ORC formats, Singer target bridge, source throttling metrics and template row selection ([#745](https://github.com/faucet-hq/faucet-stream/pull/745))
- Change requests (plan → approve → run), run budgets, and cost & usage accounting ([#730](https://github.com/faucet-hq/faucet-stream/pull/730))
- Data-flow policies (`policy:` / `--policy`) and change impact analysis (`plan --impact`)
- RabbitMQ connector pair, GCS emulator suites in CI, integration-coverage gate, sectioned trigger form ([#699](https://github.com/faucet-hq/faucet-stream/pull/699))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.6.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.6.0...faucet-source-gcs-v1.6.1) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-gcs

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.5.1...faucet-source-gcs-v1.6.0) - 2026-08-16

### Features

- *(sources)* Fail-fast config validation for csv/duckdb/elasticsearch/gcs/graphql ([#489](https://github.com/faucet-hq/faucet-stream/pull/489))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.5.0...faucet-source-gcs-v1.5.1) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-gcs

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.4.2...faucet-source-gcs-v1.5.0) - 2026-08-10

### Features

- *(conformance)* Add discover-roundtrip and cancellation-flush integration checks ([#472](https://github.com/faucet-hq/faucet-stream/pull/472))

## [1.4.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.4.1...faucet-source-gcs-v1.4.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-gcs

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.3.0...faucet-source-gcs-v1.4.0) - 2026-07-24

### Features

- Arrow columnar path for S3, GCS, and Databricks — RFC 0002 Phase 4 ([#375](https://github.com/faucet-hq/faucet-stream/pull/375)) ([#382](https://github.com/faucet-hq/faucet-stream/pull/382))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.2.1...faucet-source-gcs-v1.3.0) - 2026-07-17

### Features

- Faucet discover (live source introspection) + faucet backfill (resumable historical replay)

### Testing

- *(conformance)* Promote connectors to Tier-1 with the full conformance battery ([#311](https://github.com/faucet-hq/faucet-stream/pull/311))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.2.0...faucet-source-gcs-v1.2.1) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-gcs

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.1.1...faucet-source-gcs-v1.2.0) - 2026-07-08

### Features

- Extend cluster Mode B sharding to mysql, mssql, sqlite, gcs, and parquet sources ([#271](https://github.com/faucet-hq/faucet-stream/pull/271))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-gcs-v1.1.0...faucet-source-gcs-v1.1.1) - 2026-06-22

### Bug Fixes

- *(s3,gcs)* Verify object read integrity — length + opt-in checksum ([#161](https://github.com/faucet-hq/faucet-stream/pull/161)) ([#257](https://github.com/faucet-hq/faucet-stream/pull/257))

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))
