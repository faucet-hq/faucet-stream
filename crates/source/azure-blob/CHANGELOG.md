# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.2.7](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.2.6...faucet-source-azure-blob-v1.2.7) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Audit #1190 part A — connector and core correctness, serve core, history, automation and dataset triggers ([#1194](https://github.com/faucet-hq/faucet-stream/pull/1194))
- *(reliability)* Address 82 Batch 1 audit findings

## [1.2.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.2.5...faucet-source-azure-blob-v1.2.6) - 2026-12-21

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.2.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.2.4...faucet-source-azure-blob-v1.2.5) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Per-request file checks, connection write fence, redirect headers, connection-string grammar, bounded SFTP listings ([#1060](https://github.com/faucet-hq/faucet-stream/pull/1060))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.2.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.2.3...faucet-source-azure-blob-v1.2.4) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.2.2...faucet-source-azure-blob-v1.2.3) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.2.1...faucet-source-azure-blob-v1.2.2) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.2.0...faucet-source-azure-blob-v1.2.1) - 2026-10-17

### Bug Fixes

- *(serve)* Deployment and chaos-test follow-ups — readiness, migration race, schedule catch-up, chart upgrades, console, arm64 images, dependency fixes ([#917](https://github.com/faucet-hq/faucet-stream/pull/917))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.1.2...faucet-source-azure-blob-v1.2.0) - 2026-10-15

### Bug Fixes

- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.1.1...faucet-source-azure-blob-v1.1.2) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the API source, file and messaging findings of the production-readiness audit (#789 group D)

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.1.0...faucet-source-azure-blob-v1.1.1) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.0.5...faucet-source-azure-blob-v1.1.0) - 2026-09-29

### Bug Fixes

- Three inert config knobs — connector config validation, delta target_file_size, object-store concurrency ([#665](https://github.com/faucet-hq/faucet-stream/pull/665))
- Replace every message-grep classification with a typed one, and close the core retry gate ([#656](https://github.com/faucet-hq/faucet-stream/pull/656))

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Local file source and sink, Avro/ORC formats, Singer target bridge, source throttling metrics and template row selection ([#745](https://github.com/faucet-hq/faucet-stream/pull/745))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.0.4...faucet-source-azure-blob-v1.0.5) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-azure

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.0.3...faucet-source-azure-blob-v1.0.4) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-azure

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.0.2...faucet-source-azure-blob-v1.0.3) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-azure

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-azure-blob-v1.0.1...faucet-source-azure-blob-v1.0.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-azure

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-source-azure-blob-v1.0.0) - 2026-07-24

### Features

- *(connectors)* Redshift, Pub/Sub, ClickHouse, Azure Blob, and SQL Server CDC ([#362](https://github.com/faucet-hq/faucet-stream/pull/362))
