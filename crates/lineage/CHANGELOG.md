# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [2.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.5.0...faucet-lineage-v2.5.1) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Audit #1190 part A — connector and core correctness, serve core, history, automation and dataset triggers ([#1194](https://github.com/faucet-hq/faucet-stream/pull/1194))
- Observability, operator tooling and distribution reliability (#1168 batch 6)

## [2.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.4.2...faucet-lineage-v2.5.0) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Iceberg vended credentials, single-precision cursors, DST schedules and tzdata 2026f, plus the #1100/#1093 follow-ups ([#1121](https://github.com/faucet-hq/faucet-stream/pull/1121))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Features

- *(postgres)* Support opt-in scalar Arrow reads to Parquet

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [2.4.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.4.1...faucet-lineage-v2.4.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [2.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.4.0...faucet-lineage-v2.4.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [2.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.3.1...faucet-lineage-v2.4.0) - 2026-10-29

### Bug Fixes

- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [2.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.3.0...faucet-lineage-v2.3.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))

## [2.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.2.1...faucet-lineage-v2.3.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Per-change mirror replay skip, duckdb 1.10506; agent skills with requires_faucet; Helm values for every serve feature ([#858](https://github.com/faucet-hq/faucet-stream/pull/858))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [2.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.2.0...faucet-lineage-v2.2.1) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- MEDIUM/LOW security findings from the #789 audit (serve, supply chain, auth, secrets) ([#827](https://github.com/faucet-hq/faucet-stream/pull/827))
- Close the API source, file and messaging findings of the production-readiness audit (#789 group D)

## [2.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.1.0...faucet-lineage-v2.2.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- REST/GraphQL source gaps, silent-data-loss fixes and Google service-account auth ([#760](https://github.com/faucet-hq/faucet-stream/pull/760))
- Multi-table faucet mirror over a table set, and prebuilt Windows binaries ([#758](https://github.com/faucet-hq/faucet-stream/pull/758))
- Local file source and sink, Avro/ORC formats, Singer target bridge, source throttling metrics and template row selection ([#745](https://github.com/faucet-hq/faucet-stream/pull/745))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))
- Generic REST discovery, partitioned typed OData, byte-passthrough loads + BigQuery/serve upgrades ([#650](https://github.com/faucet-hq/faucet-stream/pull/650))
- *(serve)* Retention GC for local sink outputs + Datasets-page cleanup controls ([#596](https://github.com/faucet-hq/faucet-stream/pull/596))

## [2.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.0.2...faucet-lineage-v2.1.0) - 2026-08-23

### Features

- *(sinks)* Add write_mode: overwrite (full-refresh) across data-storage sinks ([#493](https://github.com/faucet-hq/faucet-stream/pull/493))

## [2.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.0.1...faucet-lineage-v2.0.2) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [2.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v2.0.0...faucet-lineage-v2.0.1) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [2.0.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v1.2.3...faucet-lineage-v2.0.0) - 2026-08-09

### Features

- *(topology)* Exactly-once delivery + per-node SLA/notify/lineage/catalog ([#464](https://github.com/faucet-hq/faucet-stream/pull/464))

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v1.2.1...faucet-lineage-v1.2.2) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v1.2.0...faucet-lineage-v1.2.1) - 2026-07-17

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v1.1.0...faucet-lineage-v1.2.0) - 2026-07-10

### Features

- Typed delivery guarantees, effectively-once coverage expansion, and prebuilt binary distribution ([#294](https://github.com/faucet-hq/faucet-stream/pull/294))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v1.0.1...faucet-lineage-v1.1.0) - 2026-07-08

### Features

- Persistent Data Movement Catalog — datasets, schema timelines & lineage graph ([#286](https://github.com/faucet-hq/faucet-stream/pull/286))

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-lineage-v1.0.0...faucet-lineage-v1.0.1) - 2026-06-22

### Bug Fixes

- Resolve all 18 Low reliability/data-integrity findings (F40–F57, #264) ([#267](https://github.com/faucet-hq/faucet-stream/pull/267))

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))
