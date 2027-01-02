# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.7.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.7.3...faucet-source-elasticsearch-v1.7.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Address batch 4 SQL, warehouse and document connector findings

## [1.7.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.7.2...faucet-source-elasticsearch-v1.7.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.7.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.7.1...faucet-source-elasticsearch-v1.7.2) - 2026-11-12

### Bug Fixes

- *(serve)* Per-request file checks, connection write fence, redirect headers, connection-string grammar, bounded SFTP listings ([#1060](https://github.com/faucet-hq/faucet-stream/pull/1060))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.7.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.7.0...faucet-source-elasticsearch-v1.7.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.7.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.6.1...faucet-source-elasticsearch-v1.7.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Fresh-resolve pin, last #930 finding, dependency cleanup, YAML module, template for_each and pair bootstrap ([#954](https://github.com/faucet-hq/faucet-stream/pull/954))
- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.6.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.6.0...faucet-source-elasticsearch-v1.6.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.5.1...faucet-source-elasticsearch-v1.6.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.5.0...faucet-source-elasticsearch-v1.5.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.4.1...faucet-source-elasticsearch-v1.5.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.4.0...faucet-source-elasticsearch-v1.4.1) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-elasticsearch

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.3.1...faucet-source-elasticsearch-v1.4.0) - 2026-08-16

### Features

- *(cli)* --json for list/validate, schema --list, connector labels, and validation & test hardening ([#491](https://github.com/faucet-hq/faucet-stream/pull/491))
- *(sources)* Fail-fast config validation for csv/duckdb/elasticsearch/gcs/graphql ([#489](https://github.com/faucet-hq/faucet-stream/pull/489))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.3.0...faucet-source-elasticsearch-v1.3.1) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-elasticsearch

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.2.3...faucet-source-elasticsearch-v1.3.0) - 2026-08-10

### Features

- *(conformance)* Add discover-roundtrip and cancellation-flush integration checks ([#472](https://github.com/faucet-hq/faucet-stream/pull/472))

## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.2.2...faucet-source-elasticsearch-v1.2.3) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-elasticsearch

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.2.0...faucet-source-elasticsearch-v1.2.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-elasticsearch

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.1.3...faucet-source-elasticsearch-v1.2.0) - 2026-07-17

### Features

- Faucet discover (live source introspection) + faucet backfill (resumable historical replay)

### Testing

- *(conformance)* Promote connectors to Tier-1 with the full conformance battery ([#311](https://github.com/faucet-hq/faucet-stream/pull/311))

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.1.2...faucet-source-elasticsearch-v1.1.3) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-elasticsearch

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.1.1...faucet-source-elasticsearch-v1.1.2) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-elasticsearch

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-elasticsearch-v1.1.0...faucet-source-elasticsearch-v1.1.1) - 2026-06-22

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-elasticsearch
