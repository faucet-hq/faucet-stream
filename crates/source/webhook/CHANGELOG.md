# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.5.0...faucet-source-webhook-v1.5.1) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- CDC, API and messaging connector reliability (#1168 batch 5)

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.4.2...faucet-source-webhook-v1.5.0) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- *(webhook)* Review follow-ups — declared consumes_destructively capability, per-run paths, page cap ([#1081](https://github.com/faucet-hq/faucet-stream/pull/1081))
- Webhook answers after commit, numeric schedule versions, self-closing advisory issue, coverage cache budget ([#1074](https://github.com/faucet-hq/faucet-stream/pull/1074))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Features

- Feeds, durable push ingestion for faucet serve ([#1085](https://github.com/faucet-hq/faucet-stream/pull/1085))

## [1.4.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.4.1...faucet-source-webhook-v1.4.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.4.0...faucet-source-webhook-v1.4.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

### Testing

- Kinesis LocalStack tests fail fast ([#999](https://github.com/faucet-hq/faucet-stream/pull/999)), and fixture-heavy unit tests move out of CodeQL's scan ([#1001](https://github.com/faucet-hq/faucet-stream/pull/1001))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.3.0...faucet-source-webhook-v1.4.0) - 2026-10-29

### Bug Fixes

- Fresh-resolve pin, last #930 finding, dependency cleanup, YAML module, template for_each and pair bootstrap ([#954](https://github.com/faucet-hq/faucet-stream/pull/954))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.2.1...faucet-source-webhook-v1.3.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.2.0...faucet-source-webhook-v1.2.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.1.10...faucet-source-webhook-v1.2.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.1.10](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.1.9...faucet-source-webhook-v1.1.10) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.9](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.1.8...faucet-source-webhook-v1.1.9) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.8](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.1.7...faucet-source-webhook-v1.1.8) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.7](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.1.6...faucet-source-webhook-v1.1.7) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.1.4...faucet-source-webhook-v1.1.5) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.1.3...faucet-source-webhook-v1.1.4) - 2026-07-17

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.1.2...faucet-source-webhook-v1.1.3) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.1.1...faucet-source-webhook-v1.1.2) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-webhook-v1.1.0...faucet-source-webhook-v1.1.1) - 2026-06-22

### Miscellaneous

- Updated the following local packages: faucet-core
