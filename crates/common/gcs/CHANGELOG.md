# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.3.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.3.2...faucet-common-gcs-v1.3.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Read JSON floats with correct rounding, plus the design-first follow-ups of the performance pass ([#1107](https://github.com/faucet-hq/faucet-stream/pull/1107))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

## [1.3.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.3.1...faucet-common-gcs-v1.3.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.3.0...faucet-common-gcs-v1.3.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.2.1...faucet-common-gcs-v1.3.0) - 2026-10-29

### Bug Fixes

- *(deps)* Zip 9.0.5, OSV config for the fuzz lockfile, MSRV badge, SPDX-named license file ([#992](https://github.com/faucet-hq/faucet-stream/pull/992))
- Fresh-resolve pin, last #930 finding, dependency cleanup, YAML module, template for_each and pair bootstrap ([#954](https://github.com/faucet-hq/faucet-stream/pull/954))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.2.0...faucet-common-gcs-v1.2.1) - 2026-10-22

### Bug Fixes

- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.1.2...faucet-common-gcs-v1.2.0) - 2026-10-15

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.1.1...faucet-common-gcs-v1.1.2) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW security findings from the #789 audit (serve, supply chain, auth, secrets) ([#827](https://github.com/faucet-hq/faucet-stream/pull/827))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.1.0...faucet-common-gcs-v1.1.1) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.0.11...faucet-common-gcs-v1.1.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- RabbitMQ connector pair, GCS emulator suites in CI, integration-coverage gate, sectioned trigger form ([#699](https://github.com/faucet-hq/faucet-stream/pull/699))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.0.11](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.0.10...faucet-common-gcs-v1.0.11) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.10](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.0.9...faucet-common-gcs-v1.0.10) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.9](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.0.8...faucet-common-gcs-v1.0.9) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.8](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.0.7...faucet-common-gcs-v1.0.8) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.0.5...faucet-common-gcs-v1.0.6) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.0.4...faucet-common-gcs-v1.0.5) - 2026-07-17

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.0.3...faucet-common-gcs-v1.0.4) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.0.2...faucet-common-gcs-v1.0.3) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-gcs-v1.0.1...faucet-common-gcs-v1.0.2) - 2026-06-22

### Bug Fixes

- Resolve all 18 Low reliability/data-integrity findings (F40–F57, #264) ([#267](https://github.com/faucet-hq/faucet-stream/pull/267))

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))
