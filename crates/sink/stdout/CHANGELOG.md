# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.6.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.6.2...faucet-sink-stdout-v1.6.3) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- CDC, API and messaging connector reliability (#1168 batch 5)
- Address batch 2 runtime and state reliability findings

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

## [1.6.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.6.1...faucet-sink-stdout-v1.6.2) - 2026-11-12

### Bug Fixes

- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.6.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.6.0...faucet-sink-stdout-v1.6.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.5.0...faucet-sink-stdout-v1.6.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.4.0...faucet-sink-stdout-v1.5.0) - 2026-10-15

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.3.1...faucet-sink-stdout-v1.4.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.3.0...faucet-sink-stdout-v1.3.1) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.2.3...faucet-sink-stdout-v1.3.0) - 2026-08-16

### Features

- *(cli)* --json for list/validate, schema --list, connector labels, and validation & test hardening ([#491](https://github.com/faucet-hq/faucet-stream/pull/491))

## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.2.2...faucet-sink-stdout-v1.2.3) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.2.1...faucet-sink-stdout-v1.2.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.1.5...faucet-sink-stdout-v1.2.0) - 2026-07-31

### Bug Fixes

- Keep transform additions a minor release — pin touched crates to 1.x

### Features

- *(transforms)* [**breaking**] Hash / json_parse / coalesce / split / join, value_case title+capitalize, keys_case dot, stdout csv (#403–#409) — faucet-core 2.0.0 ([#418](https://github.com/faucet-hq/faucet-stream/pull/418))

## [1.1.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.1.4...faucet-sink-stdout-v1.1.5) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.1.3...faucet-sink-stdout-v1.1.4) - 2026-07-17

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.1.2...faucet-sink-stdout-v1.1.3) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.1.1...faucet-sink-stdout-v1.1.2) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-stdout-v1.1.0...faucet-sink-stdout-v1.1.1) - 2026-06-22

### Miscellaneous

- Updated the following local packages: faucet-core
