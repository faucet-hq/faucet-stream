# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.5.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.5.3...faucet-source-mongodb-cdc-v1.5.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- CDC, API and messaging connector reliability (#1168 batch 5)
- *(reliability)* Address 82 Batch 1 audit findings

## [1.5.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.5.2...faucet-source-mongodb-cdc-v1.5.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.5.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.5.1...faucet-source-mongodb-cdc-v1.5.2) - 2026-11-12

### Bug Fixes

- *(core)* Compare hosts in connection strings the way their clients read them ([#1065](https://github.com/faucet-hq/faucet-stream/pull/1065))
- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.5.0...faucet-source-mongodb-cdc-v1.5.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.4.0...faucet-source-mongodb-cdc-v1.5.0) - 2026-10-29

### Bug Fixes

- *(deps)* Zip 9.0.5, OSV config for the fuzz lockfile, MSRV badge, SPDX-named license file ([#992](https://github.com/faucet-hq/faucet-stream/pull/992))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.3.1...faucet-source-mongodb-cdc-v1.4.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Per-change mirror replay skip, duckdb 1.10506; agent skills with requires_faucet; Helm values for every serve feature ([#858](https://github.com/faucet-hq/faucet-stream/pull/858))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.3.0...faucet-source-mongodb-cdc-v1.3.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the SQL and CDC connector findings of the production-readiness audit (#789 group C)
- Close the core engine and CLI runtime findings of the production-readiness audit (#789 group B)

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.2.7...faucet-source-mongodb-cdc-v1.3.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Multi-table faucet mirror over a table set, and prebuilt Windows binaries ([#758](https://github.com/faucet-hq/faucet-stream/pull/758))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.2.7](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.2.6...faucet-source-mongodb-cdc-v1.2.7) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.2.5...faucet-source-mongodb-cdc-v1.2.6) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.2.4...faucet-source-mongodb-cdc-v1.2.5) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.2.3...faucet-source-mongodb-cdc-v1.2.4) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.2.1...faucet-source-mongodb-cdc-v1.2.2) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.2.0...faucet-source-mongodb-cdc-v1.2.1) - 2026-07-17

### Bug Fixes

- Resolve #321 medium/low audit findings (quality/contract equality, CDC, pagination, serve, observability) ([#323](https://github.com/faucet-hq/faucet-stream/pull/323))

### Testing

- *(conformance)* Promote connectors to Tier-1 with the full conformance battery ([#311](https://github.com/faucet-hq/faucet-stream/pull/311))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.1.1...faucet-source-mongodb-cdc-v1.2.0) - 2026-07-10

### Features

- Singer tap bridge + conformance battery (+ docs precision & Meltano benchmark) ([#289](https://github.com/faucet-hq/faucet-stream/pull/289))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.1.0...faucet-source-mongodb-cdc-v1.1.1) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-mongodb-cdc-v1.0.0...faucet-source-mongodb-cdc-v1.1.0) - 2026-06-22

### Bug Fixes

- Resolve all 20 Medium reliability/data-integrity findings (F20–F39, #264) ([#266](https://github.com/faucet-hq/faucet-stream/pull/266))

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))

### Features

- Consistent snapshot → CDC replication handoff — faucet replicate ([#189](https://github.com/faucet-hq/faucet-stream/pull/189))
