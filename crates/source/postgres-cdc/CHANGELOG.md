# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.6.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.6.3...faucet-source-postgres-cdc-v1.6.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- CDC, API and messaging connector reliability (#1168 batch 5)
- *(reliability)* Address 82 Batch 1 audit findings

## [1.6.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.6.2...faucet-source-postgres-cdc-v1.6.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.6.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.6.1...faucet-source-postgres-cdc-v1.6.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.6.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.6.0...faucet-source-postgres-cdc-v1.6.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

### Testing

- Kinesis LocalStack tests fail fast ([#999](https://github.com/faucet-hq/faucet-stream/pull/999)), and fixture-heavy unit tests move out of CodeQL's scan ([#1001](https://github.com/faucet-hq/faucet-stream/pull/1001))

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.5.1...faucet-source-postgres-cdc-v1.6.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

### Miscellaneous

- Upgrade the Rust toolchain to 1.99.1 (MSRV 1.99, async-trait 0.1.92) ([#969](https://github.com/faucet-hq/faucet-stream/pull/969))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.5.0...faucet-source-postgres-cdc-v1.5.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))
- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.4.2...faucet-source-postgres-cdc-v1.5.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))
- Per-change mirror replay skip, duckdb 1.10506; agent skills with requires_faucet; Helm values for every serve feature ([#858](https://github.com/faucet-hq/faucet-stream/pull/858))

### Documentation

- Correct cdc_unwrap TOAST marker note and list keys_case `dot` mode ([#848](https://github.com/faucet-hq/faucet-stream/pull/848))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.4.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.4.1...faucet-source-postgres-cdc-v1.4.2) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- MEDIUM/LOW security findings from the #789 audit (serve, supply chain, auth, secrets) ([#827](https://github.com/faucet-hq/faucet-stream/pull/827))
- Close the SQL and CDC connector findings of the production-readiness audit (#789 group C)

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.4.0...faucet-source-postgres-cdc-v1.4.1) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.3.7...faucet-source-postgres-cdc-v1.4.0) - 2026-09-29

### Bug Fixes

- Replace every message-grep classification with a typed one, and close the core retry gate ([#656](https://github.com/faucet-hq/faucet-stream/pull/656))

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Multi-table faucet mirror over a table set, and prebuilt Windows binaries ([#758](https://github.com/faucet-hq/faucet-stream/pull/758))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- *(core)* Run governance on the columnar fast path ([#673](https://github.com/faucet-hq/faucet-stream/pull/673))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

### Testing

- Cover the three pure decisions that were only reachable through I/O ([#659](https://github.com/faucet-hq/faucet-stream/pull/659))

## [1.3.7](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.3.6...faucet-source-postgres-cdc-v1.3.7) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.3.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.3.5...faucet-source-postgres-cdc-v1.3.6) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.3.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.3.4...faucet-source-postgres-cdc-v1.3.5) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.3.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.3.3...faucet-source-postgres-cdc-v1.3.4) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.3.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.3.1...faucet-source-postgres-cdc-v1.3.2) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.3.0...faucet-source-postgres-cdc-v1.3.1) - 2026-07-17

### Bug Fixes

- Resolve #321 medium/low audit findings (quality/contract equality, CDC, pagination, serve, observability) ([#323](https://github.com/faucet-hq/faucet-stream/pull/323))

### Testing

- *(conformance)* Promote connectors to Tier-1 with the full conformance battery ([#311](https://github.com/faucet-hq/faucet-stream/pull/311))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.2.1...faucet-source-postgres-cdc-v1.3.0) - 2026-07-10

### Features

- Singer tap bridge + conformance battery (+ docs precision & Meltano benchmark) ([#289](https://github.com/faucet-hq/faucet-stream/pull/289))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.2.0...faucet-source-postgres-cdc-v1.2.1) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-postgres-cdc-v1.1.0...faucet-source-postgres-cdc-v1.2.0) - 2026-06-22

### Bug Fixes

- Resolve all Critical & High reliability/data-integrity findings ([#264](https://github.com/faucet-hq/faucet-stream/pull/264)) ([#265](https://github.com/faucet-hq/faucet-stream/pull/265))

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))

### Features

- Consistent snapshot → CDC replication handoff — faucet replicate ([#189](https://github.com/faucet-hq/faucet-stream/pull/189))
