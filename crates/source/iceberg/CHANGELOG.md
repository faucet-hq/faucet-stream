# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.2.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-iceberg-v1.2.3...faucet-source-iceberg-v1.2.4) - 2027-01-02

### Bug Fixes

- Address batch 4 SQL, warehouse and document connector findings
- *(reliability)* Address 82 Batch 1 audit findings

## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-iceberg-v1.2.2...faucet-source-iceberg-v1.2.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Iceberg reads that outlive vended credentials, v3 deletion vectors, ORC writer zones and damaged history timestamps ([#1128](https://github.com/faucet-hq/faucet-stream/pull/1128))
- Iceberg vended credentials, single-precision cursors, DST schedules and tzdata 2026f, plus the #1100/#1093 follow-ups ([#1121](https://github.com/faucet-hq/faucet-stream/pull/1121))
- *(deps)* Upgrade Iceberg to 0.11, bound CI installs and job times, add a feed demo to try-local ([#1090](https://github.com/faucet-hq/faucet-stream/pull/1090))

### Testing

- Format-v3 Iceberg tables and a two-stripe ORC file as generated fixtures ([#1127](https://github.com/faucet-hq/faucet-stream/pull/1127))

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-iceberg-v1.2.1...faucet-source-iceberg-v1.2.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-iceberg-v1.2.0...faucet-source-iceberg-v1.2.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-iceberg-v1.1.1...faucet-source-iceberg-v1.2.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- Typed warehouse tables, sealed cluster secret params, execution pools, run label filter, Iceberg REST + Kafka codec fixes ([#966](https://github.com/faucet-hq/faucet-stream/pull/966))

### Miscellaneous

- Upgrade the Rust toolchain to 1.99.1 (MSRV 1.99, async-trait 0.1.92) ([#969](https://github.com/faucet-hq/faucet-stream/pull/969))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-iceberg-v1.1.0...faucet-source-iceberg-v1.1.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-iceberg-v1.0.2...faucet-source-iceberg-v1.1.0) - 2026-10-15

### Bug Fixes

- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-iceberg-v1.0.1...faucet-source-iceberg-v1.0.2) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-iceberg-v1.0.0...faucet-source-iceberg-v1.0.1) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-source-iceberg-v1.0.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- Oracle (source, LogMiner CDC, sink), Iceberg source, DynamoDB (source + Streams CDC, sink) and Databricks sink ([#739](https://github.com/faucet-hq/faucet-stream/pull/739))
