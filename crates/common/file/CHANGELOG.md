# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-file-v1.2.0...faucet-common-file-v1.2.1) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- CDC, API and messaging connector reliability (#1168 batch 5)
- Address batch 4 SQL, warehouse and document connector findings
- Address batch 2 runtime and state reliability findings
- *(reliability)* Address 82 Batch 1 audit findings

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-file-v1.1.4...faucet-common-file-v1.2.0) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reject silent Parquet, ORC, and run-history data loss
- *(file,schedule,sftp)* Fix lock fence/release races, bump croner 5.0.2 ([#1120](https://github.com/faucet-hq/faucet-stream/pull/1120)) and russh 0.66 ([#818](https://github.com/faucet-hq/faucet-stream/pull/818)) ([#1141](https://github.com/faucet-hq/faucet-stream/pull/1141))
- *(file)* Decouple lock wait unit tests from fast 400ms lease ([#1140](https://github.com/faucet-hq/faucet-stream/pull/1140))
- Follow-up fixes and tests after the reliability pass ([#1097](https://github.com/faucet-hq/faucet-stream/pull/1097))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Features

- *(postgres)* Support opt-in scalar Arrow reads to Parquet

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.1.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-file-v1.1.3...faucet-common-file-v1.1.4) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Per-request file checks, connection write fence, redirect headers, connection-string grammar, bounded SFTP listings ([#1060](https://github.com/faucet-hq/faucet-stream/pull/1060))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-file-v1.1.2...faucet-common-file-v1.1.3) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-file-v1.1.1...faucet-common-file-v1.1.2) - 2026-10-29

### Bug Fixes

- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Miscellaneous

- Upgrade the Rust toolchain to 1.99.1 (MSRV 1.99, async-trait 0.1.92) ([#969](https://github.com/faucet-hq/faucet-stream/pull/969))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-file-v1.1.0...faucet-common-file-v1.1.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-file-v1.0.2...faucet-common-file-v1.1.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-file-v1.0.1...faucet-common-file-v1.0.2) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- Close the API source, file and messaging findings of the production-readiness audit (#789 group D)

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-file-v1.0.0...faucet-common-file-v1.0.1) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))
- *(release)* Move cross-connector tests into an unpublished crate so connectors never depend on each other ([#785](https://github.com/faucet-hq/faucet-stream/pull/785))

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-common-file-v1.0.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Local file source and sink, Avro/ORC formats, Singer target bridge, source throttling metrics and template row selection ([#745](https://github.com/faucet-hq/faucet-stream/pull/745))
