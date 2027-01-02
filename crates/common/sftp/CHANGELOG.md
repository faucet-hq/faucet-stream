# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).

## [2.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v2.0.1...faucet-common-sftp-v2.0.2) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Address batch 4 SQL, warehouse and document connector findings
- *(reliability)* Address 82 Batch 1 audit findings

## [2.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v2.0.0...faucet-common-sftp-v2.0.1) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- *(file,schedule,sftp)* Fix lock fence/release races, bump croner 5.0.2 ([#1120](https://github.com/faucet-hq/faucet-stream/pull/1120)) and russh 0.66 ([#818](https://github.com/faucet-hq/faucet-stream/pull/818)) ([#1141](https://github.com/faucet-hq/faucet-stream/pull/1141))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

## [2.0.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.1.3...faucet-common-sftp-v2.0.0) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Per-request file checks, connection write fence, redirect headers, connection-string grammar, bounded SFTP listings ([#1060](https://github.com/faucet-hq/faucet-stream/pull/1060))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.1.2...faucet-common-sftp-v1.1.3) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

### Testing

- Kinesis LocalStack tests fail fast ([#999](https://github.com/faucet-hq/faucet-stream/pull/999)), and fixture-heavy unit tests move out of CodeQL's scan ([#1001](https://github.com/faucet-hq/faucet-stream/pull/1001))

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.1.1...faucet-common-sftp-v1.1.2) - 2026-10-29

### Bug Fixes

- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.1.0...faucet-common-sftp-v1.1.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))
- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.0.8...faucet-common-sftp-v1.1.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.0.8](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.0.7...faucet-common-sftp-v1.0.8) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- Close the core engine and CLI runtime findings of the production-readiness audit (#789 group B)
- Close the security and trust-boundary findings of the production-readiness audit (#789 group A)

## [1.0.7](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.0.6...faucet-common-sftp-v1.0.7) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))

## [1.0.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.0.5...faucet-common-sftp-v1.0.6) - 2026-09-29

### Bug Fixes

- Three inert config knobs — connector config validation, delta target_file_size, object-store concurrency ([#665](https://github.com/faucet-hq/faucet-stream/pull/665))

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.0.4...faucet-common-sftp-v1.0.5) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.0.3...faucet-common-sftp-v1.0.4) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.0.2...faucet-common-sftp-v1.0.3) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-sftp-v1.0.1...faucet-common-sftp-v1.0.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.0] - 2026-07-28

### Features

- Initial release: shared SFTP connection config (`SftpConnectionConfig`,
  `SftpAuth`, `HostKeyPolicy`) and the async `connect` helper used by the
  `faucet-source-sftp` and `faucet-sink-sftp` connectors. Password and
  private-key auth; host-key verification via strict / accept-new / insecure
  policies; secret-safe `Debug` ([#410](https://github.com/faucet-hq/faucet-stream/issues/410)).
