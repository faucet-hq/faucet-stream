# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-s3-v1.0.4...faucet-common-s3-v1.0.5) - 2027-01-02

### Bug Fixes

- *(reliability)* Address 82 Batch 1 audit findings

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-s3-v1.0.3...faucet-common-s3-v1.0.4) - 2026-12-21

### Bug Fixes

- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-s3-v1.0.2...faucet-common-s3-v1.0.3) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-s3-v1.0.1...faucet-common-s3-v1.0.2) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-s3-v1.0.0...faucet-common-s3-v1.0.1) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-common-s3-v1.0.0) - 2026-10-15

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
