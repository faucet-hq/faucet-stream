# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.3.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.3.4...faucet-common-delta-v1.3.5) - 2027-01-02

### Bug Fixes

- Address batch 4 SQL, warehouse and document connector findings
- *(reliability)* Address 82 Batch 1 audit findings

## [1.3.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.3.3...faucet-common-delta-v1.3.4) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.3.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.3.2...faucet-common-delta-v1.3.3) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.3.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.3.1...faucet-common-delta-v1.3.2) - 2026-10-29

### Bug Fixes

- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.3.0...faucet-common-delta-v1.3.1) - 2026-10-22

### Bug Fixes

- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.2.1...faucet-common-delta-v1.3.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.2.0...faucet-common-delta-v1.2.1) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW security findings from the #789 audit (serve, supply chain, auth, secrets) ([#827](https://github.com/faucet-hq/faucet-stream/pull/827))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.1.1...faucet-common-delta-v1.2.0) - 2026-10-02

### Features

- *(delta)* Move the Delta connectors to deltalake 1.x ([#800](https://github.com/faucet-hq/faucet-stream/pull/800))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.1.0...faucet-common-delta-v1.1.1) - 2026-10-02

### Bug Fixes

- *(delta)* Hold buoyant_kernel_derive below 1.2 so fresh installs compile ([#796](https://github.com/faucet-hq/faucet-stream/pull/796))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.0.6...faucet-common-delta-v1.1.0) - 2026-09-29

### Bug Fixes

- Replace every message-grep classification with a typed one, and close the core retry gate ([#656](https://github.com/faucet-hq/faucet-stream/pull/656))

### Features

- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.0.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.0.5...faucet-common-delta-v1.0.6) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.0.4...faucet-common-delta-v1.0.5) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.0.3...faucet-common-delta-v1.0.4) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.0.2...faucet-common-delta-v1.0.3) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-delta-v1.0.0...faucet-common-delta-v1.0.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-common-delta-v1.0.0) - 2026-07-17

### Features

- *(delta)* Apache Delta Lake source + sink via delta-rs ([#319](https://github.com/faucet-hq/faucet-stream/pull/319))
