# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.5.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.5.3...faucet-auth-v1.5.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Audit #1190 part A — connector and core correctness, serve core, history, automation and dataset triggers ([#1194](https://github.com/faucet-hq/faucet-stream/pull/1194))

## [1.5.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.5.2...faucet-auth-v1.5.3) - 2026-12-21

### Bug Fixes

- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

## [1.5.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.5.1...faucet-auth-v1.5.2) - 2026-11-12

### Bug Fixes

- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.5.0...faucet-auth-v1.5.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

### Testing

- Kinesis LocalStack tests fail fast ([#999](https://github.com/faucet-hq/faucet-stream/pull/999)), and fixture-heavy unit tests move out of CodeQL's scan ([#1001](https://github.com/faucet-hq/faucet-stream/pull/1001))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.4.1...faucet-auth-v1.5.0) - 2026-10-29

### Bug Fixes

- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.4.0...faucet-auth-v1.4.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))
- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.3.1...faucet-auth-v1.4.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.3.0...faucet-auth-v1.3.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW security findings from the #789 audit (serve, supply chain, auth, secrets) ([#827](https://github.com/faucet-hq/faucet-stream/pull/827))
- Close the API source, file and messaging findings of the production-readiness audit (#789 group D)

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.2.0...faucet-auth-v1.3.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- REST/GraphQL source gaps, silent-data-loss fixes and Google service-account auth ([#760](https://github.com/faucet-hq/faucet-stream/pull/760))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.1.0...faucet-auth-v1.2.0) - 2026-08-24

### Features

- BigQuery auto-create-table + Meltano-migration connector/CLI gaps (#567–#569, #573) ([#577](https://github.com/faucet-hq/faucet-stream/pull/577))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.0.10...faucet-auth-v1.1.0) - 2026-08-23

### Features

- Meltano-migration connector gaps — REST pagination/records, graphql/sql/auth/transform features, overwrite fan-out fix (#547–#558) ([#563](https://github.com/faucet-hq/faucet-stream/pull/563))
- Config-driven parity — REST headers/async-url, XML decode/paging, flow-auth sign/capture (#539–#544) ([#545](https://github.com/faucet-hq/faucet-stream/pull/545))
- *(source)* Composable auth flows, OData mode + $metadata discovery, server-side incremental push-down ([#524](https://github.com/faucet-hq/faucet-stream/pull/524))
- MTLS, ES overwrite, OAuth1, and completeness reconciliation ([#506](https://github.com/faucet-hq/faucet-stream/pull/506))
- *(rest,auth)* Enterprise HTTP auth & POST-search pagination gaps ([#505](https://github.com/faucet-hq/faucet-stream/pull/505))

## [1.0.10](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.0.9...faucet-auth-v1.0.10) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.9](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.0.8...faucet-auth-v1.0.9) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.8](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.0.7...faucet-auth-v1.0.8) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.0.5...faucet-auth-v1.0.6) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.0.4...faucet-auth-v1.0.5) - 2026-07-17

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.0.3...faucet-auth-v1.0.4) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.0.2...faucet-auth-v1.0.3) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-auth-v1.0.1...faucet-auth-v1.0.2) - 2026-06-22

### Miscellaneous

- Updated the following local packages: faucet-core
