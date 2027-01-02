# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.3.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.3.3...faucet-common-snowflake-v1.3.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- Audit #1190 part A — connector and core correctness, serve core, history, automation and dataset triggers ([#1194](https://github.com/faucet-hq/faucet-stream/pull/1194))

## [1.3.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.3.2...faucet-common-snowflake-v1.3.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

## [1.3.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.3.1...faucet-common-snowflake-v1.3.2) - 2026-11-12

### Bug Fixes

- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.3.0...faucet-common-snowflake-v1.3.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.2.2...faucet-common-snowflake-v1.3.0) - 2026-10-29

### Bug Fixes

- *(deps)* Zip 9.0.5, OSV config for the fuzz lockfile, MSRV badge, SPDX-named license file ([#992](https://github.com/faucet-hq/faucet-stream/pull/992))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.2.1...faucet-common-snowflake-v1.2.2) - 2026-10-22

### Bug Fixes

- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.2.0...faucet-common-snowflake-v1.2.1) - 2026-10-17

### Bug Fixes

- *(serve)* Deployment and chaos-test follow-ups — readiness, migration race, schedule catch-up, chart upgrades, console, arm64 images, dependency fixes ([#917](https://github.com/faucet-hq/faucet-stream/pull/917))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.1.1...faucet-common-snowflake-v1.2.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.1.0...faucet-common-snowflake-v1.1.1) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.0.11...faucet-common-snowflake-v1.1.0) - 2026-09-29

### Features

- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.0.11](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.0.10...faucet-common-snowflake-v1.0.11) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.10](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.0.9...faucet-common-snowflake-v1.0.10) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.9](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.0.8...faucet-common-snowflake-v1.0.9) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.8](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.0.7...faucet-common-snowflake-v1.0.8) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.0.5...faucet-common-snowflake-v1.0.6) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.0.4...faucet-common-snowflake-v1.0.5) - 2026-07-17

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.0.3...faucet-common-snowflake-v1.0.4) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.0.2...faucet-common-snowflake-v1.0.3) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-snowflake-v1.0.1...faucet-common-snowflake-v1.0.2) - 2026-06-22

### Miscellaneous

- Updated the following local packages: faucet-core
