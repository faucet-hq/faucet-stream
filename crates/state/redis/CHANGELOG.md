# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.3.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.3.2...faucet-state-redis-v1.3.3) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Address batch 2 runtime and state reliability findings

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

## [1.3.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.3.1...faucet-state-redis-v1.3.2) - 2026-11-12

### Bug Fixes

- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.3.0...faucet-state-redis-v1.3.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.2.0...faucet-state-redis-v1.3.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.1.1...faucet-state-redis-v1.2.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.1.0...faucet-state-redis-v1.1.1) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.0.12...faucet-state-redis-v1.1.0) - 2026-09-29

### Features

- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.0.12](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.0.11...faucet-state-redis-v1.0.12) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.11](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.0.10...faucet-state-redis-v1.0.11) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.10](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.0.9...faucet-state-redis-v1.0.10) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.9](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.0.8...faucet-state-redis-v1.0.9) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.7](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.0.6...faucet-state-redis-v1.0.7) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.0.5...faucet-state-redis-v1.0.6) - 2026-07-17

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.0.4...faucet-state-redis-v1.0.5) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.0.3...faucet-state-redis-v1.0.4) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-redis-v1.0.2...faucet-state-redis-v1.0.3) - 2026-06-22

### Miscellaneous

- Updated the following local packages: faucet-core
