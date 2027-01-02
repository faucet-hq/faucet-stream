# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.5.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.5.3...faucet-state-postgres-v1.5.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Observability, operator tooling and distribution reliability (#1168 batch 6)
- Address batch 4 SQL, warehouse and document connector findings
- Address batch 2 runtime and state reliability findings

## [1.5.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.5.2...faucet-state-postgres-v1.5.3) - 2026-12-21

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.5.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.5.1...faucet-state-postgres-v1.5.2) - 2026-11-12

### Bug Fixes

- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.5.0...faucet-state-postgres-v1.5.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.4.0...faucet-state-postgres-v1.5.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

### Miscellaneous

- Enable database features only in the respective connectors ([#901](https://github.com/faucet-hq/faucet-stream/pull/901))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.3.1...faucet-state-postgres-v1.4.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.3.0...faucet-state-postgres-v1.3.1) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.2.6...faucet-state-postgres-v1.3.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.2.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.2.5...faucet-state-postgres-v1.2.6) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.2.4...faucet-state-postgres-v1.2.5) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.2.3...faucet-state-postgres-v1.2.4) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.2.2...faucet-state-postgres-v1.2.3) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.2.0...faucet-state-postgres-v1.2.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.1.0...faucet-state-postgres-v1.2.0) - 2026-07-17

### Features

- *(cli)* Plugin loading, schema config, connector scaffolding + registry, plan/dev, hot reload ([#306](https://github.com/faucet-hq/faucet-stream/pull/306))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.0.4...faucet-state-postgres-v1.1.0) - 2026-07-10

### Features

- Singer tap bridge + conformance battery (+ docs precision & Meltano benchmark) ([#289](https://github.com/faucet-hq/faucet-stream/pull/289))

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.0.3...faucet-state-postgres-v1.0.4) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-state-postgres-v1.0.2...faucet-state-postgres-v1.0.3) - 2026-06-22

### Miscellaneous

- Updated the following local packages: faucet-core
