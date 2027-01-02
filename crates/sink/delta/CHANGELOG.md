# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.4.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.4.4...faucet-sink-delta-v1.4.5) - 2027-01-02

### Bug Fixes

- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- Address batch 4 SQL, warehouse and document connector findings

## [1.4.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.4.3...faucet-sink-delta-v1.4.4) - 2026-12-21

### Bug Fixes

- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

## [1.4.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.4.2...faucet-sink-delta-v1.4.3) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.4.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.4.1...faucet-sink-delta-v1.4.2) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.4.0...faucet-sink-delta-v1.4.1) - 2026-10-29

### Bug Fixes

- Template param path checks, run-request depends_on, YAML on yaml_serde, DuckDB writers, OpenTelemetry 0.33, MSSQL on tiberius 0.13 ([#993](https://github.com/faucet-hq/faucet-stream/pull/993))
- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.3.1...faucet-sink-delta-v1.4.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.3.0...faucet-sink-delta-v1.3.1) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- Close the API source, file and messaging findings of the production-readiness audit (#789 group D)

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.2.1...faucet-sink-delta-v1.3.0) - 2026-10-02

### Features

- *(delta)* Move the Delta connectors to deltalake 1.x ([#800](https://github.com/faucet-hq/faucet-stream/pull/800))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.2.0...faucet-sink-delta-v1.2.1) - 2026-09-30

### Bug Fixes

- *(release)* Move cross-connector tests into an unpublished crate so connectors never depend on each other ([#785](https://github.com/faucet-hq/faucet-stream/pull/785))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.1.5...faucet-sink-delta-v1.2.0) - 2026-09-29

### Bug Fixes

- Three inert config knobs — connector config validation, delta target_file_size, object-store concurrency ([#665](https://github.com/faucet-hq/faucet-stream/pull/665))

### Features

- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.1.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.1.4...faucet-sink-delta-v1.1.5) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-delta, faucet-source-delta

## [1.1.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.1.3...faucet-sink-delta-v1.1.4) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-delta, faucet-source-delta

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.1.2...faucet-sink-delta-v1.1.3) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-delta, faucet-source-delta

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.1.1...faucet-sink-delta-v1.1.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-delta, faucet-source-delta

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-delta-v1.0.0...faucet-sink-delta-v1.1.0) - 2026-07-24

### Features

- *(cli)* Config-change preview — `faucet plan --diff` ([#374](https://github.com/faucet-hq/faucet-stream/pull/374)) ([#378](https://github.com/faucet-hq/faucet-stream/pull/378))

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-sink-delta-v1.0.0) - 2026-07-17

### Features

- *(delta)* Apache Delta Lake source + sink via delta-rs ([#319](https://github.com/faucet-hq/faucet-stream/pull/319))
