# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.3.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.3.3...faucet-common-kafka-v1.3.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Audit #1190 part A — connector and core correctness, serve core, history, automation and dataset triggers ([#1194](https://github.com/faucet-hq/faucet-stream/pull/1194))

## [1.3.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.3.2...faucet-common-kafka-v1.3.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.3.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.3.1...faucet-common-kafka-v1.3.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.3.0...faucet-common-kafka-v1.3.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.2.1...faucet-common-kafka-v1.3.0) - 2026-10-29

### Bug Fixes

- Template param path checks, run-request depends_on, YAML on yaml_serde, DuckDB writers, OpenTelemetry 0.33, MSSQL on tiberius 0.13 ([#993](https://github.com/faucet-hq/faucet-stream/pull/993))
- Fresh-resolve pin, last #930 finding, dependency cleanup, YAML module, template for_each and pair bootstrap ([#954](https://github.com/faucet-hq/faucet-stream/pull/954))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.2.0...faucet-common-kafka-v1.2.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.1.1...faucet-common-kafka-v1.2.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.1.0...faucet-common-kafka-v1.1.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- MEDIUM/LOW security findings from the #789 audit (serve, supply chain, auth, secrets) ([#827](https://github.com/faucet-hq/faucet-stream/pull/827))

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.0.11...faucet-common-kafka-v1.1.0) - 2026-09-29

### Features

- Multi-table faucet mirror over a table set, and prebuilt Windows binaries ([#758](https://github.com/faucet-hq/faucet-stream/pull/758))
- Local file source and sink, Avro/ORC formats, Singer target bridge, source throttling metrics and template row selection ([#745](https://github.com/faucet-hq/faucet-stream/pull/745))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.0.11](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.0.10...faucet-common-kafka-v1.0.11) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.10](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.0.9...faucet-common-kafka-v1.0.10) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.9](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.0.8...faucet-common-kafka-v1.0.9) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.8](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.0.7...faucet-common-kafka-v1.0.8) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.0.5...faucet-common-kafka-v1.0.6) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.0.4...faucet-common-kafka-v1.0.5) - 2026-07-17

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.0.3...faucet-common-kafka-v1.0.4) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.0.2...faucet-common-kafka-v1.0.3) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-common-kafka-v1.0.1...faucet-common-kafka-v1.0.2) - 2026-06-22

### Miscellaneous

- Updated the following local packages: faucet-core
