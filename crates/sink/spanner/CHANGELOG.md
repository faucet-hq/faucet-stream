# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.4.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.4.3...faucet-sink-spanner-v1.4.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- Address batch 4 SQL, warehouse and document connector findings
- *(reliability)* Address 82 Batch 1 audit findings

## [1.4.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.4.2...faucet-sink-spanner-v1.4.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.4.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.4.1...faucet-sink-spanner-v1.4.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.4.0...faucet-sink-spanner-v1.4.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.3.1...faucet-sink-spanner-v1.4.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- Typed warehouse tables, sealed cluster secret params, execution pools, run label filter, Iceberg REST + Kafka codec fixes ([#966](https://github.com/faucet-hq/faucet-stream/pull/966))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.3.0...faucet-sink-spanner-v1.3.1) - 2026-10-22

### Bug Fixes

- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.2.1...faucet-sink-spanner-v1.3.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.2.0...faucet-sink-spanner-v1.2.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the SQL and CDC connector findings of the production-readiness audit (#789 group C)

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.1.2...faucet-sink-spanner-v1.2.0) - 2026-09-29

### Bug Fixes

- Replace every message-grep classification with a typed one, and close the core retry gate ([#656](https://github.com/faucet-hq/faucet-stream/pull/656))

### Features

- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- Content verification (`faucet verify`) and run rollback (`faucet rollback`) ([#725](https://github.com/faucet-hq/faucet-stream/pull/725))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.1.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.1.1...faucet-sink-spanner-v1.1.2) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-spanner

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.1.0...faucet-sink-spanner-v1.1.1) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-spanner

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.0.3...faucet-sink-spanner-v1.1.0) - 2026-08-15

### Features

- Scoped cleanup — delete records missing from a source's completeness claim ([#484](https://github.com/faucet-hq/faucet-stream/pull/484))

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.0.2...faucet-sink-spanner-v1.0.3) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-spanner

## [1.0.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-spanner-v1.0.0...faucet-sink-spanner-v1.0.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-spanner

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-sink-spanner-v1.0.0) - 2026-07-17

### Features

- Google Cloud Spanner source + sink connectors ([#312](https://github.com/faucet-hq/faucet-stream/pull/312))
