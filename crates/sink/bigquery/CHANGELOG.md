# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.10.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.10.3...faucet-sink-bigquery-v1.10.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- Address batch 4 SQL, warehouse and document connector findings
- Address batch 2 runtime and state reliability findings

## [1.10.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.10.2...faucet-sink-bigquery-v1.10.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.10.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.10.1...faucet-sink-bigquery-v1.10.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.10.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.10.0...faucet-sink-bigquery-v1.10.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.10.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.9.1...faucet-sink-bigquery-v1.10.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))
- Typed warehouse tables, sealed cluster secret params, execution pools, run label filter, Iceberg REST + Kafka codec fixes ([#966](https://github.com/faucet-hq/faucet-stream/pull/966))

## [1.9.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.9.0...faucet-sink-bigquery-v1.9.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))
- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.9.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.8.1...faucet-sink-bigquery-v1.9.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.8.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.8.0...faucet-sink-bigquery-v1.8.1) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the SQL and CDC connector findings of the production-readiness audit (#789 group C)
- Close the core engine and CLI runtime findings of the production-readiness audit (#789 group B)

## [1.8.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.7.0...faucet-sink-bigquery-v1.8.0) - 2026-09-29

### Bug Fixes

- *(bigquery)* Escape the last two identifier sites instead of stripping ([#669](https://github.com/faucet-hq/faucet-stream/pull/669))
- SQLite write-lock contention, topology cooldown, LPT dispatch, JSON logs (issue audit #580+) ([#667](https://github.com/faucet-hq/faucet-stream/pull/667))
- Replace every message-grep classification with a typed one, and close the core retry gate ([#656](https://github.com/faucet-hq/faucet-stream/pull/656))

### Features

- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- Change requests (plan → approve → run), run budgets, and cost & usage accounting ([#730](https://github.com/faucet-hq/faucet-stream/pull/730))
- Arrow-columnar REST→BigQuery, vectorized transforms, lighter lineage UX ([#672](https://github.com/faucet-hq/faucet-stream/pull/672))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))
- Generic REST discovery, partitioned typed OData, byte-passthrough loads + BigQuery/serve upgrades ([#650](https://github.com/faucet-hq/faucet-stream/pull/650))

## [1.7.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.6.0...faucet-sink-bigquery-v1.7.0) - 2026-08-24

### Features

- BigQuery auto-create-table + Meltano-migration connector/CLI gaps (#567–#569, #573) ([#577](https://github.com/faucet-hq/faucet-stream/pull/577))

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.5.1...faucet-sink-bigquery-v1.6.0) - 2026-08-23

### Features

- Datetime window slicing, tree_flatten, staged-load foundation, persistent run logs, chained discovery (#527–#531) ([#532](https://github.com/faucet-hq/faucet-stream/pull/532))
- Response-decode + async-job (rest), scoped overwrite, run/lineage metadata columns ([#526](https://github.com/faucet-hq/faucet-stream/pull/526))
- *(sinks)* Add write_mode: overwrite (full-refresh) across data-storage sinks ([#493](https://github.com/faucet-hq/faucet-stream/pull/493))

## [1.5.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.5.0...faucet-sink-bigquery-v1.5.1) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-bigquery, faucet-common-gcs

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.4.2...faucet-sink-bigquery-v1.5.0) - 2026-08-15

### Features

- Scoped cleanup — delete records missing from a source's completeness claim ([#484](https://github.com/faucet-hq/faucet-stream/pull/484))

## [1.4.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.4.1...faucet-sink-bigquery-v1.4.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-bigquery, faucet-common-gcs

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.3.1...faucet-sink-bigquery-v1.4.0) - 2026-07-24

### Features

- Live `run` progress + Arrow BigQuery & Snowflake paths (#385, #380, #381) ([#395](https://github.com/faucet-hq/faucet-stream/pull/395))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.3.0...faucet-sink-bigquery-v1.3.1) - 2026-07-17

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-bigquery

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.2.1...faucet-sink-bigquery-v1.3.0) - 2026-07-10

### Features

- Typed delivery guarantees, effectively-once coverage expansion, and prebuilt binary distribution ([#294](https://github.com/faucet-hq/faucet-stream/pull/294))
- Singer tap bridge + conformance battery (+ docs precision & Meltano benchmark) ([#289](https://github.com/faucet-hq/faucet-stream/pull/289))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.2.0...faucet-sink-bigquery-v1.2.1) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-bigquery

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-bigquery-v1.1.0...faucet-sink-bigquery-v1.2.0) - 2026-06-22

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))
- *(readme)* Use `cargo add` for install examples (no pinned versions) ([#240](https://github.com/faucet-hq/faucet-stream/pull/240))

### Features

- Schema-drift handling policy (warn/evolve/ignore/quarantine/fail) ([#194](https://github.com/faucet-hq/faucet-stream/pull/194))
- *(sink-bigquery)* Write_mode upsert/delete via in-place MERGE ([#245](https://github.com/faucet-hq/faucet-stream/pull/245))
