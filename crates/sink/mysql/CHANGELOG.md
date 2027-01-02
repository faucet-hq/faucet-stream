# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.10.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.10.3...faucet-sink-mysql-v1.10.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Audit #1190 part B — SQL sources and sinks, warehouses, CDC and the columnar path ([#1195](https://github.com/faucet-hq/faucet-stream/pull/1195))
- CDC, API and messaging connector reliability (#1168 batch 5)
- Address batch 4 SQL, warehouse and document connector findings
- *(reliability)* Address 82 Batch 1 audit findings

## [1.10.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.10.2...faucet-sink-mysql-v1.10.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.10.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.10.1...faucet-sink-mysql-v1.10.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.10.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.10.0...faucet-sink-mysql-v1.10.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.10.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.9.1...faucet-sink-mysql-v1.10.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))
- Typed warehouse tables, sealed cluster secret params, execution pools, run label filter, Iceberg REST + Kafka codec fixes ([#966](https://github.com/faucet-hq/faucet-stream/pull/966))

## [1.9.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.9.0...faucet-sink-mysql-v1.9.1) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))
- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

### Miscellaneous

- Enable database features only in the respective connectors ([#901](https://github.com/faucet-hq/faucet-stream/pull/901))

## [1.9.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.8.1...faucet-sink-mysql-v1.9.0) - 2026-10-15

### Bug Fixes

- *(core)* Second-review fixes for the RFC 0014 family drivers; instruction-count pipeline budget ([#897](https://github.com/faucet-hq/faucet-stream/pull/897))
- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.8.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.8.0...faucet-sink-mysql-v1.8.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the SQL and CDC connector findings of the production-readiness audit (#789 group C)
- Close the core engine and CLI runtime findings of the production-readiness audit (#789 group B)

## [1.8.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.7.0...faucet-sink-mysql-v1.8.0) - 2026-09-29

### Bug Fixes

- Replace every message-grep classification with a typed one, and close the core retry gate ([#656](https://github.com/faucet-hq/faucet-stream/pull/656))

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- Content verification (`faucet verify`) and run rollback (`faucet rollback`) ([#725](https://github.com/faucet-hq/faucet-stream/pull/725))
- Deployment overlays, template version deprecation, first-run tables, one-meaning vocabulary ([#693](https://github.com/faucet-hq/faucet-stream/pull/693))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

### Testing

- Finish the reliability program — drift matrix, fidelity pairs, container faults ([#663](https://github.com/faucet-hq/faucet-stream/pull/663))

## [1.7.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.6.0...faucet-sink-mysql-v1.7.0) - 2026-08-23

### Features

- *(sinks)* Add write_mode: overwrite (full-refresh) across data-storage sinks ([#493](https://github.com/faucet-hq/faucet-stream/pull/493))

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.5.0...faucet-sink-mysql-v1.6.0) - 2026-08-16

### Features

- *(cli)* --json for list/validate, schema --list, connector labels, and validation & test hardening ([#491](https://github.com/faucet-hq/faucet-stream/pull/491))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.4.3...faucet-sink-mysql-v1.5.0) - 2026-08-15

### Features

- Scoped cleanup — delete records missing from a source's completeness claim ([#484](https://github.com/faucet-hq/faucet-stream/pull/484))

## [1.4.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.4.2...faucet-sink-mysql-v1.4.3) - 2026-08-09

### Bug Fixes

- Resolve the fourth hardening audit — topology governance bypass, SQS at-most-once, control-plane secret leaks ([#456](https://github.com/faucet-hq/faucet-stream/pull/456)) ([#457](https://github.com/faucet-hq/faucet-stream/pull/457))

### Testing

- *(conformance)* Adopt the new capability checks across all connectors ([#470](https://github.com/faucet-hq/faucet-stream/pull/470))

## [1.4.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.4.0...faucet-sink-mysql-v1.4.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.3.0...faucet-sink-mysql-v1.4.0) - 2026-07-17

### Bug Fixes

- Resolve #321 critical/high audit findings (exactly-once, cluster, transform-sql, compression) ([#322](https://github.com/faucet-hq/faucet-stream/pull/322))

### Features

- Connector conformance battery + tiers, FCP spec, sink-bound benchmark, sink config fixes ([#307](https://github.com/faucet-hq/faucet-stream/pull/307))

### Testing

- *(conformance)* Promote connectors to Tier-1 with the full conformance battery ([#311](https://github.com/faucet-hq/faucet-stream/pull/311))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.2.1...faucet-sink-mysql-v1.3.0) - 2026-07-10

### Features

- Typed delivery guarantees, effectively-once coverage expansion, and prebuilt binary distribution ([#294](https://github.com/faucet-hq/faucet-stream/pull/294))
- Singer tap bridge + conformance battery (+ docs precision & Meltano benchmark) ([#289](https://github.com/faucet-hq/faucet-stream/pull/289))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.2.0...faucet-sink-mysql-v1.2.1) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-sink-mysql-v1.1.0...faucet-sink-mysql-v1.2.0) - 2026-06-22

### Bug Fixes

- Resolve all 20 Medium reliability/data-integrity findings (F20–F39, #264) ([#266](https://github.com/faucet-hq/faucet-stream/pull/266))

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))
- *(readme)* Use `cargo add` for install examples (no pinned versions) ([#240](https://github.com/faucet-hq/faucet-stream/pull/240))

### Features

- Schema-drift handling policy (warn/evolve/ignore/quarantine/fail) ([#194](https://github.com/faucet-hq/faucet-stream/pull/194))
