# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.3.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.3.4...faucet-source-singer-v1.3.5) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Observability, operator tooling and distribution reliability (#1168 batch 6)
- Address batch 4 SQL, warehouse and document connector findings
- *(reliability)* Address 82 Batch 1 audit findings

## [1.3.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.3.3...faucet-source-singer-v1.3.4) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

## [1.3.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.3.2...faucet-source-singer-v1.3.3) - 2026-11-12

### Bug Fixes

- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.3.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.3.1...faucet-source-singer-v1.3.2) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.3.0...faucet-source-singer-v1.3.1) - 2026-10-29

### Bug Fixes

- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.2.1...faucet-source-singer-v1.3.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.2.0...faucet-source-singer-v1.2.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- Close the core engine and CLI runtime findings of the production-readiness audit (#789 group B)
- Close the security and trust-boundary findings of the production-readiness audit (#789 group A)

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.1.6...faucet-source-singer-v1.2.0) - 2026-09-29

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Multi-table faucet mirror over a table set, and prebuilt Windows binaries ([#758](https://github.com/faucet-hq/faucet-stream/pull/758))
- Local file source and sink, Avro/ORC formats, Singer target bridge, source throttling metrics and template row selection ([#745](https://github.com/faucet-hq/faucet-stream/pull/745))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.1.6](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.1.5...faucet-source-singer-v1.1.6) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.1.4...faucet-source-singer-v1.1.5) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.1.3...faucet-source-singer-v1.1.4) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.1.2...faucet-source-singer-v1.1.3) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.1.0...faucet-source-singer-v1.1.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-singer-v1.0.0...faucet-source-singer-v1.1.0) - 2026-07-17

### Features

- Connector conformance battery + tiers, FCP spec, sink-bound benchmark, sink config fixes ([#307](https://github.com/faucet-hq/faucet-stream/pull/307))

### Testing

- Resume/checkpoint property tests + cargo-semver-checks API gate ([#316](https://github.com/faucet-hq/faucet-stream/pull/316))

## [1.0.0](https://github.com/faucet-hq/faucet-stream/releases/tag/faucet-source-singer-v1.0.0) - 2026-07-10

### Features

- Singer tap bridge + conformance battery (+ docs precision & Meltano benchmark) ([#289](https://github.com/faucet-hq/faucet-stream/pull/289))
