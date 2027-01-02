# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).

## [1.2.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.2.4...faucet-source-nats-v1.2.5) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- Audit #1190 part A — connector and core correctness, serve core, history, automation and dataset triggers ([#1194](https://github.com/faucet-hq/faucet-stream/pull/1194))
- CDC, API and messaging connector reliability (#1168 batch 5)

## [1.2.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.2.3...faucet-source-nats-v1.2.4) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))
- *(webhook)* Review follow-ups — declared consumes_destructively capability, per-run paths, page cap ([#1081](https://github.com/faucet-hq/faucet-stream/pull/1081))

## [1.2.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.2.2...faucet-source-nats-v1.2.3) - 2026-11-12

### Bug Fixes

- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.2.1...faucet-source-nats-v1.2.2) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.2.0...faucet-source-nats-v1.2.1) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.1.1...faucet-source-nats-v1.2.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))
- Template test bundles with test-gated labels; one container start helper; refuse --no-auth on a network address ([#859](https://github.com/faucet-hq/faucet-stream/pull/859))

## [1.1.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.1.0...faucet-source-nats-v1.1.1) - 2026-10-08

### Bug Fixes

- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- MEDIUM/LOW security findings from the #789 audit (serve, supply chain, auth, secrets) ([#827](https://github.com/faucet-hq/faucet-stream/pull/827))
- Close the API source, file and messaging findings of the production-readiness audit (#789 group D)

## [1.1.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.0.5...faucet-source-nats-v1.1.0) - 2026-09-29

### Features

- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))

## [1.0.5](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.0.4...faucet-source-nats-v1.0.5) - 2026-08-23

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-nats

## [1.0.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.0.3...faucet-source-nats-v1.0.4) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-nats

## [1.0.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.0.2...faucet-source-nats-v1.0.3) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-nats

## [1.0.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-nats-v1.0.1...faucet-source-nats-v1.0.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core, faucet-common-nats

## [1.0.0] - 2026-07-28

### Features

- Initial release: NATS source — subscribes to a subject (core NATS with
  `*`/`>` wildcards and optional queue groups) or pulls from a durable
  JetStream consumer, drains with `max_messages` / `idle_timeout_secs`
  termination, and streams payloads as JSON with bounded memory. Conformance
  battery wired ([#411](https://github.com/faucet-hq/faucet-stream/issues/411)).
