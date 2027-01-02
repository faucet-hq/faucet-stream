# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
(see the versioning policy in CONTRIBUTING.md — connector crates version
independently).
## [1.9.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.9.3...faucet-source-rest-v1.9.4) - 2027-01-02

### Bug Fixes

- Audit #1190 part C — messaging, files, API sources, core and platform ([#1196](https://github.com/faucet-hq/faucet-stream/pull/1196))
- CDC, API and messaging connector reliability (#1168 batch 5)
- *(reliability)* Address 82 Batch 1 audit findings

## [1.9.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.9.2...faucet-source-rest-v1.9.3) - 2026-12-21

### Bug Fixes

- Protect Avro reads and gate configuration schema compatibility ([#1145](https://github.com/faucet-hq/faucet-stream/pull/1145))
- Follow-up fixes and tests after the reliability pass ([#1097](https://github.com/faucet-hq/faucet-stream/pull/1097))
- Reliability and correctness fixes across the engine, serve, feeds and connectors ([#1096](https://github.com/faucet-hq/faucet-stream/pull/1096))

### Documentation

- Switch the docs site to Astro Starlight and remove mdBook ([#1080](https://github.com/faucet-hq/faucet-stream/pull/1080))

### Performance

- Clear measured bottlenecks across the engine, SQL, file, HTTP, messaging and serve paths ([#1101](https://github.com/faucet-hq/faucet-stream/pull/1101))

## [1.9.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.9.1...faucet-source-rest-v1.9.2) - 2026-11-12

### Bug Fixes

- *(serve)* Tighten what caller configs can reach; read connection strings like their clients; bound decoding; russh-sftp 3 ([#1063](https://github.com/faucet-hq/faucet-stream/pull/1063))
- *(serve)* Per-request file checks, connection write fence, redirect headers, connection-string grammar, bounded SFTP listings ([#1060](https://github.com/faucet-hq/faucet-stream/pull/1060))
- *(serve)* Fail closed while the run history is unreachable, #1053 review fixes, real license texts ([#1056](https://github.com/faucet-hq/faucet-stream/pull/1056))

## [1.9.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.9.0...faucet-source-rest-v1.9.1) - 2026-11-02

### Bug Fixes

- Tighten caller-config screening, connection defaults and serve request handling ([#1027](https://github.com/faucet-hq/faucet-stream/pull/1027))
- #1007 review findings, history pool, MSSQL reconnect stack, code-scanning and advisories ([#1018](https://github.com/faucet-hq/faucet-stream/pull/1018))

## [1.9.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.8.2...faucet-source-rest-v1.9.0) - 2026-10-29

### Bug Fixes

- #966 review findings, integration tests, TLS everywhere, Iceberg HMS commits, Redshift IAM and Data API, Scorecard hardening ([#986](https://github.com/faucet-hq/faucet-stream/pull/986))
- Fresh-resolve pin, last #930 finding, dependency cleanup, YAML module, template for_each and pair bootstrap ([#954](https://github.com/faucet-hq/faucet-stream/pull/954))
- Resolve the #931/#933 review findings, Oracle pool flake and held #930 low packages ([#934](https://github.com/faucet-hq/faucet-stream/pull/934)) ([#949](https://github.com/faucet-hq/faucet-stream/pull/949))
- Resolve 310 low-severity audit findings across CLI, serve, core, connectors and tooling (#930 low) ([#947](https://github.com/faucet-hq/faucet-stream/pull/947))

### Features

- *(registry)* Faucet-registry crate for embedders, and review fixes for template param checks ([#996](https://github.com/faucet-hq/faucet-stream/pull/996))

## [1.8.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.8.1...faucet-source-rest-v1.8.2) - 2026-10-22

### Bug Fixes

- Harden connectors, serve, CLI flows and core guarantees (#930 medium findings) ([#933](https://github.com/faucet-hq/faucet-stream/pull/933))
- Harden serve input screening, data-safety flows, incremental cursors and CDC positions (#930 critical + high) ([#931](https://github.com/faucet-hq/faucet-stream/pull/931))

## [1.8.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.8.0...faucet-source-rest-v1.8.1) - 2026-10-17

### Bug Fixes

- *(serve)* Deployment and chaos-test follow-ups — readiness, migration race, schedule catch-up, chart upgrades, console, arm64 images, dependency fixes ([#917](https://github.com/faucet-hq/faucet-stream/pull/917))

## [1.8.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.7.2...faucet-source-rest-v1.8.0) - 2026-10-15

### Bug Fixes

- Resolve the LOW and INFO findings of the #785–#861 review ([#869](https://github.com/faucet-hq/faucet-stream/pull/869))
- Resolve the HIGH and MEDIUM findings of the #785–#861 review ([#868](https://github.com/faucet-hq/faucet-stream/pull/868))

### Documentation

- Correct cdc_unwrap TOAST marker note and list keys_case `dot` mode ([#848](https://github.com/faucet-hq/faucet-stream/pull/848))

### Features

- *(core)* RFC 0013 phase 3a — family drivers, governed-page typestate, deprecations (RFC 0014) ([#896](https://github.com/faucet-hq/faucet-stream/pull/896))
- RFC 0013 phase 2 — shared SQL engine, fidelity model, FileSink backends, runtime API ([#894](https://github.com/faucet-hq/faucet-stream/pull/894))
- RFC 0013 phase 1 — structural core guarantees ([#891](https://github.com/faucet-hq/faucet-stream/pull/891))

## [1.7.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.7.1...faucet-source-rest-v1.7.2) - 2026-10-08

### Bug Fixes

- #789 engine findings (core, files, transforms, CLI) + open bug issues ([#840](https://github.com/faucet-hq/faucet-stream/pull/840))
- MEDIUM/LOW connector findings from the #789 audit (SQL/CDC, messaging, API) ([#839](https://github.com/faucet-hq/faucet-stream/pull/839))
- MEDIUM/LOW security findings from the #789 audit (serve, supply chain, auth, secrets) ([#827](https://github.com/faucet-hq/faucet-stream/pull/827))
- Close the API source, file and messaging findings of the production-readiness audit (#789 group D)

## [1.7.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.7.0...faucet-source-rest-v1.7.1) - 2026-09-30

### Bug Fixes

- Post-merge review of #782 — data-loss fixes, async cancellable writer, streaming uploads, one shared sink, finished migration ([#788](https://github.com/faucet-hq/faucet-stream/pull/788))

## [1.7.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.6.0...faucet-source-rest-v1.7.0) - 2026-09-29

### Bug Fixes

- *(bigquery)* Escape the last two identifier sites instead of stripping ([#669](https://github.com/faucet-hq/faucet-stream/pull/669))
- Three inert config knobs — connector config validation, delta target_file_size, object-store concurrency ([#665](https://github.com/faucet-hq/faucet-stream/pull/665))
- Replace every message-grep classification with a typed one, and close the core retry gate ([#656](https://github.com/faucet-hq/faucet-stream/pull/656))

### Features

- One shared file writer for local, S3, GCS, Azure and SFTP; deprecate the csv, jsonl and parquet connectors ([#782](https://github.com/faucet-hq/faucet-stream/pull/782))
- Response-driven rate-limit waits, Shopify bulk operations and the Connector Hub export ([#774](https://github.com/faucet-hq/faucet-stream/pull/774))
- REST/GraphQL source gaps, silent-data-loss fixes and Google service-account auth ([#760](https://github.com/faucet-hq/faucet-stream/pull/760))
- Local file source and sink, Avro/ORC formats, Singer target bridge, source throttling metrics and template row selection ([#745](https://github.com/faucet-hq/faucet-stream/pull/745))
- Pipeline status, source lag, state management, versioned state and safe partial batches ([#742](https://github.com/faucet-hq/faucet-stream/pull/742))
- Deployment overlays, template version deprecation, first-run tables, one-meaning vocabulary ([#693](https://github.com/faucet-hq/faucet-stream/pull/693))
- *(cli)* Template Hub — source/sink-split templates composed at run time
- *(core)* Run governance on the columnar fast path ([#673](https://github.com/faucet-hq/faucet-stream/pull/673))
- Arrow-columnar REST→BigQuery, vectorized transforms, lighter lineage UX ([#672](https://github.com/faucet-hq/faucet-stream/pull/672))
- File formats, template test suites, auto-create tables, strict config keys + the ≥580 throughput pass ([#668](https://github.com/faucet-hq/faucet-stream/pull/668))
- Generic REST discovery, partitioned typed OData, byte-passthrough loads + BigQuery/serve upgrades ([#650](https://github.com/faucet-hq/faucet-stream/pull/650))

## [1.6.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.5.0...faucet-source-rest-v1.6.0) - 2026-08-24

### Features

- BigQuery auto-create-table + Meltano-migration connector/CLI gaps (#567–#569, #573) ([#577](https://github.com/faucet-hq/faucet-stream/pull/577))

## [1.5.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.4.4...faucet-source-rest-v1.5.0) - 2026-08-23

### Features

- Meltano-migration connector gaps — REST pagination/records, graphql/sql/auth/transform features, overwrite fan-out fix (#547–#558) ([#563](https://github.com/faucet-hq/faucet-stream/pull/563))
- Config-driven parity — REST headers/async-url, XML decode/paging, flow-auth sign/capture (#539–#544) ([#545](https://github.com/faucet-hq/faucet-stream/pull/545))
- Rest partitions fan-out + repeated query params, cross_join transform, ClickHouse staged load (#535/#536/#534/#528) ([#537](https://github.com/faucet-hq/faucet-stream/pull/537))
- Datetime window slicing, tree_flatten, staged-load foundation, persistent run logs, chained discovery (#527–#531) ([#532](https://github.com/faucet-hq/faucet-stream/pull/532))
- Response-decode + async-job (rest), scoped overwrite, run/lineage metadata columns ([#526](https://github.com/faucet-hq/faucet-stream/pull/526))
- *(source)* Composable auth flows, OData mode + $metadata discovery, server-side incremental push-down ([#524](https://github.com/faucet-hq/faucet-stream/pull/524))
- *(transforms)* Inbuilt reshape transforms — json_encode, unpivot, lookup ([#520](https://github.com/faucet-hq/faucet-stream/pull/520))
- *(source-rest)* Add response_format json|csv|excel for authed file bodies ([#508](https://github.com/faucet-hq/faucet-stream/pull/508))
- MTLS, ES overwrite, OAuth1, and completeness reconciliation ([#506](https://github.com/faucet-hq/faucet-stream/pull/506))
- *(rest,auth)* Enterprise HTTP auth & POST-search pagination gaps ([#505](https://github.com/faucet-hq/faucet-stream/pull/505))

## [1.4.4](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.4.3...faucet-source-rest-v1.4.4) - 2026-08-16

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.4.3](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.4.2...faucet-source-rest-v1.4.3) - 2026-08-15

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.4.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.4.1...faucet-source-rest-v1.4.2) - 2026-08-09

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.4.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.3.1...faucet-source-rest-v1.4.0) - 2026-07-31

### Bug Fixes

- Keep transform additions a minor release — pin touched crates to 1.x

### Features

- *(transforms)* [**breaking**] Hash / json_parse / coalesce / split / join, value_case title+capitalize, keys_case dot, stdout csv (#403–#409) — faucet-core 2.0.0 ([#418](https://github.com/faucet-hq/faucet-stream/pull/418))

## [1.3.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.3.0...faucet-source-rest-v1.3.1) - 2026-07-24

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.3.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.2.2...faucet-source-rest-v1.3.0) - 2026-07-17

### Bug Fixes

- Resolve #321 medium/low audit findings (quality/contract equality, CDC, pagination, serve, observability) ([#323](https://github.com/faucet-hq/faucet-stream/pull/323))
- Resolve #321 critical/high audit findings (exactly-once, cluster, transform-sql, compression) ([#322](https://github.com/faucet-hq/faucet-stream/pull/322))

### Features

- Connector conformance battery + tiers, FCP spec, sink-bound benchmark, sink config fixes ([#307](https://github.com/faucet-hq/faucet-stream/pull/307))

## [1.2.2](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.2.1...faucet-source-rest-v1.2.2) - 2026-07-10

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.1](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.2.0...faucet-source-rest-v1.2.1) - 2026-07-08

### Miscellaneous

- Updated the following local packages: faucet-core

## [1.2.0](https://github.com/faucet-hq/faucet-stream/compare/faucet-source-rest-v1.1.0...faucet-source-rest-v1.2.0) - 2026-06-22

### Bug Fixes

- Resolve all 18 Low reliability/data-integrity findings (F40–F57, #264) ([#267](https://github.com/faucet-hq/faucet-stream/pull/267))
- Resolve all Critical & High reliability/data-integrity findings ([#264](https://github.com/faucet-hq/faucet-stream/pull/264)) ([#265](https://github.com/faucet-hq/faucet-stream/pull/265))

### Documentation

- Extensive standardized READMEs for all crates + badge/category fixes ([#250](https://github.com/faucet-hq/faucet-stream/pull/250))
- *(readme)* Use `cargo add` for install examples (no pinned versions) ([#240](https://github.com/faucet-hq/faucet-stream/pull/240))

### Features

- Unified resilience policy (retry / circuit-breaker / poison-pill) ([#252](https://github.com/faucet-hq/faucet-stream/pull/252))
