# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
#
# faucet-stream container image.
#
# Builds the `faucet` CLI/control-plane binary and ships it on a slim Debian
# runtime as a non-root user. Connectors are Rust *compile-time* features, so
# what a running image can do is fixed at build time — pick it here with the
# name-based build args below (mirrored by the Helm chart's `connectors:` block).
#
# Quick starts
# ------------
#   # Complete image — the CLI's `full` feature: every connector and every
#   # feature (serve, tenants, templates + sync, triggers, SQL/WASM transforms,
#   # OTLP, secret managers, …), plus the Oracle Instant Client the Oracle
#   # connectors load at run time.
#   # Heavy: bundled DuckDB (C++), wasmtime, librdkafka, Delta (~30-60 min).
#   docker build -t faucet:full .
#
#   # Lean image — only the connectors you name (skips DuckDB/Kafka/… natives).
#   docker build \
#     --build-arg SOURCES="rest,postgres,s3" \
#     --build-arg SINKS="bigquery,jsonl,stdout" \
#     -t faucet:rest-pg-s3 .
#
#   # Escape hatch — pass a raw cargo feature list verbatim.
#   docker build --build-arg FEATURES="observability,serve,source-rest,sink-file" -t faucet:min .
#
# Feature selection precedence (first match wins):
#   1. FEATURES set            -> used verbatim (with --no-default-features).
#   2. SOURCES/SINKS both empty -> DEFAULT_FEATURES (`full`: every feature).
#   3. otherwise               -> EXTRAS + source-<each SOURCES> + sink-<each SINKS>.
#
# ORACLE_CLIENT=auto (default) installs Oracle Instant Client exactly when the
# binary has an Oracle connector compiled in: the builder records that from the
# binary's own `faucet list` (has-oracle-connector) and the client stage reads
# it, so EXTRAS, FEATURES, SOURCES/SINKS and `full` all give the same answer
# without a second guess at the feature list. On amd64 and arm64 a build whose
# binary has an Oracle connector but whose client could not be fetched fails;
# `false` skips the client (the connector is then built but cannot connect),
# `true` forces it.
#
# This Dockerfile builds from the repository: its context is a checkout of the
# source tree (`COPY . .`), not the deploy bundle, which carries a copy of this
# file for reference only.

# Base images are pinned by digest (the tag stays for readability); Dependabot
# keeps the digests current. Change the Rust version by editing the builder's
# FROM line, which must match rust-toolchain.toml (scripts/test_dockerfile.py
# checks it; Dependabot ignores the `rust` image so both move together).
ARG ORACLE_CLIENT=auto

# --- feature selection knobs (see header) ---
# Declared before the first stage so every stage sees the same values.
# Comma-separated *short* connector names, e.g. SOURCES="rest,postgres,s3".
ARG SOURCES=""
ARG SINKS=""
# The complete set used when neither SOURCES nor SINKS is given: the CLI's
# `full` feature, which enables every feature in its manifest. Keep it exactly
# `full` — scripts/full-feature-coverage.py fails CI otherwise (#845).
ARG DEFAULT_FEATURES="full"
# Cargo profile of the binary: `dist` (thin LTO, what the release archives
# use), `release` (no LTO, fastest to link), or `release-lto` (fat LTO, about a
# quarter smaller; linking a full build that way needs more than 16 GB).
ARG CARGO_PROFILE="dist"
# Raw override — when set, wins over everything above.
ARG FEATURES=""

########################  builder  ########################
FROM rust:1.99.1-bookworm@sha256:e6f2cff35d0f309acf8433b4f05878ed77092602c5065cc81801177da0bb3a9c AS builder

ARG SOURCES
ARG SINKS
ARG DEFAULT_FEATURES
ARG CARGO_PROFILE
ARG FEATURES
# Non-connector features always compiled in for a selective (SOURCES/SINKS) build.
# Deliberately excludes the `source`/`sink`/`default` aggregates so a lean build
# stays lean. `state` = all state backends (memory+file are free; redis/postgres
# link a driver — drop it from EXTRAS if you don't need them).
#
# `triggers` here is the framework + the webhook trigger type only. The
# `object_arrival` and `queue_depth` watchers need `triggers-object-store` /
# `triggers-redis` / `triggers-kafka`, which pull heavy (and for Kafka, native)
# dependency trees — add them explicitly when a lean image needs them. The
# complete image below includes all three.
ARG EXTRAS="observability,state,transforms,compression,quality,contract,masking,cli-progress,mimalloc,serve,serve-ui,schedule,catalog,serve-history-postgres,serve-history-sqlite,notify,lineage,templates,mcp,triggers"

# Native build prerequisites: cmake + a C/C++ toolchain (bundled DuckDB, some
# -sys crates), OpenSSL/SASL/curl headers (librdkafka for the kafka feature).
RUN apt-get update && apt-get install -y --no-install-recommends \
        cmake build-essential pkg-config \
        libssl-dev libsasl2-dev libcurl4-openssl-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build
COPY . .

# Resolve the cargo feature list, then build. BuildKit cache mounts keep the
# cargo registry + target dir warm across builds; the finished binary is copied
# out of the (ephemeral) target cache so it survives into the runtime stage.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target,sharing=locked \
    set -eu; \
    if [ -n "${FEATURES}" ]; then \
        feats="${FEATURES}"; \
    elif [ -z "${SOURCES}" ] && [ -z "${SINKS}" ]; then \
        feats="${DEFAULT_FEATURES}"; \
    else \
        feats="${EXTRAS}"; \
        for s in $(echo "${SOURCES}" | tr ',' ' '); do [ -n "$s" ] && feats="${feats},source-${s}"; done; \
        for s in $(echo "${SINKS}"  | tr ',' ' '); do [ -n "$s" ] && feats="${feats},sink-${s}"; done; \
    fi; \
    echo "==> building faucet with features: ${feats}"; \
    cargo build --profile "${CARGO_PROFILE}" --locked -p faucet-cli \
        --no-default-features --features "${feats}"; \
    cp "/build/target/${CARGO_PROFILE}/faucet" /usr/local/bin/faucet; \
    # Strip debug symbols — on a full build (DuckDB + Kafka + every connector
    # statically linked) this removes 50-150MB from the shipped binary.
    strip --strip-all /usr/local/bin/faucet; \
    /usr/local/bin/faucet --version; \
    mkdir -p /usr/local/share/faucet; \
    if /usr/local/bin/faucet list | grep -qw oracle; then \
        touch /usr/local/share/faucet/has-oracle-connector; \
    fi

####################  oracle-client  ####################
# Oracle Instant Client (Basic Light), which the Oracle connectors load at run
# time through ODPI-C. Downloaded once per architecture, checksum-pinned, and
# pruned to the four libraries ODPI-C loads (~40 MiB compressed). Skipped with
# ORACLE_CLIENT=false, and under `auto` unless the builder found an Oracle
# connector in the binary it built (has-oracle-connector, from `faucet list`),
# so the decision follows what was compiled, not a guess at the feature names
# (#1168 R471). Instant Client is redistributable under the Oracle Free Use
# Terms and Conditions license.
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS oracle-client
ARG TARGETARCH
ARG ORACLE_CLIENT
ARG ORACLE_CLIENT_VERSION=23.26.2.0.0
ARG ORACLE_CLIENT_DIR=2326200
ARG ORACLE_CLIENT_SHA256_AMD64=c5e97765e633ad02597b8274c35efe5c10bd249a3285e34ee58fa7b318243225
ARG ORACLE_CLIENT_SHA256_ARM64=1de02a6d7a56cbbd5f6a4f6ddfc5b66340dc0cbf42b1e2ea80975f35c4c2ccd0
RUN --mount=type=bind,from=builder,source=/usr/local/share/faucet,target=/mnt/faucet-meta \
    set -eu; \
    mkdir -p /opt/oracle/instantclient; \
    if [ "${ORACLE_CLIENT}" = "false" ]; then exit 0; fi; \
    if [ "${ORACLE_CLIENT}" != "true" ] && [ ! -f /mnt/faucet-meta/has-oracle-connector ]; then \
        echo "==> no Oracle connector in the binary; skipping Oracle Instant Client"; exit 0; \
    fi; \
    case "${TARGETARCH}" in \
        amd64) arch=x64;   sum="${ORACLE_CLIENT_SHA256_AMD64}" ;; \
        arm64) arch=arm64; sum="${ORACLE_CLIENT_SHA256_ARM64}" ;; \
        *) if [ "${ORACLE_CLIENT}" = "true" ]; then \
               echo "no Oracle Instant Client for ${TARGETARCH}" >&2; exit 1; \
           fi; \
           echo "warning: no Oracle Instant Client for ${TARGETARCH}; Oracle connectors will not load" >&2; \
           exit 0 ;; \
    esac; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates curl unzip; \
    curl --proto '=https' --fail --silent --show-error --location --retry 3 --retry-delay 5 \
        --retry-all-errors --connect-timeout 20 --max-time 300 -o /tmp/ic.zip \
        "https://download.oracle.com/otn_software/linux/instantclient/${ORACLE_CLIENT_DIR}/instantclient-basiclite-linux.${arch}-${ORACLE_CLIENT_VERSION}.zip"; \
    echo "${sum}  /tmp/ic.zip" | sha256sum -c -; \
    unzip -q /tmp/ic.zip -d /tmp/ic; \
    for lib in libclntsh.so.23.1 libclntshcore.so.23.1 libnnz.so libociicus.so; do \
        cp -a "/tmp/ic/instantclient_"*"/${lib}" /opt/oracle/instantclient/; \
    done; \
    ln -s libclntsh.so.23.1 /opt/oracle/instantclient/libclntsh.so; \
    rm -rf /tmp/ic /tmp/ic.zip /var/lib/apt/lists/*

########################  runtime  ########################
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS runtime

LABEL org.opencontainers.image.title="faucet-stream" \
      org.opencontainers.image.description="Config-driven data-movement platform (faucet CLI + serve control plane)" \
      org.opencontainers.image.source="https://github.com/faucet-hq/faucet-stream" \
      org.opencontainers.image.url="https://faucet-hq.github.io/faucet-stream/" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0"

# Runtime shared libs the connectors dlopen/link against (TLS, SASL for Kafka).
# librdkafka/DuckDB are statically linked by their -sys crates, so no extra pkg.
# The Oracle client (plus the libaio it needs) goes in when the binary has an
# Oracle connector (ORACLE_CLIENT=auto) or when ORACLE_CLIENT=true.
# Every command is its own statement under `set -eu`: a failed `apt-get` in an
# `&&` list does not stop the shell, so the layer used to succeed without its
# packages (#1168 R182).
ARG ORACLE_CLIENT
ARG TARGETARCH
RUN --mount=type=bind,from=oracle-client,source=/opt/oracle/instantclient,target=/mnt/instantclient \
    --mount=type=bind,from=builder,source=/usr/local/share/faucet,target=/mnt/faucet-meta \
    set -eu; \
    pkgs="ca-certificates libssl3 libsasl2-2 zlib1g"; \
    oracle=false; \
    case "${ORACLE_CLIENT}" in \
        true) oracle=true ;; \
        false) ;; \
        auto|"") if [ -f /mnt/faucet-meta/has-oracle-connector ]; then oracle=true; fi ;; \
        *) echo "ORACLE_CLIENT must be auto, true or false, got '${ORACLE_CLIENT}'" >&2; exit 1 ;; \
    esac; \
    if [ "${oracle}" = true ] && [ ! -e /mnt/instantclient/libclntsh.so ]; then \
        case "${TARGETARCH}" in \
            amd64|arm64) \
                echo "error: the binary has an Oracle connector but no Oracle Instant Client was fetched for ${TARGETARCH}; set ORACLE_CLIENT=false to build without it" >&2; \
                exit 1 ;; \
        esac; \
        echo "warning: the binary has an Oracle connector but there is no Oracle Instant Client for '${TARGETARCH}'" >&2; \
        oracle=false; \
    fi; \
    if [ "${oracle}" = true ]; then pkgs="${pkgs} libaio1"; fi; \
    apt-get update; \
    apt-get install -y --no-install-recommends ${pkgs}; \
    rm -rf /var/lib/apt/lists/*; \
    if [ "${oracle}" = true ]; then \
        mkdir -p /opt/oracle/instantclient; \
        cp -a /mnt/instantclient/. /opt/oracle/instantclient/; \
        echo /opt/oracle/instantclient > /etc/ld.so.conf.d/oracle-instantclient.conf; \
        ldconfig; \
    fi; \
    groupadd --system --gid 65532 faucet; \
    useradd --system --uid 65532 --gid faucet \
        --home-dir /var/lib/faucet --create-home --shell /usr/sbin/nologin faucet

COPY --from=builder /usr/local/bin/faucet /usr/local/bin/faucet

USER 65532:65532
WORKDIR /var/lib/faucet

# Bind on all interfaces inside the container (k8s Service/probes reach it).
# `faucet serve` keeps its run history in $FAUCET_DATA_DIR/history.db unless
# --history says otherwise (#1049): mount a volume there to keep it.
ENV FAUCET_SERVE_LISTEN=0.0.0.0:8080 \
    FAUCET_LOG=info \
    FAUCET_DATA_DIR=/var/lib/faucet
VOLUME ["/var/lib/faucet"]
EXPOSE 8080

# Probes /healthz when the container runs `faucet serve`; any other command
# (a one-shot `run`) reports healthy, since it serves nothing. The script reads
# PID 1's arguments (the subcommand, and `--listen` over FAUCET_SERVE_LISTEN),
# see scripts/docker-healthcheck.sh (#1168 R470).
COPY --chmod=0755 scripts/docker-healthcheck.sh /usr/local/bin/faucet-healthcheck
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["faucet-healthcheck"]

ENTRYPOINT ["faucet"]
# Default: the HTTP control plane, which refuses to start without auth — pass
#   -e FAUCET_SERVE_AUTH_TOKEN=... (or --auth-config / the role tokens).
# Override for one-shot runs, e.g.
#   docker run --rm -v $PWD:/w -w /w faucet:full run pipeline.yaml
CMD ["serve"]
