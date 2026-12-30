#!/usr/bin/env bash
# Smoke-test a built faucet image (#1168 R178).
#
#   image-smoke.sh <image> <profile> <arch>
#
# <image> is whatever will be published: a locally loaded tag for a build-only
# run, or `repo@sha256:...` pulled from the registry for a push run, so the
# image tested is the digest that is later tagged. Smoke inputs live under
# $SMOKE_DIR (default: a fresh temp dir), never in the build context.
#
# Every container run is bounded (TIMEOUT_CMD, default `timeout`): a hung
# container fails the step instead of holding the runner for hours.
set -euo pipefail

img="${1:?image}"
profile="${2:?profile}"
arch="${3:?architecture}"
timeout_cmd="${TIMEOUT_CMD:-timeout}"
limit="${SMOKE_TIMEOUT_SECS:-180}"
work="${SMOKE_DIR:-$(mktemp -d)}"
mkdir -p "$work"

drun() { "$timeout_cmd" --kill-after=10 "$limit" docker run --rm "$@"; }

drun "$img" --version
drun "$img" list >"$work/list.txt"

if [ "$profile" = full ]; then
  # A sample of what #845 found missing from the old :full image.
  drun "$img" schema transform sql >/dev/null
  drun "$img" schema transform wasm >/dev/null
  drun "$img" schema templates-sync >/dev/null
  grep -qw oracle "$work/list.txt"
  printf '%s\n' \
    'version: 1' \
    'name: oracle-client-smoke' \
    'pipeline:' \
    '  source:' \
    '    type: oracle' \
    '    config: { host: 127.0.0.1, port: 1, service_name: X, username: u, password: p, query: "SELECT 1 FROM DUAL" }' \
    '  sink: { type: stdout, config: {} }' >"$work/oracle.yaml"
  # The run must fail the way an unreachable Oracle does: a non-zero exit that
  # is not a timeout or a kill, an ORA-/DPI- error from the client library, and
  # no sign the client failed to load or the binary crashed.
  set +e
  out="$(drun -v "$work:/smoke:ro" "$img" run --no-env-file /smoke/oracle.yaml 2>&1)"
  status=$?
  set -e
  echo "$out" | tail -5
  if [ "$status" -eq 0 ]; then
    echo "::error::the Oracle probe succeeded, so no Oracle connection was ever attempted"
    exit 1
  fi
  if [ "$status" -eq 124 ] || [ "$status" -eq 137 ]; then
    echo "::error::the Oracle probe was killed or timed out (exit $status)"
    exit 1
  fi
  if grep -qE 'DPI-1047|DPI-1072' <<<"$out"; then
    echo "::error::the Oracle client did not load in full"
    exit 1
  fi
  if grep -qE 'panicked at|SIGSEGV' <<<"$out"; then
    echo "::error::the Oracle probe crashed"
    exit 1
  fi
  grep -qE "ORA-|DPI-" <<<"$out" \
    || { echo "::error::no Oracle error came back, so the client was never exercised"; exit 1; }
fi

got="$(docker image inspect -f '{{.Architecture}}' "$img")"
if [ "$got" != "$arch" ]; then
  echo "::error::$img is $got, expected $arch"
  exit 1
fi
raw="$(docker image inspect -f '{{.Size}}' "$img")"
echo "| ${profile} | ${arch} | $((raw / 1048576)) MiB |" | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
echo "smoke-tested ${img}"
