#!/usr/bin/env bash
# The image's HEALTHCHECK (#1168 R470): probe /healthz when PID 1 is
# `faucet serve`, report healthy for anything else (a one-shot `run` serves
# nothing).
#
# PID 1's arguments are read from /proc/1/cmdline (NUL-separated;
# HEALTHCHECK_CMDLINE_FILE overrides the path, for tests). argv[0] and the
# global `--log-level` / `--log-format` options (separate value or `=value`)
# are skipped; the first argument left must be exactly `serve`, so a one-shot
# `run serve.yaml` is not probed. The port is the last `--listen` argument of
# the command (`--listen=HOST:PORT` or `--listen HOST:PORT`, the text after the
# last `:`, so `[::]:9000` works), else FAUCET_SERVE_LISTEN, else 8080.
set -u

file="${HEALTHCHECK_CMDLINE_FILE:-/proc/1/cmdline}"
argv=()
if [ -r "$file" ]; then
  while IFS= read -r -d '' arg || [ -n "$arg" ]; do
    argv+=("$arg")
  done <"$file"
fi

n=${#argv[@]}
i=1
sub=""
while [ "$i" -lt "$n" ]; do
  case "${argv[$i]}" in
    --log-level | --log-format) i=$((i + 2)) ;;
    --log-level=* | --log-format=*) i=$((i + 1)) ;;
    *)
      sub="${argv[$i]}"
      break
      ;;
  esac
done
[ "$sub" = serve ] || exit 0

listen="${FAUCET_SERVE_LISTEN:-}"
j=$((i + 1))
while [ "$j" -lt "$n" ]; do
  case "${argv[$j]}" in
    --listen=*) listen="${argv[$j]#--listen=}" ;;
    --listen)
      if [ $((j + 1)) -lt "$n" ]; then
        listen="${argv[$((j + 1))]}"
        j=$((j + 1))
      fi
      ;;
  esac
  j=$((j + 1))
done

port="${listen##*:}"
exec 3<>"/dev/tcp/127.0.0.1/${port:-8080}" || exit 1
printf 'GET /healthz HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3
head -n1 <&3 | grep -q ' 200 '
