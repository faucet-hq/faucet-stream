#!/usr/bin/env bash
# Chaos-test `faucet serve` on a throwaway kind cluster (#908) and write a
# pass/fail report. Clustered (N replicas, Postgres history) and single-pod
# (SQLite on a volume) deployments are installed from the Helm chart and put
# through pod kills, a node stop, a full outage, a history-database outage,
# rolling restarts, a burst of runs and a run that keeps losing its pod.
#
#   scripts/chaos/run.sh                       # every scenario
#   scripts/chaos/run.sh --only kill-owner,history-outage
#   scripts/chaos/run.sh --image ghcr.io/faucet-hq/faucet-stream:1.15.0-core
#
# Options:
#   --image REF        image to test (default: chart appVersion, or its `-core` tag without restore)
#   --chart PATH|OCI   chart to install (default: deploy/helm/faucet-stream)
#   --replicas N       clustered replicas (default 2)
#   --only a,b         run only these scenarios (names in the report)
#   --out DIR          report directory (default ./chaos-report)
#   --keep-cluster     leave the kind cluster running afterwards
#
# Needs docker, kind, kubectl, helm, jq and curl. It uses its own kubeconfig, so
# your current kubectl context is never changed. Exit status: the number of
# failed scenarios.
set -uo pipefail
umask 077

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CHART="${ROOT}/deploy/helm/faucet-stream"
IMAGE=""
REPLICAS=2
ONLY=""
OUT="${PWD}/chaos-report"
KEEP=0
NS="faucet"
LEASE_TTL=30

while [ $# -gt 0 ]; do
  case "$1" in
    --image) IMAGE="$2"; shift 2 ;;
    --chart) CHART="$2"; shift 2 ;;
    --replicas) REPLICAS="$2"; shift 2 ;;
    --only) ONLY="$2"; shift 2 ;;
    --out) OUT="$2"; shift 2 ;;
    --keep-cluster) KEEP=1; shift ;;
    -h|--help) sed -n '2,24p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

for tool in docker kind kubectl helm jq curl openssl; do
  command -v "$tool" >/dev/null || { echo "missing tool: $tool" >&2; exit 2; }
done

WORK="$(mktemp -d)" || exit 2
CLUSTER="faucet-chaos-$(basename "$WORK" | tr -cd "[:alnum:]" | tr "[:upper:]" "[:lower:]")"
CLUSTER_STARTED=0
export KUBECONFIG="${WORK}/kubeconfig"
mkdir -p "$OUT"
RESULTS=()
START_TS=$(date +%s)

log() { printf '%s  %s\n' "$(date +%H:%M:%S)" "$*" >&2; }

cleanup() {
  if [ -f "${WORK}/port-forwards" ]; then
    while read -r p; do kill "$p" 2>/dev/null || true; done < "${WORK}/port-forwards"
  fi
  [ "$CLUSTER_STARTED" -eq 1 ] || return 0
  if [ "$KEEP" -eq 0 ]; then
    kind delete cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG" >/dev/null 2>&1
    rm -rf -- "$WORK"
  else
    log "cluster kept: KUBECONFIG=${KUBECONFIG} kubectl -n ${NS} get pods"
  fi
}
trap cleanup EXIT

k() { kubectl -n "$NS" "$@"; }

# ---------------------------------------------------------------- results ---

wanted() { [ -z "$ONLY" ] || [[ ",${ONLY}," == *",$1,"* ]]; }

record() { # name PASS|FAIL secs evidence
  RESULTS+=("$1|$2|$3|$4")
  log "$2  $1  ($3s)  $4"
}

run_scenario() { # name function
  local name="$1" fn="$2"
  wanted "$name" || return 0
  log "── ${name}"
  local t0 rc evidence
  # The previous scenario may leave pods not yet Ready again (a history outage).
  wait_all_ready || log "not every serve pod became Ready before ${name}"
  t0=$(date +%s)
  # Not a subshell: port-forwards a scenario opens must reach the cleanup trap.
  "$fn" > "${OUT}/${name}.log" 2>&1
  rc=$?
  evidence="$(tail -1 "${OUT}/${name}.log")"
  if [ "$rc" -eq 0 ]; then record "$name" PASS "$(( $(date +%s) - t0 ))" "$evidence"
  else
    record "$name" FAIL "$(( $(date +%s) - t0 ))" "$evidence"
    dump_pods "$name"
  fi
}

# Keep the evidence of a failed scenario: every serve pod's log (and the
# previous container's, after a restart) plus the namespace events.
dump_pods() {
  local dir="${OUT}/${1}-pods" p
  mkdir -p "$dir"
  for p in $(k get pod -l app.kubernetes.io/component=serve -o name 2>/dev/null); do
    p="${p#pod/}"
    serve_log "$p" > "${dir}/${p}.log"
    serve_log "$p" --previous > "${dir}/${p}.previous.log"
    [ -s "${dir}/${p}.previous.log" ] || rm -f "${dir}/${p}.previous.log"
  done
  k get events --sort-by=.lastTimestamp > "${dir}/events.txt" 2>&1
}

# ------------------------------------------------------------------ image ---

chart_app_version() {
  if [ -d "$CHART" ]; then sed -n 's/^appVersion: *"\{0,1\}\([^"]*\)"\{0,1\}/\1/p' "$CHART/Chart.yaml"
  else helm show chart "$CHART" | sed -n 's/^appVersion: *"\{0,1\}\([^"]*\)"\{0,1\}/\1/p'; fi
}

prepare_image() {
  if [ -z "$IMAGE" ]; then
    local tag
    tag="$(chart_app_version)"
    wanted restore || tag="${tag}-core"
    IMAGE="ghcr.io/faucet-hq/faucet-stream:${tag}"
  fi
  log "image: ${IMAGE}"
  if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
    docker pull -q "$IMAGE" >/dev/null 2>&1 || docker pull -q --platform linux/amd64 "$IMAGE" >/dev/null \
      || { echo "cannot pull ${IMAGE}" >&2; exit 2; }
  fi
  local host_arch img_arch
  host_arch="$(docker version -f '{{.Server.Arch}}')"
  img_arch="$(docker image inspect -f '{{.Architecture}}' "$IMAGE")"
  if [ "$host_arch" != "$img_arch" ]; then
    # An image without this node's architecture (releases up to 1.14.0 were
    # amd64-only) runs under the VM's emulation once it is labelled for it.
    log "image is ${img_arch}, nodes are ${host_arch}: wrapping it for emulation"
    printf 'FROM --platform=linux/%s %s\n' "$img_arch" "$IMAGE" > "${WORK}/Dockerfile"
    docker build -q --platform "linux/${host_arch}" -t faucet-chaos:local "$WORK" >/dev/null
    IMAGE="faucet-chaos:local"
  fi
}

# ---------------------------------------------------------------- cluster ---

create_cluster() {
  cat > "${WORK}/kind.yaml" <<'EOF'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
  - role: worker
  - role: worker
EOF
  if kind get clusters | grep -Fx "$CLUSTER" >/dev/null; then return 1; fi
  CLUSTER_STARTED=1
  kind create cluster --name "$CLUSTER" --config "${WORK}/kind.yaml" --kubeconfig "$KUBECONFIG" --wait 180s >/dev/null || return 1
  kind load docker-image "$IMAGE" --name "$CLUSTER" >/dev/null || return 1
  kubectl create namespace "$NS" >/dev/null
}

# Postgres runs on the control-plane node, so stopping a worker never takes
# the databases down with it.
deploy_postgres() {
  cat > "${WORK}/pg.yaml" <<'EOF'
apiVersion: apps/v1
kind: Deployment
metadata: { name: pg }
spec:
  selector: { matchLabels: { app: pg } }
  template:
    metadata: { labels: { app: pg } }
    spec:
      nodeSelector: { node-role.kubernetes.io/control-plane: "" }
      tolerations: [{ key: node-role.kubernetes.io/control-plane, operator: Exists, effect: NoSchedule }]
      containers:
        - name: pg
          image: postgres:16
          env: [{ name: POSTGRES_PASSWORD, value: pw }]
          readinessProbe: { exec: { command: [pg_isready, -U, postgres] }, periodSeconds: 2 }
---
apiVersion: v1
kind: Service
metadata: { name: pg }
spec: { selector: { app: pg }, ports: [{ port: 5432 }] }
EOF
  k apply -f "${WORK}/pg.yaml" >/dev/null
  k rollout status deploy/pg --timeout=300s >/dev/null
  psql postgres "CREATE DATABASE data"
  psql data "CREATE TABLE slow_out(id int PRIMARY KEY, v text); CREATE TABLE fast_out(id int PRIMARY KEY, v text); CREATE TABLE tick_log(ts text, fired text)"
  # slow_out is an upsert target, so its row count cannot show a run executing
  # twice. Every write is also logged with the writing pod's address, and
  # single_writer checks no two pods wrote it at overlapping times.
  psql data "CREATE TABLE slow_log(id int, client inet, at timestamptz);
    CREATE FUNCTION log_slow() RETURNS trigger LANGUAGE plpgsql AS \$\$
      BEGIN INSERT INTO slow_log VALUES (NEW.id, inet_client_addr(), clock_timestamp()); RETURN NEW; END \$\$;
    CREATE TRIGGER slow_log AFTER INSERT OR UPDATE ON slow_out FOR EACH ROW EXECUTE FUNCTION log_slow()"
  k create secret generic faucet-creds --from-literal=PGPASSWORD=pw --from-literal=CHAOS_PGPASSWORD=pw >/dev/null || return 1
  k create secret generic faucet-restore-vault \
    --from-literal=FAUCET_VAULT_KEY="$(openssl rand -hex 32)" >/dev/null || return 1
  k create secret generic faucet-restore-store \
    --from-literal=url='postgres://postgres:pw@pg:5432/rehearsal_feeds' >/dev/null
}

psql() { k exec deploy/pg -- psql -U postgres -d "$1" -v ON_ERROR_STOP=1 -tAq -c "$2"; }
sql() { psql data "$1"; }

reset_slow() { sql "TRUNCATE slow_out; TRUNCATE slow_log"; }

# Fails when two pods wrote slow_out over overlapping intervals: a reclaimed
# run may rewrite rows the dead owner wrote, but only after it stopped.
single_writer() {
  local overlap
  overlap="$(sql "WITH w AS (SELECT client, min(at) AS first, max(at) AS last FROM slow_log GROUP BY client)
    SELECT coalesce(string_agg(a.client || ' [' || a.first || ', ' || a.last || '] / ' || b.client || ' [' || b.first || ', ' || b.last || ']', '; '), '')
    FROM w a JOIN w b ON a.client < b.client AND a.first <= b.last AND b.first <= a.last")"
  [ -z "$overlap" ] || fail "two pods wrote the run at the same time: ${overlap}" || return 1
  [ "$(sql 'SELECT count(DISTINCT id) FROM slow_log')" = 600 ] || fail "$(sql 'SELECT count(DISTINCT id) FROM slow_log') distinct ids written" || return 1
}

writers() { sql "SELECT count(DISTINCT client) FROM slow_log"; }

fresh_history_db() {
  psql postgres "DROP DATABASE IF EXISTS faucet_history WITH (FORCE)" >/dev/null
  psql postgres "CREATE DATABASE faucet_history" >/dev/null
  k delete secret faucet-history --ignore-not-found >/dev/null
  k create secret generic faucet-history \
    --from-literal=FAUCET_SERVE_HISTORY='postgres://postgres:pw@pg:5432/faucet_history' >/dev/null
}

PG='postgres://postgres:${env:PGPASSWORD}@pg:5432/data'
# Submitted configs and templates read their own variable: the server marks
# every variable its --default-config reads as its own, so they can't share it.
PG_CALLER='postgres://postgres:${env:CHAOS_PGPASSWORD}@pg:5432/data'

pipeline_yaml() { # slow|fast
  local rows=100 table=fast_out sleep=""
  if [ "$1" = slow ]; then rows=600; table=slow_out; sleep=", LATERAL (SELECT pg_sleep(0.15) WHERE g > 0) s"; fi
  cat <<EOF
version: 1
name: $1
pipeline:
  source:
    type: postgres
    config:
      connection_url: "${PIPELINE_PG:-$PG}"
      query: "SELECT g AS id, md5(g::text) AS v FROM generate_series(1,${rows}) g${sleep}"
      batch_size: 50
  sink:
    type: postgres
    config:
      connection_url: "${PIPELINE_PG:-$PG}"
      table_name: ${table}
      column_mapping: auto_map
      write_mode: upsert
      key: [id]
EOF
}

values_cluster() {
  cat <<EOF
image: { repository: ${IMAGE%:*}, tag: "${IMAGE##*:}", pullPolicy: IfNotPresent }
connectors: { sources: [postgres], sinks: [postgres] }
envFrom: [{ secretRef: { name: faucet-creds } }]
serve:
  replicaCount: ${REPLICAS}
  cluster: { enabled: true${RESTORE_VAULT:-} }
  history: { backend: postgres, existingSecret: faucet-history }
  auth: { mode: token }
  extraArgs: [--allow-env=CHAOS_PGPASSWORD, "--lease-ttl-secs=${LEASE_TTL}"${RESTORE_ARGS:-}]
  podDisruptionBudget: { enabled: true }
  # Soft: a hard spread rule leaves a rolling update's surge pod with no
  # allowed node, and it stays Pending.
  topologySpreadConstraints:
    - maxSkew: 1
      topologyKey: kubernetes.io/hostname
      whenUnsatisfiable: ScheduleAnyway
      nodeTaintsPolicy: Honor
      labelSelector: { matchLabels: { app.kubernetes.io/component: serve } }
EOF
  if [ -n "${RESTORE_ARGS:-}" ]; then
    cat <<'EOF'
  feeds:
    stores: [{ name: rehearsal, existingSecret: faucet-restore-store }]
EOF
  fi
}

values_single() {
  cat <<EOF
image: { repository: ${IMAGE%:*}, tag: "${IMAGE##*:}", pullPolicy: IfNotPresent }
connectors: { sources: [postgres], sinks: [postgres] }
envFrom: [{ secretRef: { name: faucet-creds } }]
serve:
  history: { backend: sqlite }
  persistence: { enabled: true, size: 1Gi }
  auth: { mode: token }
  extraArgs: [--allow-env=CHAOS_PGPASSWORD, "--lease-ttl-secs=${LEASE_TTL}"]
job: { enabled: true }
pipelineConfig:
  create: true
  content: |
$(pipeline_yaml fast | sed 's/^/    /')
EOF
}

install() { # cluster|single
  "values_$1" > "${WORK}/values-$1.yaml"
  helm uninstall faucet -n "$NS" --kube-context "kind-${CLUSTER}" --wait >/dev/null 2>&1
  k delete pvc --all --ignore-not-found >/dev/null 2>&1
  helm upgrade --install faucet "$CHART" -n "$NS" --kube-context "kind-${CLUSTER}" \
    -f "${WORK}/values-$1.yaml" --wait --timeout 10m >/dev/null || return 1
  TOKEN="$(k get secret faucet-faucet-stream-serve-auth -o jsonpath='{.data.FAUCET_SERVE_AUTH_TOKEN}' | base64 -d)"
  INSTALLED_AT=$(date +%s)
  OUTAGES=()
}

# ------------------------------------------------------------------- API ---

# Ready serve pods that are not being deleted: a terminating pod still reads
# as Running, and a port-forward to it dies mid-scenario.
pods() {
  k get pod -l app.kubernetes.io/component=serve -o json \
    | jq -r '.items[] | select(.metadata.deletionTimestamp == null)
        | select(any(.status.conditions[]?; .type == "Ready" and .status == "True")) | .metadata.name' | sort
}

# Wait until every serve pod that is not being deleted is Ready (at least one).
wait_all_ready() {
  local all ready
  for _ in $(seq 1 180); do
    all="$(k get pod -l app.kubernetes.io/component=serve -o json \
      | jq '[.items[] | select(.metadata.deletionTimestamp == null)] | length')"
    ready="$(pods | grep -c . || true)"
    [ "${all:-0}" -gt 0 ] && [ "$ready" = "$all" ] && return 0
    sleep 1
  done
  return 1
}

port_for() {
  local pod="$1" output port
  output="$(mktemp "${WORK}/port.XXXXXX")" || return 1
  k port-forward "pod/${pod}" :8080 >"$output" 2>&1 &
  echo "$!" >> "${WORK}/port-forwards"
  for _ in $(seq 1 30); do
    port="$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\) -> 8080$/\1/p' "$output")"
    if [ -n "$port" ] && curl -s -o /dev/null "http://127.0.0.1:${port}/healthz"; then
      echo "$port"
      return 0
    fi
    sleep 0.3
  done
  cat "$output" >&2
  return 1
}

api() { local port="$1" path="$2"; shift 2; curl -s -m 20 "localhost:${port}${path}" -H "Authorization: Bearer ${TOKEN}" "$@"; }

submit() { # port slow|fast [idempotency-key]
  local body
  body="$(PIPELINE_PG="$PG_CALLER" pipeline_yaml "$2" | jq -Rs --arg k "${3:-}" '{config: ., config_format: "yaml"} + (if $k == "" then {} else {idempotency_key: $k} end)')"
  api "$1" /v1/runs -X POST -H 'Content-Type: application/json' --data-binary "$body"
}

run_id() { jq -r '.run_id // empty'; }
field() { api "$1" "/v1/runs/$2" | jq -r ".${3}"; }

owner_of() { # run id -> pod that last started it
  local id="$1" p t best="" best_t=""
  for p in $(pods); do
    t="$(serve_log "$p" | grep "serve_run_id=${id}" | grep 'pipeline run starting' | tail -1 | cut -c1-27)"
    if [ -n "$t" ] && [[ "$t" > "$best_t" ]]; then best="$p"; best_t="$t"; fi
  done
  echo "$best"
}

wait_owner() { local id="$1" o; for _ in $(seq 1 60); do o="$(owner_of "$id")"; [ -n "$o" ] && { echo "$o"; return 0; }; sleep 1; done; return 1; }

wait_terminal() { # port id timeout_secs; re-picks a pod if the port-forward dies
  local port="$1" s
  for _ in $(seq 1 "$3"); do
    s="$(field "$port" "$2" status 2>/dev/null)"
    case "$s" in
      completed|failed|cancelled) echo "$s"; return 0 ;;
      ""|null) port="$(any_port)" ;;
    esac
    sleep 1
  done
  echo "timeout (last status: ${s:-none})"; return 1
}

any_port() { port_for "$(pods | head -1)"; }

fail() { echo "FAIL: $*"; return 1; }

# A serve pod's log without colour codes.
serve_log() { k logs "$1" -c serve "${@:2}" 2>/dev/null | sed 's/\x1b\[[0-9;]*m//g'; }

# Whether a serve pod's log holds a line matching $2. Never `serve_log | grep -q`:
# grep -q exits on the first match, the writer dies of SIGPIPE, and pipefail
# turns every match into a failure (#1024).
serve_log_has() { local text; text="$(serve_log "$1")"; grep -q -- "$2" <<<"$text"; }

# -------------------------------------------------------------- scenarios ---

s_membership() { # #914 too: pods started together must not start degraded
  local p port body
  for p in $(pods); do
    port="$(port_for "$p")"
    body="$(curl -s "localhost:${port}/readyz")"
    [ "$(jq -r .cluster.instances <<<"$body")" = "$REPLICAS" ] || fail "${p}: ${body}" || return 1
    [ "$(jq -r .history_ok <<<"$body")" = true ] || fail "${p}: ${body}" || return 1
    if serve_log_has "$p" 'starting DEGRADED'; then fail "${p} started degraded (#914)"; return 1; fi
  done
  echo "every pod ready, ${REPLICAS} members, none started degraded"
}

s_kill_owner() {
  reset_slow
  local port id owner t0 st
  port="$(any_port)"; id="$(submit "$port" slow | run_id)"
  owner="$(wait_owner "$id")" || fail "no owner for ${id}" || return 1
  sleep 10
  k delete pod "$owner" --grace-period=0 --force >/dev/null 2>&1; t0=$(date +%s)
  sleep 5; port="$(any_port)"
  st="$(wait_terminal "$port" "$id" 300)"
  [ "$st" = completed ] || fail "status ${st}" || return 1
  [ "$(field "$port" "$id" attempt)" -ge 1 ] || fail "not reclaimed" || return 1
  [ "$(sql 'SELECT count(*) FROM slow_out')" = 600 ] || fail "rows $(sql 'SELECT count(*) FROM slow_out')" || return 1
  single_writer || return 1
  echo "owner killed; reclaimed and completed $(( $(date +%s) - t0 ))s later, 600 rows, $(writers) writers never concurrent"
}

s_cross_cancel() {
  reset_slow
  local id owner other port st before after
  port="$(any_port)"; id="$(submit "$port" slow | run_id)"
  owner="$(wait_owner "$id")" || return 1
  other="$(pods | grep -v "$owner" | head -1)"; port="$(port_for "$other")"
  sleep 8
  api "$port" "/v1/runs/${id}/cancel" -X POST -o /dev/null
  st="$(wait_terminal "$port" "$id" 60)"; before="$(sql 'SELECT count(*) FROM slow_out')"
  [ "$st" = cancelled ] || fail "status ${st}" || return 1
  sleep 10; after="$(sql 'SELECT count(*) FROM slow_out')"
  [ "$before" = "$after" ] || fail "rows grew after cancelled: ${before} -> ${after}" || return 1
  [ "$(field "$port" "$id" records_written)" = "$after" ] || fail "records_written disagrees with ${after} rows" || return 1
  echo "cancelled through the non-owner; ${after} rows, none after the status"
}

s_idempotency() {
  local a b key r1 r2 code
  a="$(port_for "$(pods | sed -n 1p)")"; b="$(port_for "$(pods | sed -n 2p)")"; key="chaos-$RANDOM$RANDOM"
  r1="$(submit "$a" fast "$key" | run_id)"; r2="$(submit "$b" fast "$key" | run_id)"
  [ -n "$r1" ] && [ "$r1" = "$r2" ] || fail "different runs: ${r1} ${r2}" || return 1
  code="$(PIPELINE_PG="$PG_CALLER" pipeline_yaml slow | jq -Rs --arg k "$key" '{config: ., config_format: "yaml", idempotency_key: $k}' \
    | curl -s -o /dev/null -w '%{http_code}' -X POST "localhost:${b}/v1/runs" -H "Authorization: Bearer ${TOKEN}" -H 'Content-Type: application/json' --data-binary @-)"
  [ "$code" = 409 ] || fail "reused key with another body: HTTP ${code}" || return 1
  echo "same key on both pods -> one run; different body -> 409"
}

s_node_stop() {
  reset_slow
  local port id owner node t0 st p nodes
  # The spread rule is soft, so earlier kills can leave every replica on one
  # node; move one off it before submitting, so a failure leaves no run behind.
  nodes="$(for p in $(pods); do k get pod "$p" -o jsonpath='{.spec.nodeName}'; echo; done | sort -u | grep -c .)"
  if [ "$nodes" -le 1 ]; then
    node="$(k get pod "$(pods | head -1)" -o jsonpath='{.spec.nodeName}')"
    k cordon "$node" >/dev/null
    k delete pod "$(pods | head -1)" --wait=false >/dev/null
    sleep 2; wait_all_ready; k uncordon "$node" >/dev/null
    nodes="$(for p in $(pods); do k get pod "$p" -o jsonpath='{.spec.nodeName}'; echo; done | sort -u | grep -c .)"
  fi
  [ "$nodes" -gt 1 ] || fail "every replica is on one node; stopping it leaves no survivor" || return 1
  port="$(any_port)"; id="$(submit "$port" slow | run_id)"
  owner="$(wait_owner "$id")" || return 1
  node="$(k get pod "$owner" -o jsonpath='{.spec.nodeName}')"
  sleep 8
  docker stop "$node" >/dev/null; t0=$(date +%s)
  local survivor; survivor="$(pods | grep -v "$owner" | head -1)"; port="$(port_for "$survivor")"
  st="$(wait_terminal "$port" "$id" 360)"
  docker start "$node" >/dev/null
  kubectl wait --for=condition=Ready node --all --timeout=300s >/dev/null
  k rollout status deploy/faucet-faucet-stream --timeout=600s >/dev/null
  [ "$st" = completed ] || fail "status ${st}" || return 1
  [ "$(sql 'SELECT count(*) FROM slow_out')" = 600 ] || fail "rows $(sql 'SELECT count(*) FROM slow_out')" || return 1
  single_writer || return 1
  echo "node ${node} stopped; run completed on the survivor $(( $(date +%s) - t0 ))s later, 600 rows, $(writers) writers never concurrent"
}

s_rolling_restart() {
  reset_slow
  local port id st
  port="$(any_port)"; id="$(submit "$port" slow | run_id)"
  wait_owner "$id" >/dev/null || return 1
  sleep 8
  k rollout restart deploy/faucet-faucet-stream >/dev/null
  k rollout status deploy/faucet-faucet-stream --timeout=600s >/dev/null
  port="$(any_port)"; st="$(wait_terminal "$port" "$id" 300)"
  [ "$st" = completed ] || fail "status ${st}" || return 1
  [ "$(sql 'SELECT count(*) FROM slow_out')" = 600 ] || fail "rows" || return 1
  single_writer || return 1
  echo "rolled every pod mid-run; run completed with 600 rows, $(writers) writers never concurrent"
}

s_all_pods() {
  reset_slow; sql "TRUNCATE fast_out"
  local port id q1 q2 st
  port="$(any_port)"; id="$(submit "$port" slow | run_id)"; q1="$(submit "$port" fast | run_id)"; q2="$(submit "$port" fast | run_id)"
  wait_owner "$id" >/dev/null || return 1
  local t0; t0=$(date +%s)
  k delete pod -l app.kubernetes.io/component=serve --grace-period=0 --force >/dev/null 2>&1
  k rollout status deploy/faucet-faucet-stream --timeout=600s >/dev/null
  OUTAGES+=("${t0} $(date +%s)")
  sleep 5; port="$(any_port)"
  for r in "$id" "$q1" "$q2"; do
    st="$(wait_terminal "$port" "$r" 360)"; [ "$st" = completed ] || fail "${r}: ${st}" || return 1
  done
  echo "every pod killed; the interrupted run and both queued runs completed"
}

s_history_outage() { # #905: readiness must see it; no run executes twice
  reset_slow
  local port id owner p st body down=0
  port="$(any_port)"; id="$(submit "$port" slow | run_id)"
  owner="$(wait_owner "$id")" || return 1
  local ports=(); for p in $(pods); do ports+=("$(port_for "$p")"); done
  local t0; t0=$(date +%s)
  psql postgres "ALTER DATABASE faucet_history ALLOW_CONNECTIONS false; SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'faucet_history'" >/dev/null
  for _ in $(seq 1 $((LEASE_TTL + 15))); do
    down=0
    for p in "${ports[@]}"; do
      body="$(curl -s -m 3 "localhost:${p}/readyz")"
      [ "$(jq -r .history_ok <<<"$body" 2>/dev/null)" = false ] && down=$((down + 1))
    done
    [ "$down" -eq "${#ports[@]}" ] && break
    sleep 1
  done
  [ "$down" -eq "${#ports[@]}" ] || { psql postgres "ALTER DATABASE faucet_history ALLOW_CONNECTIONS true" >/dev/null; fail "/readyz still history_ok on $(( ${#ports[@]} - down )) pod(s) (#905)"; return 1; }
  sleep 20
  psql postgres "ALTER DATABASE faucet_history ALLOW_CONNECTIONS true" >/dev/null
  OUTAGES+=("${t0} $(date +%s)")
  for p in "${ports[@]}"; do
    for _ in $(seq 1 60); do [ "$(curl -s -m 3 "localhost:${p}/readyz" | jq -r .history_ok 2>/dev/null)" = true ] && break; sleep 1; done
  done
  st="$(wait_terminal "${ports[0]}" "$id" 360)"
  [ "$st" = completed ] || fail "status ${st}" || return 1
  [ "$(sql 'SELECT count(*) FROM slow_out')" = 600 ] || fail "rows" || return 1
  single_writer || return 1
  serve_log_has "$owner" 'could not renew run leases' || fail "the owner never fenced itself" || return 1
  echo "every pod reported history_ok=false within the lease window; owner self-fenced; run completed, 600 rows, $(writers) writers never concurrent"
}

s_burst() {
  local ports=() p i ids=() ok=0 a=0 b=0 n start
  for p in $(pods); do ports+=("$(port_for "$p")"); done
  # Earlier scenarios ran fast runs on these pods too; count only this burst's.
  start="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  for i in $(seq 1 40); do ids+=("$(submit "${ports[$((i % ${#ports[@]}))]}" fast | run_id)"); done
  [ "$(printf '%s\n' "${ids[@]}" | grep -c .)" = 40 ] || fail "only $(printf '%s\n' "${ids[@]}" | grep -c .) of 40 accepted" || return 1
  for id in "${ids[@]}"; do
    [ "$(wait_terminal "${ports[0]}" "$id" 300)" = completed ] && ok=$((ok + 1))
  done
  [ "$ok" = 40 ] || fail "${ok} of 40 completed" || return 1
  for p in $(pods); do
    n="$(k logs "$p" -c serve --since-time="$start" | sed 's/\x1b\[[0-9;]*m//g' | grep -c 'invocation completed row=row-0 records_written=100' || true)"
    if [ "$a" -eq 0 ]; then a=$n; else b=$((b + n)); fi
  done
  [ $((a + b)) = 40 ] || fail "$((a + b)) invocations completed for 40 runs (${a}/${b} across pods)" || return 1
  echo "40 accepted, 40 completed once each; split ${a}/${b} across pods"
}

s_poison() {
  local port id owner st
  port="$(any_port)"; id="$(submit "$port" slow | run_id)"
  for _ in 1 2 3 4 5 6; do
    owner="$(wait_owner "$id")" || break
    k delete pod "$owner" --grace-period=0 --force >/dev/null 2>&1
    sleep $((LEASE_TTL + 10))
    port="$(any_port)"; st="$(field "$port" "$id" status)"
    [ "$st" = failed ] && break
  done
  st="$(wait_terminal "$port" "$id" 120)"
  [ "$st" = failed ] || fail "status ${st}" || return 1
  field "$port" "$id" error | grep -qi poison || fail "error: $(field "$port" "$id" error)" || return 1
  echo "failed as a poison run after $(field "$port" "$id" attempt) reclaims"
}

# A template that records the tick it ran for, on a schedule every 5 minutes
# (the shortest a schedule may tick). Counted from here by s_schedule.
setup_schedule() {
  local port tpl
  port="$(any_port)"
  tpl="$(cat <<EOF
kind: pipeline
version: 1
name: tick
params:
  tick: { type: string, required: true }
pipeline:
  source:
    type: postgres
    config:
      connection_url: "${PG_CALLER}"
      query: "SELECT to_char(now(), 'HH24:MI:SS') AS fired"
  transforms:
    - type: set
      config:
        values: { ts: "\${param.tick}" }
  sink:
    type: postgres
    config: { connection_url: "${PG_CALLER}", table_name: tick_log, column_mapping: auto_map }
EOF
)"
  api "$port" /v1/templates -X POST -H 'Content-Type: application/json' \
    --data-binary "$(jq -n --arg c "$tpl" '{config: $c}')" | jq -e '.version == 1' >/dev/null || return 1
  api "$port" /v1/schedules -X POST -H 'Content-Type: application/json' --data-binary \
    '{"name":"every-five","cron":"*/5 * * * *","template":{"id":"tick","version":"1","params":{"tick":"${schedule.tick}"}}}' \
    | jq -e '.name == "every-five"' >/dev/null || return 1
  INSTALLED_AT=$(date +%s)
  SCHEDULE_READY=1
}

s_schedule() { # once per tick across every replica, through everything above
  # Each row carries the tick it ran for. A tick may be missing only inside an
  # outage (no replica or no history), where catch-up runs just the latest one.
  local bin window ticks expected actual dupes missing excused="false" o
  [ "${SCHEDULE_READY:-0}" = 1 ] || fail "registering the tick template or its schedule failed" || return 1
  bin="date_bin('5 minutes', %s, TIMESTAMPTZ '2000-01-01')"
  window="ts::timestamptz > to_timestamp(${INSTALLED_AT}) AND ts::timestamptz < $(printf "$bin" 'now()')"
  ticks="generate_series($(printf "$bin" "to_timestamp(${INSTALLED_AT})") + interval '5 minutes', $(printf "$bin" 'now()') - interval '5 minutes', interval '5 minutes') m"
  for o in ${OUTAGES[@]+"${OUTAGES[@]}"}; do
    excused="${excused} OR m BETWEEN to_timestamp(${o% *}) - interval '5 minutes' AND to_timestamp(${o#* }) + interval '5 minutes'"
  done
  expected="$(sql "SELECT count(*) FROM ${ticks}")"
  [ "$expected" -gt 0 ] || fail "no 5-minute tick fell inside the run" || return 1
  actual="$(sql "SELECT count(*) FROM tick_log WHERE ${window}")"
  dupes="$(sql "SELECT coalesce(string_agg(ts || ' x' || n, ', '), '') FROM (SELECT ts, count(*) n FROM tick_log WHERE ${window} GROUP BY ts HAVING count(*) > 1) d")"
  [ -z "$dupes" ] || fail "a tick ran more than once: ${dupes}" || return 1
  missing="$(sql "SELECT coalesce(string_agg(to_char(m, 'HH24:MI'), ', '), '') FROM ${ticks} WHERE m NOT IN (SELECT ts::timestamptz FROM tick_log) AND NOT (${excused})")"
  [ -z "$missing" ] || fail "ticks never ran outside an outage: ${missing}" || return 1
  echo "${actual} scheduled runs over ${expected} five-minute ticks across ${REPLICAS} replicas, none twice"
}

restore_feed() {
  api "$1" /v1/feeds/restore-orders | jq -ce '.deliveries[] | select(.name == "warehouse")'
}

restore_wait() {
  local port="$1" position="$2" status="$3" view
  for _ in $(seq 1 90); do
    view="$(restore_feed "$port" 2>/dev/null)"
    if jq -e --argjson pos "$position" --arg status "$status" '
      .position == $pos and .status == $status and (.claim == null)
    ' <<<"$view" >/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo "delivery did not reach position $position with status $status: $view"
  return 1
}

restore_ingest() {
  local port="$1" token="$2" id="$3" seq="$4" value="$5"
  jq -cn --argjson id "$id" --arg v "$value" '{id:$id, v:$v}' \
    | curl --fail-with-body -sS -m 20 "http://localhost:${port}/v1/feeds/restore-orders/events" \
        -H "Authorization: Bearer ${token}" -H 'Content-Type: application/json' --data-binary @- \
    | jq -e --argjson seq "$seq" '.first_seq == $seq and .last_seq == $seq' >/dev/null
}

restore_stop() {
  k scale deploy/faucet-faucet-stream --replicas=0 >/dev/null || return 1
  if [ -n "$(k get pod -l app.kubernetes.io/component=serve -o name)" ]; then
    k wait --for=delete pod -l app.kubernetes.io/component=serve --timeout=120s >/dev/null
  fi
}

restore_bind_databases() {
  k create secret generic faucet-history \
    --from-literal="FAUCET_SERVE_HISTORY=postgres://postgres:pw@pg:5432/$1" \
    --dry-run=client -o yaml | k apply -f - >/dev/null || return 1
  k create secret generic faucet-restore-store \
    --from-literal="url=postgres://postgres:pw@pg:5432/$2" \
    --dry-run=client -o yaml | k apply -f - >/dev/null
}

restore_post() {
  api "$1" "$2" --fail-with-body -X POST -H 'Content-Type: application/json' --data-binary "$3"
}

restore_template() {
  local port="$1" id="$2" query="$3" doc
  doc="$(cat <<EOF
version: 1
kind: pipeline
name: $id
pipeline:
  source:
    type: postgres
    config:
      connection_url: "${PG_CALLER}"
      query: "$query"
  sink:
    type: postgres
    config:
      connection_url: "${PG_CALLER}"
      table_name: restore_runs
      column_mapping: auto_map
      write_mode: upsert
      key: [id]
EOF
)"
  restore_post "$port" /v1/templates "$(jq -cn --arg id "$id" --arg config "$doc" '{id:$id, config:$config}')" \
    | jq -e --arg id "$id" '.id == $id' >/dev/null
}

restore_tenant_fixtures() {
  local port="$1" secret
  secret="$(openssl rand -hex 24)" || return 1
  restore_post "$port" /v1/tenants '{"id":"restore-tenant"}' \
    | jq -e '.id == "restore-tenant"' >/dev/null || return 1
  restore_post "$port" /v1/tenants/restore-tenant/connections "$(jq -cn --arg token "$secret"     '{name:"fixture",provider:{type:"static",config:{token:$token}}}')" \
    | jq -e '.name == "fixture" and .status == "active"' >/dev/null || return 1
  restore_post "$port" /v1/schedules     '{"name":"restore-daily","tenants":["restore-tenant"],"cron":"0 0 * * *","paused":true,"template":{"id":"restore-marker","version":"1"}}' \
    | jq -e '.name == "restore-daily" and .paused == true' >/dev/null
}

s_restore() {
  local port token body started epoch now_epoch paused_at recovered_at
  local completed blocker pending sealed
  started="$(date +%s)"
  for database in rehearsal_history rehearsal_feeds restore_bookmarks; do
    psql postgres "CREATE DATABASE ${database}" >/dev/null || return 1
  done
  sql 'CREATE TABLE restore_out(id int PRIMARY KEY, v text); CREATE TABLE restore_runs(id int PRIMARY KEY, v text); CREATE TABLE restore_gate(id int); INSERT INTO restore_gate VALUES (2)' >/dev/null || return 1
  restore_stop || return 1
  restore_bind_databases rehearsal_history rehearsal_feeds || return 1
  REPLICAS=1 RESTORE_VAULT=', vaultKey: { existingSecret: faucet-restore-vault }' RESTORE_ARGS=', "--max-concurrent-runs=1"' values_cluster > "${WORK}/values-restore.yaml"
  helm uninstall faucet -n "$NS" --kube-context "kind-${CLUSTER}" --wait >/dev/null || return 1
  helm install faucet "$CHART" -n "$NS" --kube-context "kind-${CLUSTER}" \
    -f "${WORK}/values-restore.yaml" --wait --timeout 5m >/dev/null || return 1
  TOKEN="$(k get secret faucet-faucet-stream-serve-auth -o jsonpath='{.data.FAUCET_SERVE_AUTH_TOKEN}' | base64 -d)" || return 1
  port="$(any_port)" || return 1
  restore_template "$port" restore-marker "SELECT 1 AS id, 'marker'::text AS v" || return 1
  restore_template "$port" restore-blocker "SELECT id, 'blocker'::text AS v FROM restore_gate" || return 1
  restore_tenant_fixtures "$port" || return 1
  local tenant_runs=/v1/tenants/restore-tenant/templates
  completed="$(restore_post "$port" "$tenant_runs/restore-marker/runs" '{"version":"1"}' | run_id)" || return 1
  [ -n "$completed" ] && [ "$(wait_terminal "$port" "$completed" 60)" = completed ] || return 1
  local connection_sql="SELECT body::jsonb->>'sealed' FROM faucet_tenant_connections WHERE tenant = 'restore-tenant' AND name = 'fixture'"
  sealed="$(psql rehearsal_history "$connection_sql")" || return 1
  [ -n "$sealed" ] || return 1
  body="$(jq -Rs '{id:"restore-delivery", config:., config_format:"yaml", launch:true}' <<'EOF'
version: 1
kind: pipeline
name: restore-delivery
pipeline:
  source: { type: feed, config: { include_metadata: false } }
  sink:
    type: postgres
    config:
      connection_url: "postgres://postgres:${env:CHAOS_PGPASSWORD}@pg:5432/data"
      table_name: restore_out
      column_mapping: auto_map
      write_mode: upsert
      key: [id]
  state:
    type: postgres
    config:
      url: "postgres://postgres:${env:CHAOS_PGPASSWORD}@pg:5432/restore_bookmarks"
      ensure_table: true
tests:
  suite:
    auto: { defaults_baseline: true }
EOF
)"
  api "$port" /v1/templates -X POST -H 'Content-Type: application/json' --data-binary "$body" \
    | jq -e '.id == "restore-delivery"' >/dev/null || return 1
  api "$port" /v1/feeds -X POST -H 'Content-Type: application/json' --data-binary \
    '{"name":"restore-orders","store":"rehearsal","seal":true,"ingest":{"auth":{"tokens":"managed"}},"deliveries":[{"name":"warehouse","template":{"id":"restore-delivery","version":"1"},"flush":{"max_events":1,"min_interval":"0s"}}]}' \
    | jq -e '.feed.name == "restore-orders" or .name == "restore-orders"' >/dev/null || return 1
  token="$(api "$port" /v1/feeds/restore-orders/tokens -X POST -H 'Content-Type: application/json' \
    --data-binary '{"name":"restore-sender"}' | jq -er '.token')" || return 1

  restore_ingest "$port" "$token" 1 1 first || return 1
  restore_ingest "$port" "$token" 2 2 second || return 1
  restore_wait "$port" 3 ok || return 1
  local delivery=/v1/feeds/restore-orders/deliveries/warehouse
  api "$port" "$delivery/pause" -X POST -H 'Content-Type: application/json' --data-binary '{}' \
    | jq -e '.deliveries[] | select(.name == "warehouse" and .status == "paused")' >/dev/null || return 1
  restore_wait "$port" 3 paused || return 1
  restore_ingest "$port" "$token" 3 3 third || return 1
  local hold_app=faucet-restore-lock lock_ready
  k exec deploy/pg -- env "PGAPPNAME=$hold_app" psql -U postgres -d data -v ON_ERROR_STOP=1 \
    -c 'BEGIN; LOCK TABLE restore_gate IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(300); ROLLBACK;' \
    > "${WORK}/restore-lock.log" 2>&1 &
  local holder=$!
  for _ in $(seq 1 30); do
    lock_ready="$(sql "SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE a.application_name = '$hold_app' AND l.relation = 'restore_gate'::regclass AND l.granted)")"
    [ "$lock_ready" = t ] && break
    sleep 1
  done
  [ "$lock_ready" = t ] || return 1
  blocker="$(restore_post "$port" "$tenant_runs/restore-blocker/runs" '{"version":"1"}' | run_id)" || return 1
  [ -n "$blocker" ] && wait_owner "$blocker" >/dev/null || return 1
  pending="$(restore_post "$port" "$tenant_runs/restore-marker/runs" '{"version":"1"}' | run_id)" || return 1
  [ -n "$pending" ] && [ "$(field "$port" "$pending" status)" = pending ] || return 1
  k exec deploy/pg -- pg_dump -U postgres -Fc -t 'faucet_*' rehearsal_history > "${WORK}/restore-history.dump" || return 1
  k exec deploy/pg -- pg_dump -U postgres -Fc -t 'faucet_*' rehearsal_feeds > "${WORK}/restore-feeds.dump" || return 1
  k exec deploy/pg -- pg_dump -U postgres -Fc restore_bookmarks > "${WORK}/restore-bookmarks.dump" || return 1
  api "$port" "/v1/runs/$blocker/cancel" --fail-with-body -X POST >/dev/null || return 1
  [ "$(sql "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name = '$hold_app'")" = t ] || return 1
  wait "$holder" 2>/dev/null || true
  [ "$(wait_terminal "$port" "$blocker" 45)" = cancelled ] || return 1
  [ "$(wait_terminal "$port" "$pending" 60)" = completed ] || return 1

  api "$port" "$delivery/resume" -X POST | jq -e '.name == "restore-orders"' >/dev/null || return 1
  restore_ingest "$port" "$token" 4 4 fourth || return 1
  restore_ingest "$port" "$token" 5 5 fifth || return 1
  restore_wait "$port" 6 ok || return 1
  [ "$(sql "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM restore_out")" = "1:first,2:second,3:third,4:fourth,5:fifth" ] || return 1

  paused_at="$(date +%s)"
  restore_stop || return 1
  psql postgres 'CREATE DATABASE restored_history' >/dev/null || return 1
  k exec -i deploy/pg -- pg_restore -U postgres --exit-on-error -d restored_history < "${WORK}/restore-history.dump" || return 1
  psql postgres 'CREATE DATABASE restored_feeds' >/dev/null || return 1
  k exec -i deploy/pg -- pg_restore -U postgres --exit-on-error -d restored_feeds < "${WORK}/restore-feeds.dump" || return 1
  psql postgres 'CREATE DATABASE restored_bookmarks' >/dev/null || return 1
  k exec -i deploy/pg -- pg_restore -U postgres --exit-on-error -d restored_bookmarks < "${WORK}/restore-bookmarks.dump" || return 1
  local bookmark_sql="SELECT COALESCE(value->'data'->>'next', value->>'next') FROM faucet_state WHERE COALESCE(value->'data'->>'feed', value->>'feed') IS NOT NULL"
  [ "$(psql restored_bookmarks "$bookmark_sql")" = 3 ] || fail "restored bookmark did not retain position 3" || return 1
  [ "$(psql restore_bookmarks "$bookmark_sql")" = 6 ] || fail "live bookmark did not advance to position 6" || return 1
  [ "$(psql restored_history "SELECT status FROM faucet_serve_runs WHERE run_id = '$pending'")" = pending ] \
    || fail "saved run was not pending in restored history" || return 1
  [ "$(psql restored_history "$connection_sql")" = "$sealed" ] || fail "sealed connection changed in the restore" || return 1
  restore_bind_databases restored_history restored_feeds || return 1
  k scale deploy/faucet-faucet-stream --replicas="$REPLICAS" >/dev/null || return 1
  k rollout status deploy/faucet-faucet-stream --timeout=300s >/dev/null || return 1
  port="$(any_port)" || return 1
  restore_wait "$port" 3 paused || return 1
  epoch="$(restore_feed "$port" | jq -er '.epoch')" || return 1
  [ "$(psql restored_feeds 'SELECT count(*) FROM faucet_feed_events WHERE sealed')" = 3 ] \
    || fail "expected three sealed events in the restored feed store" || return 1
  api "$port" /v1/tenants/restore-tenant/connections/fixture --fail-with-body \
    | jq -e '.name == "fixture" and .status == "active"' >/dev/null || fail "restored connection was not active" || return 1
  api "$port" /v1/schedules/restore-daily --fail-with-body \
    | jq -e '.schedule | .name == "restore-daily" and .paused == true and .tenants == ["restore-tenant"]' >/dev/null \
    || fail "restored schedule lost its paused state or tenant" || return 1
  [ "$(field "$port" "$completed" status)" = completed ] || fail "restored run lost its completed status" || return 1
  api "$port" "/v1/runs/$blocker/cancel" --fail-with-body -X POST >/dev/null || return 1
  [ "$(wait_terminal "$port" "$pending" 150)" = completed ] || fail "restored pending run did not complete" || return 1

  api "$port" "$delivery/resume" -X POST | jq -e '.name == "restore-orders"' >/dev/null || return 1
  restore_wait "$port" 3 held || return 1
  [ "$(sql "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM restore_out")" = "1:first,2:second,3:third,4:fourth,5:fifth" ] \
    || fail "destination changed before an operator recovered the held delivery" || return 1
  now_epoch="$(api "$port" "$delivery/recover" --fail-with-body -X POST | jq -er 'select(.from == 3 and .to == 3) | .epoch')" \
    || fail "recovery did not keep the restored cursor at position 3" || return 1
  [ "$now_epoch" -gt "$epoch" ] || fail "recovery did not advance the delivery epoch" || return 1
  restore_wait "$port" 4 ok || return 1
  restore_ingest "$port" "$token" 4 4 fourth || return 1
  restore_ingest "$port" "$token" 5 5 fifth || return 1
  restore_ingest "$port" "$token" 6 6 sixth || return 1
  restore_wait "$port" 7 ok || return 1
  [ "$(sql "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM restore_out")" = "1:first,2:second,3:third,4:fourth,5:fifth,6:sixth" ] \
    || fail "destination did not contain the six expected rows" || return 1
  [ "$(psql restore_bookmarks "$bookmark_sql")" = 7 ] || fail "live bookmark did not reach position 7" || return 1
  recovered_at="$(date +%s)"
  echo "2 post-backup events replayed, 0 unrecoverable acknowledged events, 1 sealed backup event redelivered, 6 exact destination rows, cursor 7, $(( recovered_at - paused_at ))s recovery and $(( recovered_at - started ))s end to end"
}

s_single_kill() {
  reset_slow
  local port id st
  port="$(any_port)"; id="$(submit "$port" slow | run_id)"
  wait_owner "$id" >/dev/null || return 1
  sleep 8
  k delete pod -l app.kubernetes.io/component=serve --grace-period=0 --force >/dev/null 2>&1
  k rollout status deploy/faucet-faucet-stream --timeout=600s >/dev/null
  port="$(any_port)"; st="$(wait_terminal "$port" "$id" $((LEASE_TTL * 4)))"
  [ "$st" = failed ] || fail "status ${st}" || return 1
  echo "the interrupted run ended failed: $(field "$port" "$id" error)"
}

s_single_upgrade() { # #906: never two servers on one SQLite file
  local strategy max=0 n
  strategy="$(k get deploy faucet-faucet-stream -o jsonpath='{.spec.strategy.type}')"
  [ "$strategy" = Recreate ] || fail "strategy ${strategy}" || return 1
  k rollout restart deploy/faucet-faucet-stream >/dev/null
  sleep 2
  for _ in $(seq 1 120); do
    n="$(k get pod -l app.kubernetes.io/component=serve --no-headers 2>/dev/null | grep -c Running)"
    [ "$n" -gt "$max" ] && max=$n
    k rollout status deploy/faucet-faucet-stream --timeout=1s >/dev/null 2>&1 && break
    sleep 1
  done
  [ "$max" -le 1 ] || fail "${max} servers ran at once" || return 1
  echo "Recreate: at most one server at a time during the upgrade"
}

s_job_upgrade() { # #903
  local before after
  before="$(k get job -l app.kubernetes.io/component=run -o name)"
  helm upgrade faucet "$CHART" -n "$NS" --kube-context "kind-${CLUSTER}" -f "${WORK}/values-single.yaml" \
    --set-string 'job.podAnnotations.chaos=changed' --wait --timeout 10m >/dev/null || fail "helm upgrade failed" || return 1
  after="$(k get job -l app.kubernetes.io/component=run -o name)"
  [ "$before" != "$after" ] || fail "the Job was not replaced" || return 1
  echo "upgrade with a changed Job replaced ${before#job.batch/} with ${after#job.batch/}"
}

# ----------------------------------------------------------------- report ---

write_report() {
  local pass=0 failed=0 r
  for r in "${RESULTS[@]:-}"; do [ -z "$r" ] && continue; [[ "$r" == *"|PASS|"* ]] && pass=$((pass + 1)) || failed=$((failed + 1)); done
  {
    echo "# faucet serve chaos report"
    echo
    echo "- image: \`${IMAGE}\`  ·  chart: \`${CHART#"$ROOT"/}\`  ·  replicas: ${REPLICAS}  ·  lease TTL: ${LEASE_TTL}s"
    echo "- started $(date -r "$START_TS" '+%Y-%m-%d %H:%M' 2>/dev/null || date -d "@$START_TS" '+%Y-%m-%d %H:%M'), took $(( ($(date +%s) - START_TS) / 60 )) min"
    echo "- **${pass} passed, ${failed} failed**"
    echo
    echo "| Scenario | Result | Time | Evidence |"
    echo "|---|---|---|---|"
    for r in "${RESULTS[@]:-}"; do
      [ -z "$r" ] && continue
      IFS='|' read -r n s t e <<<"$r"
      echo "| ${n} | ${s} | ${t}s | ${e//|//} |"
    done
  } > "${OUT}/chaos-report.md"
  printf '%s\n' "${RESULTS[@]:-}" | jq -R 'select(length > 0) | split("|") | {scenario: .[0], result: .[1], seconds: (.[2] | tonumber), evidence: .[3]}' \
    | jq -s --arg image "$IMAGE" --argjson replicas "$REPLICAS" '{image: $image, replicas: $replicas, scenarios: .}' > "${OUT}/chaos-report.json"
  cat "${OUT}/chaos-report.md"
  return "$failed"
}

# ------------------------------------------------------------------- main ---

prepare_image
log "creating kind cluster ${CLUSTER}"
create_cluster || exit 2
deploy_postgres || exit 2

log "installing ${REPLICAS} clustered replicas"
fresh_history_db
if install cluster; then
  wanted schedule && { setup_schedule || log "registering the tick template or its schedule failed"; }
  run_scenario membership s_membership
  run_scenario kill-owner s_kill_owner
  run_scenario cross-cancel s_cross_cancel
  run_scenario idempotency s_idempotency
  run_scenario node-stop s_node_stop
  run_scenario rolling-restart s_rolling_restart
  run_scenario all-pods s_all_pods
  run_scenario history-outage s_history_outage
  run_scenario burst s_burst
  run_scenario poison s_poison
  run_scenario schedule s_schedule
  run_scenario restore s_restore
else
  record install-cluster FAIL 0 "helm install of the clustered deployment failed"
fi

if wanted single-kill || wanted single-upgrade || wanted job-upgrade; then
  log "installing a single pod with SQLite on a volume"
  if install single; then
    run_scenario single-kill s_single_kill
    run_scenario single-upgrade s_single_upgrade
    run_scenario job-upgrade s_job_upgrade
  else
    record install-single FAIL 0 "helm install of the single-pod deployment failed"
  fi
fi

write_report
exit $?
