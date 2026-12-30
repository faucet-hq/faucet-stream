{{/* Chart name */}}
{{- define "faucet-stream.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Fully qualified app name */}}
{{- define "faucet-stream.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "faucet-stream.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Common labels */}}
{{- define "faucet-stream.labels" -}}
helm.sh/chart: {{ include "faucet-stream.chart" . }}
{{ include "faucet-stream.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "faucet-stream.selectorLabels" -}}
app.kubernetes.io/name: {{ include "faucet-stream.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "faucet-stream.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "faucet-stream.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/* Image ref (repository:tag, tag defaults to appVersion) */}}
{{- define "faucet-stream.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag -}}
{{- printf "%s:%s" .Values.image.repository $tag -}}
{{- end -}}

{{/* Secret names */}}
{{- define "faucet-stream.envSecretName" -}}
{{- default (printf "%s-env" (include "faucet-stream.fullname" .)) .Values.secret.name -}}
{{- end -}}

{{- define "faucet-stream.historySecretName" -}}
{{- printf "%s-serve-history" (include "faucet-stream.fullname" .) -}}
{{- end -}}

{{- define "faucet-stream.authSecretName" -}}
{{- printf "%s-serve-auth" (include "faucet-stream.fullname" .) -}}
{{- end -}}

{{- define "faucet-stream.configMapName" -}}
{{- if .Values.pipelineConfig.existingConfigMap -}}
{{- .Values.pipelineConfig.existingConfigMap -}}
{{- else -}}
{{- printf "%s-config" (include "faucet-stream.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "faucet-stream.configFilePath" -}}
{{- printf "%s/%s" (.Values.pipelineConfig.mountPath | trimSuffix "/") .Values.pipelineConfig.fileName -}}
{{- end -}}

{{/*
Stable serve auth token: an explicit value wins; otherwise reuse the token
already stored in the auth Secret (so upgrades don't rotate it); otherwise mint
a fresh random one.
*/}}
{{/*
"true" when this render mints a new random token: token mode, no explicit token
or existingSecret, and no stored token found. `lookup` is empty under
`helm template` and client-side dry runs (Argo CD renders that way), so such a
renderer mints a new token on every sync.
*/}}
{{- define "faucet-stream.serveAuthTokenGenerated" -}}
{{- if and .Values.serve.enabled (eq .Values.serve.auth.mode "token") (not .Values.serve.auth.token) (not .Values.serve.auth.existingSecret) -}}
{{- $sec := (lookup "v1" "Secret" .Release.Namespace (include "faucet-stream.authSecretName" .)) -}}
{{- if not (and $sec (hasKey (default dict $sec.data) .Values.serve.auth.existingSecretKey)) -}}
true
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "faucet-stream.serveAuthToken" -}}
{{- if .Values.serve.auth.token -}}
{{- .Values.serve.auth.token -}}
{{- else -}}
{{- $sec := (lookup "v1" "Secret" .Release.Namespace (include "faucet-stream.authSecretName" .)) -}}
{{- if and $sec (hasKey (default dict $sec.data) .Values.serve.auth.existingSecretKey) -}}
{{- index $sec.data .Values.serve.auth.existingSecretKey | b64dec -}}
{{- else -}}
{{- randAlphaNum 40 -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
The salt mixed into the `checksum/serve-auth` pod annotation, so the
annotation never publishes a bare digest of a credential (pod annotations are
readable far more widely than Secrets). `serve.auth.checksumSalt` when set
(set it when rendering without cluster access, e.g. `helm template` / Argo
CD); else the salt stored in the auth Secret; else a fresh random one, kept in
the auth Secret. Memoised so every template of one render sees the same salt.
*/}}
{{- define "faucet-stream.serveAuthChecksumSalt" -}}
{{- if not (hasKey .Values.serve.auth "_checksumSalt") -}}
{{- $salt := .Values.serve.auth.checksumSalt -}}
{{- if not $salt -}}
{{- $sec := (lookup "v1" "Secret" .Release.Namespace (include "faucet-stream.authSecretName" .)) -}}
{{- if and $sec (hasKey (default dict $sec.data) "checksum-salt") -}}
{{- $salt = index $sec.data "checksum-salt" | b64dec -}}
{{- else -}}
{{- $salt = randAlphaNum 32 -}}
{{- end -}}
{{- end -}}
{{- $_ := set .Values.serve.auth "_checksumSalt" $salt -}}
{{- end -}}
{{- index .Values.serve.auth "_checksumSalt" -}}
{{- end -}}

{{/*
The `checksum/serve-auth` annotation value for `material` (the explicit token
or the rendered RBAC principal list): a salted digest, so a change rolls the
pods without exposing a guessable hash of the credential.
Usage: {{ include "faucet-stream.serveAuthChecksum" (dict "root" . "material" $m) }}
*/}}
{{- define "faucet-stream.serveAuthChecksum" -}}
{{- printf "%s\n%s" (include "faucet-stream.serveAuthChecksumSalt" .root) .material | sha256sum -}}
{{- end -}}

{{/*
Shared env block for every faucet pod. Renders user env, the chart Secret (if
created), and (for serve token auth) the auth token from its Secret.
Usage: {{- include "faucet-stream.env" . | nindent 12 }}
*/}}
{{/* The run-log spool volume for job / cronjob pods (#806). */}}
{{- define "faucet-stream.logSpoolVolume" -}}
{{- if .Values.otel.logs.enabled }}
- name: log-spool
  {{- if or .Values.otel.logs.buffer.persistence.enabled .Values.otel.logs.buffer.persistence.existingClaim }}
  persistentVolumeClaim:
    claimName: {{ .Values.otel.logs.buffer.persistence.existingClaim | default (printf "%s-logs" (include "faucet-stream.fullname" .)) }}
  {{- else }}
  emptyDir: {}
  {{- end }}
{{- end }}
{{- end -}}

{{- define "faucet-stream.logSpoolMount" -}}
{{- if .Values.otel.logs.enabled }}
- name: log-spool
  mountPath: {{ .Values.otel.logs.spoolDir }}
{{- end }}
{{- end -}}

{{- define "faucet-stream.env" -}}
{{- with .Values.env }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/*
envFrom sources: user-provided, plus the chart-managed Secret when enabled.
Usage: {{- include "faucet-stream.envFrom" . | nindent 12 }}
*/}}
{{- define "faucet-stream.envFrom" -}}
{{- $srcs := default (list) .Values.envFrom -}}
{{- if .Values.secret.create -}}
{{- $srcs = append $srcs (dict "secretRef" (dict "name" (include "faucet-stream.envSecretName" .))) -}}
{{- end -}}
{{- if $srcs }}
{{ toYaml $srcs }}
{{- end -}}
{{- end -}}

{{/*
Connector-verification initContainer. Runs `faucet schema source|sink <name>`
for every declared connector and fails pod startup if any is not compiled into
the image. No-op (renders nothing) when disabled or no connectors declared.
Usage: {{- include "faucet-stream.verifyInitContainer" . | nindent 8 }}
*/}}
{{- define "faucet-stream.verifyInitContainer" -}}
{{- if and .Values.connectors.verify.enabled (or .Values.connectors.sources .Values.connectors.sinks) }}
- name: verify-connectors
  image: {{ include "faucet-stream.image" . }}
  imagePullPolicy: {{ .Values.image.pullPolicy }}
  command:
    - /bin/sh
    - -c
    - |
      set -eu
      fail=0
      for s in {{ join " " .Values.connectors.sources | default "" }}; do
        if faucet schema source "$s" >/dev/null 2>&1; then
          echo "ok   source-$s"
        else
          echo "MISSING source-$s — not compiled into $(faucet --version)"; fail=1
        fi
      done
      for s in {{ join " " .Values.connectors.sinks | default "" }}; do
        if faucet schema sink "$s" >/dev/null 2>&1; then
          echo "ok   sink-$s"
        else
          echo "MISSING sink-$s — not compiled into $(faucet --version)"; fail=1
        fi
      done
      if [ "$fail" -ne 0 ]; then
        echo "one or more declared connectors are absent from image {{ include "faucet-stream.image" . }}" >&2
        echo "rebuild the image with those features (see Dockerfile / scripts/build-image.sh) or fix connectors: in values" >&2
        exit 1
      fi
      echo "all declared connectors present"
  securityContext:
    {{- toYaml .Values.securityContext | nindent 4 }}
  resources:
    requests: { cpu: 25m, memory: 32Mi }
    limits: { cpu: 250m, memory: 128Mi }
{{- end }}
{{- end -}}

{{/*
File-backed `faucet serve` features: values key → CLI flag, volume name and
mount directory. Each block is { enabled, content | existingConfigMap |
existingSecret, fileName }.
*/}}
{{- define "faucet-stream.serveFileFeatures" -}}
triggers: { flag: triggers, volume: serve-triggers, dir: /etc/faucet-triggers }
schedules: { flag: schedules, volume: serve-schedules, dir: /etc/faucet-schedules }
feeds: { flag: feeds, volume: serve-feeds, dir: /etc/faucet-feeds }
templatesSync: { flag: templates-sync, volume: serve-templates-sync, dir: /etc/faucet-templates-sync }
policy: { flag: policy, volume: serve-policy, dir: /etc/faucet-policy }
connectProviders: { flag: connect-providers, volume: serve-connect-providers, dir: /etc/faucet-connect-providers }
otel: { flag: otel-config, volume: serve-otel, dir: /etc/faucet-serve-otel }
{{- end -}}

{{- define "faucet-stream.serveFileConfigMapName" -}}
{{- printf "%s-%s" (include "faucet-stream.fullname" .root) .volume | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* A file block's content: a string verbatim, or a mapping rendered as YAML. */}}
{{- define "faucet-stream.serveFileContent" -}}
{{- if kindIs "string" . -}}
{{- . -}}
{{- else -}}
{{- toYaml . -}}
{{- end -}}
{{- end -}}

{{/* Extra volumes / mounts shared by the serve, job and cronjob pods. */}}
{{- define "faucet-stream.extraVolumes" -}}
{{- with .Values.extraVolumes }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{- define "faucet-stream.extraVolumeMounts" -}}
{{- with .Values.extraVolumeMounts }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/*
The serve Deployment's update strategy (#906): `serve.strategy` when set, else
Recreate for a single replica with a volume, so the new pod never needs the
old pod's volume (a ReadWriteOnce disk attaches to one node) and two servers
never share one SQLite file. Anything else keeps the RollingUpdate default.
*/}}
{{- define "faucet-stream.serveStrategy" -}}
{{- if .Values.serve.strategy -}}
{{- toYaml .Values.serve.strategy -}}
{{- else if include "faucet-stream.serveSingleWithVolume" . -}}
type: Recreate
{{- end -}}
{{- end -}}

{{/*
Several replicas (#1095): one ReadWriteOnce claim cannot follow pods to
different nodes, so every replica would be held on the node that has the disk.
*/}}
{{- define "faucet-stream.serveMultiReplica" -}}
{{- if or (gt (int .Values.serve.replicaCount) 1) .Values.serve.autoscaling.enabled -}}
true
{{- end -}}
{{- end -}}

{{/*
"true" when the chart creates the data-dir claim: persistence.enabled, no
existingClaim, and either one replica or a ReadWriteMany access mode.
*/}}
{{- define "faucet-stream.serveManagedClaim" -}}
{{- $p := .Values.serve.persistence -}}
{{- if and $p.enabled (not $p.existingClaim) (or (not (include "faucet-stream.serveMultiReplica" .)) (has "ReadWriteMany" $p.accessModes)) -}}
true
{{- end -}}
{{- end -}}

{{/* "true" when the data dir is a claim (the chart's or an existing one), not an emptyDir. */}}
{{- define "faucet-stream.serveDataClaim" -}}
{{- if or .Values.serve.persistence.existingClaim (include "faucet-stream.serveManagedClaim" .) -}}
true
{{- end -}}
{{- end -}}

{{/* "true" when persistence.enabled was set but several replicas made the data dir a per-pod emptyDir. */}}
{{- define "faucet-stream.serveClaimSkipped" -}}
{{- $p := .Values.serve.persistence -}}
{{- if and .Values.serve.enabled $p.enabled (not $p.existingClaim) (not (include "faucet-stream.serveManagedClaim" .)) -}}
true
{{- end -}}
{{- end -}}

{{- define "faucet-stream.serveSingleWithVolume" -}}
{{- if and (eq (int .Values.serve.replicaCount) 1) (not .Values.serve.autoscaling.enabled) (include "faucet-stream.serveDataClaim" .) -}}
true
{{- end -}}
{{- end -}}

{{- /* The NOTES submit command (#902): POST /v1/runs takes a JSON body. */}}
{{- define "faucet-stream.notesSubmit" }}
  jq -Rs '{config: ., config_format: "yaml"}' pipeline.yaml \
    | curl -sX POST localhost:{{ .port }}/v1/runs{{ if .auth }} -H "Authorization: Bearer $TOKEN"{{ end }} \
        -H 'Content-Type: application/json' --data-binary @-
  # → {"run_id": "…"}; follow it at /v1/runs/<run_id>
{{- end }}

{{/*
"true" when the serve run history survives a pod restart: postgres, or sqlite
on a persistent volume (without one the file sits on an emptyDir).
*/}}
{{- define "faucet-stream.durableHistory" -}}
{{- $h := include "faucet-stream.historyBackend" . -}}
{{- if or (eq $h "postgres") (and (eq $h "sqlite") (include "faucet-stream.serveDataClaim" .)) -}}
true
{{- end -}}
{{- end -}}

{{/*
serve.history.backend, lower-cased (validation.yaml refuses any other value).
Unset: read from serve.history.url with the server's own --history grammar
(case-sensitive postgres:// | postgresql:// | sqlite: | memory); with no url,
the server's default (#1049), a SQLite file in the data dir.
*/}}
{{- define "faucet-stream.historyBackend" -}}
{{- $h := .Values.serve.history -}}
{{- if $h.backend -}}
{{- $h.backend | toString | lower | trim -}}
{{- else if $h.url -}}
{{- $u := toString $h.url -}}
{{- if or (hasPrefix "postgres://" $u) (hasPrefix "postgresql://" $u) -}}
postgres
{{- else if hasPrefix "sqlite:" $u -}}
sqlite
{{- else if eq $u "memory" -}}
memory
{{- else -}}
{{- fail "cannot tell the history backend from serve.history.url (the server accepts postgres://, postgresql://, sqlite:<path> or memory); set serve.history.backend." -}}
{{- end -}}
{{- else if $h.existingSecret -}}
{{- fail "serve.history.existingSecret needs serve.history.backend (postgres or sqlite): the chart cannot read the secret to tell which history it names." -}}
{{- else -}}
sqlite
{{- end -}}
{{- end -}}

{{/*
The seconds a shutdown flag ends up with: the chart value, overridden by the
flag in serve.extraArgs (`--flag=N` or `--flag N`), else the server default.
Call with (list "--flag" value default extraArgs).
*/}}
{{- define "faucet-stream.graceArg" -}}
{{- $flag := index . 0 -}}
{{- $out := int (index . 2) -}}
{{- if index . 1 -}}{{- $out = int (index . 1) -}}{{- end -}}
{{- $args := index . 3 | default list -}}
{{- range $i, $a := $args -}}
{{- $s := toString $a -}}
{{- if hasPrefix (printf "%s=" $flag) $s -}}
{{- $out = int (trimPrefix (printf "%s=" $flag) $s) -}}
{{- else if and (eq $s $flag) (lt (add1 $i) (len $args)) -}}
{{- $out = int (index $args (add1 $i)) -}}
{{- end -}}
{{- end -}}
{{- $out -}}
{{- end -}}

{{/* "true" when serve.extraArgs already carries --flag, so the chart does not pass it twice. */}}
{{- define "faucet-stream.hasArg" -}}
{{- $flag := index . 0 -}}
{{- range (index . 1 | default list) -}}
{{- if or (eq (toString .) $flag) (hasPrefix (printf "%s=" $flag) (toString .)) -}}true{{- end -}}
{{- end -}}
{{- end -}}

{{/*
The backend an inline serve.history.url names, read with the server's own
--history grammar: "postgres", "sqlite" or "memory"; empty when there is no
inline url or it is not one the server accepts. The process picks its backend
from the url, so validation.yaml compares this with serve.history.backend and
with what a clustered deployment needs (#1168, R301).
*/}}
{{- define "faucet-stream.historyUrlBackend" -}}
{{- $u := toString (default "" .Values.serve.history.url) -}}
{{- if or (hasPrefix "postgres://" $u) (hasPrefix "postgresql://" $u) -}}
postgres
{{- else if hasPrefix "sqlite:" $u -}}
sqlite
{{- else if eq $u "memory" -}}
memory
{{- end -}}
{{- end -}}

{{/* "true" when serve.history.url reaches the pod through the chart's Secret:
     any url but memory, unless an existingSecret is given. */}}
{{- define "faucet-stream.historyUrlSecret" -}}
{{- if and .Values.serve.history.url (not .Values.serve.history.existingSecret) (ne (include "faucet-stream.historyBackend" .) "memory") -}}
true
{{- end -}}
{{- end -}}

{{/* The env var a named feed store's URL is read from: FAUCET_FEED_STORE_<NAME>. */}}
{{- define "faucet-stream.feedStoreEnv" -}}
{{- printf "FAUCET_FEED_STORE_%s" (. | toString | upper | replace "-" "_") -}}
{{- end -}}

{{/* "true" when the ingest routes have their own listener. */}}
{{- define "faucet-stream.feedsListen" -}}
{{- if and .Values.serve.enabled .Values.serve.feeds.listen.enabled -}}
true
{{- end -}}
{{- end -}}
