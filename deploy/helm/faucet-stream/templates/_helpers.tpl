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
The pod-annotation digest of rendered content (a ConfigMap, Secret or file set):
a digest over everything the pod mounts, salted per release, and independent of
the chart version. The chart and app version labels are removed from the text
first, so a chart-only upgrade does not restart pods; the salt (release
namespace, name and chart name) keeps the annotation from being a bare digest of
a secret's content (#1190 DIST-L5, L22).
Usage: {{ include "faucet-stream.contentChecksum" (dict "root" . "content" $text) }}
*/}}
{{- define "faucet-stream.contentChecksum" -}}
{{- $salt := printf "%s/%s/%s" .root.Release.Namespace .root.Release.Name .root.Chart.Name | sha256sum -}}
{{- $text := regexReplaceAll "(?m)^[ \t]*(helm\\.sh/chart|app\\.kubernetes\\.io/version):.*$" .content "" -}}
{{- printf "%s|%s" $salt $text | sha256sum -}}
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

{{/*
`<fullname>-<suffix>` that fits `max` characters by shortening the fullname and
keeping the suffix whole (#1168 R468, R469). Unchanged when it already fits.
Only for kinds with a real name limit (CronJob 52, Job 63, a Service 63, a
ConfigMap 63 for the serve file volumes, see `serveFileConfigMapName`): a name
accepted today is never renamed, so PVCs, Secrets and the other objects keep
their `<fullname>-<suffix>`.
Usage: {{ include "faucet-stream.childName" (dict "root" . "suffix" "cron" "max" 52) }}
*/}}
{{- define "faucet-stream.childName" -}}
{{- $keep := int (sub (int .max) (add (len .suffix) 1)) -}}
{{- printf "%s-%s" (include "faucet-stream.fullname" .root | trunc $keep | trimSuffix "-") .suffix -}}
{{- end -}}

{{/*
A serve file volume's ConfigMap name. The earlier chart named it
`<fullname>-<volume>` cut at 63 characters. That is a valid name, and it stays
exactly that unless the cut made two of this release's chart-owned serve files
share one name (a render-time duplicate-name error, so never accepted); only
those colliding names are shortened, keeping the suffix whole (#1168 R468).
*/}}
{{- define "faucet-stream.serveFileConfigMapName" -}}
{{- $full := include "faucet-stream.fullname" .root -}}
{{- $old := printf "%s-%s" $full .volume | trunc 63 | trimSuffix "-" -}}
{{- $same := 0 -}}
{{- $features := include "faucet-stream.serveFileFeatures" .root | fromYaml -}}
{{- range $key, $f := $features -}}
{{- $block := index $.root.Values.serve $key -}}
{{- if and $block.enabled $block.content (not $block.existingConfigMap) (not $block.existingSecret) -}}
{{- if eq (printf "%s-%s" $full $f.volume | trunc 63 | trimSuffix "-") $old -}}
{{- $same = add $same 1 -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if gt (int $same) 1 -}}
{{- include "faucet-stream.childName" (dict "root" .root "suffix" .volume "max" 63) -}}
{{- else -}}
{{- $old -}}
{{- end -}}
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
The serve Deployment's update strategy (#906, #1168 R312): `serve.strategy`
when set, else Recreate for every single, non-clustered replica, so the new pod
never needs the old pod's volume (a ReadWriteOnce disk attaches to one node)
and never runs beside the old server on one history (memory, SQLite or
Postgres without --cluster). A clustered server or several replicas keep the
RollingUpdate default.
*/}}
{{- define "faucet-stream.serveStrategy" -}}
{{- if .Values.serve.strategy -}}
{{- toYaml .Values.serve.strategy -}}
{{- else if include "faucet-stream.serveSingleNonCluster" . -}}
type: Recreate
{{- end -}}
{{- end -}}

{{/* "true" for one replica, no autoscaling and no --cluster. */}}
{{- define "faucet-stream.serveSingleNonCluster" -}}
{{- if and (eq (int .Values.serve.replicaCount) 1) (not .Values.serve.autoscaling.enabled) (not .Values.serve.cluster.enabled) -}}
true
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
{{- if or (eq $h "postgres") (and (eq $h "sqlite") (include "faucet-stream.serveDataClaim" .) (include "faucet-stream.historyOnMount" .)) -}}
true
{{- end -}}
{{- end -}}

{{/*
"true" when a SQLite `url` (sqlite:<path> or sqlite://<path>) names a file under
`mountPath`, the data volume (#1168 R313). A relative path resolves against the
working directory, which is the data mount (workingDir). `sqlite::memory:` is
never on the mount. Usage: include "faucet-stream.sqliteOnMount" (dict "url" $u "mountPath" $m)
*/}}
{{- define "faucet-stream.sqliteOnMount" -}}
{{- $p := toString .url -}}
{{- $p = trimPrefix "sqlite://" $p | trimPrefix "sqlite:" -}}
{{- $p = index (splitList "?" $p) 0 -}}
{{- $m := .mountPath | trimSuffix "/" -}}
{{- if and $p (not (hasPrefix ":memory:" $p)) (or (not (hasPrefix "/" $p)) (hasPrefix (printf "%s/" $m) $p)) -}}
true
{{- end -}}
{{- end -}}

{{/* "true" when the history file is on the data mount: no url (the default file), or a sqlite url under it. */}}
{{- define "faucet-stream.historyOnMount" -}}
{{- $u := toString (default "" .Values.serve.history.url) -}}
{{- if or (not $u) (not (hasPrefix "sqlite:" $u)) (include "faucet-stream.sqliteOnMount" (dict "url" $u "mountPath" .Values.serve.persistence.mountPath)) -}}
true
{{- end -}}
{{- end -}}

{{/*
Seconds the server may spend before its listener opens (#1168 R134): 300 for
the history connect and migrations, 120 per template-sync origin (the server's
INITIAL_TEMPLATE_SYNC_TIMEOUT, serial) and 60 of margin. Origins are counted
from inline serve.templatesSync.content; an existingConfigMap / existingSecret
cannot be read at render time, so it counts as 10 origins.
*/}}
{{- define "faucet-stream.startupBudgetSecs" -}}
{{- $ts := .Values.serve.templatesSync -}}
{{- $origins := 0 -}}
{{- if $ts.enabled -}}
{{- if or $ts.existingConfigMap $ts.existingSecret -}}
{{- $origins = 10 -}}
{{- else if $ts.content -}}
{{- $c := $ts.content -}}
{{- if kindIs "string" $c -}}{{- $c = fromYaml $c -}}{{- end -}}
{{- $origins = len (default list $c.origins) -}}
{{- end -}}
{{- end -}}
{{- add 300 (mul 120 $origins) 60 -}}
{{- end -}}

{{/* The startup probe's failureThreshold: ceil(budget / periodSeconds). */}}
{{- define "faucet-stream.startupThreshold" -}}
{{- $p := int (default 10 .Values.serve.startupProbe.periodSeconds) -}}
{{- $b := int (include "faucet-stream.startupBudgetSecs" .) -}}
{{- div (add $b (sub $p 1)) $p -}}
{{- end -}}

{{/*
The working directory of a faucet container: the data mount, set only when it
differs from the image's WORKDIR so a default install keeps its pod template
(#1168 R315). The literal must equal the Dockerfile's WORKDIR (a test pins it).
*/}}
{{- define "faucet-stream.workingDir" -}}
{{- $m := .Values.serve.persistence.mountPath | trimSuffix "/" -}}
{{- if ne $m "/var/lib/faucet" -}}
workingDir: {{ $m }}
{{- end -}}
{{- end -}}

{{/* The secret-files volume and mount shared by the serve, job and cronjob pods (#1168 R317). */}}
{{- define "faucet-stream.secretFilesVolume" -}}
{{- if .Values.secretFiles.enabled }}
- name: secret-files
  secret:
    secretName: {{ .Values.secretFiles.existingSecret | default (include "faucet-stream.envSecretName" .) }}
{{- end }}
{{- end -}}

{{- define "faucet-stream.secretFilesMount" -}}
{{- if .Values.secretFiles.enabled }}
- name: secret-files
  mountPath: {{ .Values.secretFiles.mountPath }}
  readOnly: true
{{- end }}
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

{{/*
Checksum of the chart-owned pipeline file: the content and file name only, never
the rendered object, whose labels carry the chart and app version. Hashing the
object renamed the Job (and re-ran it) on every chart upgrade (#1168 R310).
*/}}
{{- define "faucet-stream.pipelineConfigChecksum" -}}
{{- printf "%s\n%s" .Values.pipelineConfig.fileName (tpl (.Values.pipelineConfig.content | toString) .) | sha256sum -}}
{{- end -}}
