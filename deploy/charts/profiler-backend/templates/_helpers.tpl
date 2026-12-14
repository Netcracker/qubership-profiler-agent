{{/* Base name */}}
{{- define "profiler-backend.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Fully qualified name */}}
{{- define "profiler-backend.fullname" -}}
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

{{/* Common labels; pass a dict with .root and .component */}}
{{- define "profiler-backend.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
{{ include "profiler-backend.selectorLabels" . }}
{{- end -}}

{{/* Selector labels (stable across upgrades); pass a dict with .root and .component */}}
{{- define "profiler-backend.selectorLabels" -}}
app.kubernetes.io/name: {{ include "profiler-backend.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{/* Container image reference */}}
{{- define "profiler-backend.image" -}}
{{- if .Values.image.registry -}}
{{- printf "%s/%s:%s" .Values.image.registry .Values.image.repository .Values.image.tag -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository .Values.image.tag -}}
{{- end -}}
{{- end -}}

{{/* Name of the Secret holding the S3 credentials */}}
{{- define "profiler-backend.s3SecretName" -}}
{{- if .Values.s3.auth.existingSecret -}}
{{- .Values.s3.auth.existingSecret -}}
{{- else -}}
{{- printf "%s-s3" (include "profiler-backend.fullname" .) -}}
{{- end -}}
{{- end -}}

{{/*
Which S3 gateway of the SeaweedFS subchart the endpoint points at: all-in-one,
s3 (standalone), filer, or empty when none can serve. See
profiler-backend.seaweedfsS3Address for the conditions and their order.
*/}}
{{- define "profiler-backend.seaweedfsGateway" -}}
{{- $sw := .Values.seaweedfs -}}
{{- if and (dig "allInOne" "enabled" false $sw) (dig "allInOne" "s3" "enabled" false $sw) -}}
all-in-one
{{- else if and (dig "filer" "enabled" false $sw) (dig "s3" "enabled" false $sw) -}}
s3
{{- else if and (dig "filer" "enabled" false $sw) (dig "filer" "s3" "enabled" false $sw) -}}
filer
{{- end -}}
{{- end -}}

{{/*
Name of the existing Secret that gives the selected gateway its S3 identities,
empty when it uses the generated ones. Only the all-in-one pod falls back to
the keys of the other two modes, in the order of all-in-one-deployment.yaml.
*/}}
{{- define "profiler-backend.seaweedfsConfigSecret" -}}
{{- $sw := .Values.seaweedfs -}}
{{- $gateway := include "profiler-backend.seaweedfsGateway" . -}}
{{- $allInOne := dig "allInOne" "s3" "existingConfigSecret" "" $sw -}}
{{- $standalone := dig "s3" "existingConfigSecret" "" $sw -}}
{{- $filer := dig "filer" "s3" "existingConfigSecret" "" $sw -}}
{{- if eq $gateway "all-in-one" -}}
{{- or $allInOne $standalone $filer "" -}}
{{- else if eq $gateway "s3" -}}
{{- $standalone | default "" -}}
{{- else if eq $gateway "filer" -}}
{{- $filer | default "" -}}
{{- end -}}
{{- end -}}

{{/*
Host and port of the Service in front of the SeaweedFS subchart's S3 gateway.
The subchart runs the gateway in one of three places, and each has its own
Service and port key:

  - the all-in-one pod (allInOne.enabled and allInOne.s3.enabled): the
    all-in-one Service on allInOne.s3.port, or s3.port when that is unset;
  - a standalone gateway (filer.enabled and s3.enabled): the s3 Service on
    s3.port;
  - the filer (filer.enabled and filer.s3.enabled): the s3 Service on
    filer.s3.port.

Both s3 Service modes need filer.enabled, which the subchart does not check:
the standalone gateway reaches its filer through the filer-client Service,
and the filer-hosted one runs in the filer pod, and both exist only with
filer.enabled.
The helper checks only that link; whether the filer reaches a master is the
subchart's configuration (master.enabled or global.seaweedfs.masterServer).

The order matches the subchart's templates: all-in-one-service.yml and
s3-service.yaml. The name mirrors the subchart's seaweedfs.fullname and
seaweedfs.componentName helpers, which are out of reach here because they read
the subchart's .Chart and .Values. Keep all of it in sync when the dependency
version changes.
*/}}
{{- define "profiler-backend.seaweedfsS3Address" -}}
{{- $sw := .Values.seaweedfs -}}
{{- $fullname := "" -}}
{{- if $sw.fullnameOverride -}}
{{- $fullname = $sw.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default "seaweedfs" $sw.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- $fullname = .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $fullname = printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- $standalonePort := dig "s3" "port" 8333 $sw -}}
{{- $suffix := "s3" -}}
{{- $port := $standalonePort -}}
{{- $gateway := include "profiler-backend.seaweedfsGateway" . -}}
{{- if eq $gateway "all-in-one" -}}
{{- $suffix = "all-in-one" -}}
{{- $port = dig "allInOne" "s3" "port" "" $sw | default $standalonePort -}}
{{- else if eq $gateway "filer" -}}
{{- $port = dig "filer" "s3" "port" 8333 $sw -}}
{{- else if not $gateway -}}
{{- fail "seaweedfs.enabled is set, but the subchart runs no S3 gateway: enable seaweedfs.allInOne.s3, or seaweedfs.filer with seaweedfs.s3 or seaweedfs.filer.s3, or set s3.endpoint" -}}
{{- end -}}
{{- printf "%s-%s:%v" ($fullname | trunc (int (sub 62 (len $suffix))) | trimSuffix "-") $suffix $port -}}
{{- end -}}

{{/*
Stop an upgrade that carries values from a chart version with the built-in
MinIO. Helm turns a subchart on unless its condition key is a boolean, and
`helm upgrade --reuse-values` drops this chart's seaweedfs defaults, so without
the second check such an upgrade installs SeaweedFS that nobody asked for.
*/}}
{{- define "profiler-backend.checkStorageValues" -}}
{{- if dig "enabled" false (.Values.minio | default dict) -}}
{{- fail "minio.* values are no longer supported: set s3.endpoint, or replace minio.enabled with seaweedfs.enabled (see \"Upgrade from the built-in MinIO\" in the chart README)" -}}
{{- end -}}
{{- if not (kindIs "bool" (get (.Values.seaweedfs | default dict) "enabled")) -}}
{{- fail "seaweedfs.enabled is not true or false, so Helm would install the SeaweedFS subchart: upgrade with --reset-then-reuse-values instead of --reuse-values, or set seaweedfs.enabled explicitly" -}}
{{- end -}}
{{- end -}}

{{/* Effective S3 endpoint: explicit value, or the SeaweedFS subchart */}}
{{- define "profiler-backend.s3Endpoint" -}}
{{- include "profiler-backend.checkStorageValues" . -}}
{{- if .Values.s3.endpoint -}}
{{- .Values.s3.endpoint -}}
{{- else if .Values.seaweedfs.enabled -}}
{{- printf "http://%s" (include "profiler-backend.seaweedfsS3Address" .) -}}
{{- else -}}
{{- fail "set s3.endpoint, or install the dev SeaweedFS subchart with seaweedfs.enabled=true" -}}
{{- end -}}
{{- end -}}

{{/* Headless service name (collector discovery + governing service) */}}
{{- define "profiler-backend.collectorHeadless" -}}
{{- printf "%s-collector-headless" (include "profiler-backend.fullname" .) -}}
{{- end -}}

{{/*
Gateway API parentRefs shared by HTTPRoute objects (04 §12; platform
convention set by PR #798). Blue/green (BGD2): when PEER_NAMESPACE is set,
the parentRef targets the edge-router Gateway in CONTROLLER_NAMESPACE
instead of the cluster's default external gateway.
*/}}
{{- define "gateway.parentRefs" -}}
{{- if (default "" .Values.PEER_NAMESPACE) -}}
- group: gateway.networking.k8s.io
  kind: Gateway
  name: edge-router
  namespace: {{ .Values.CONTROLLER_NAMESPACE | default "bluegreen-controller" }}
{{- else -}}
- group: gateway.networking.k8s.io
  kind: Gateway
  name: {{ .Values.GATEWAY_SYSTEM_NAME | default "default-external-gateway" }}
  namespace: {{ .Values.GATEWAY_SYSTEM_NAMESPACE | default "gateway-system" }}
{{- end -}}
{{- end -}}

{{/* Default query Ingress host, unless query.ingress.host is set explicitly.
Fails fast rather than render an invalid "…-query-." host when the platform
globals are absent (PR 708 review #11). */}}
{{- define "profiler-backend.queryIngressHost" -}}
{{- if .Values.query.ingress.host -}}
{{ .Values.query.ingress.host }}
{{- else if .Values.CLOUD_PUBLIC_HOST -}}
{{- printf "%s-query-%s.%s" (include "profiler-backend.fullname" .) (.Values.NAMESPACE | default .Release.Namespace) .Values.CLOUD_PUBLIC_HOST -}}
{{- else -}}
{{- fail "query.ingress is enabled but no host can be built: set query.ingress.host, or provide CLOUD_PUBLIC_HOST (the cluster public domain, injected on Qubership-managed clusters)" -}}
{{- end -}}
{{- end -}}

{{/* Default query HTTPRoute hostname, unless query.httpRoute.host is set
explicitly. Same fail-fast as the Ingress host above (PR 708 review #11). */}}
{{- define "profiler-backend.queryHttpRouteHost" -}}
{{- if .Values.query.httpRoute.host -}}
{{ .Values.query.httpRoute.host }}
{{- else if .Values.CLOUD_PUBLIC_HOST -}}
{{- printf "%s-query-%s.eg.%s" (include "profiler-backend.fullname" .) (.Values.NAMESPACE | default .Release.Namespace) .Values.CLOUD_PUBLIC_HOST -}}
{{- else -}}
{{- fail "query.httpRoute is enabled but no host can be built: set query.httpRoute.host, or provide CLOUD_PUBLIC_HOST (the cluster public domain, injected on Qubership-managed clusters)" -}}
{{- end -}}
{{- end -}}

{{/* Data of the shared ConfigMap: the S3 connection settings */}}
{{- define "profiler-backend.configData" -}}
s3-endpoint: {{ include "profiler-backend.s3Endpoint" . | quote }}
s3-bucket: {{ .Values.s3.bucket | quote }}
s3-path-prefix: {{ .Values.s3.pathPrefix | quote }}
{{- end -}}

{{/*
Pod annotation that rolls a long-running workload when its S3 settings change.
The process reads the ConfigMap env, the mounted key pair, and the CA bundle
only at startup. The content of an existing Secret is unknown at render time,
so a change there needs a manual restart.
*/}}
{{- define "profiler-backend.configChecksum" -}}
{{- $inputs := list (include "profiler-backend.configData" .) -}}
{{- if not .Values.s3.auth.existingSecret -}}
{{- $inputs = concat $inputs (list .Values.s3.auth.accessKey .Values.s3.auth.secretKey) -}}
{{- end -}}
{{- if not .Values.s3.tls.existingSecret -}}
{{- $inputs = append $inputs .Values.s3.tls.caCert -}}
{{- end -}}
checksum/config: {{ toJson $inputs | sha256sum }}
{{- end -}}

{{/*
S3 connection env shared by all three workloads: endpoint, bucket, and the
per-deployment key prefix, all from the ConfigMap (04 §6).
*/}}
{{- define "profiler-backend.s3ConfigEnv" -}}
- name: S3_ENDPOINT
  valueFrom:
    configMapKeyRef:
      name: {{ include "profiler-backend.fullname" . }}-config
      key: s3-endpoint
- name: S3_BUCKET
  valueFrom:
    configMapKeyRef:
      name: {{ include "profiler-backend.fullname" . }}-config
      key: s3-bucket
- name: S3_PATH_PREFIX
  valueFrom:
    configMapKeyRef:
      name: {{ include "profiler-backend.fullname" . }}-config
      key: s3-path-prefix
{{- end -}}

{{/*
S3 credential wiring shared by all three workloads: the Secret mounts as a
volume and the *_FILE envs point into it — the values never appear in the pod
spec (01-write-contract.md §9, 04 §6).
*/}}
{{- define "profiler-backend.s3CredentialEnv" -}}
- name: S3_ACCESS_KEY_FILE
  value: {{ printf "%s/access-key" .Values.s3.auth.mountPath }}
- name: S3_SECRET_KEY_FILE
  value: {{ printf "%s/secret-key" .Values.s3.auth.mountPath }}
{{- end -}}

{{- define "profiler-backend.s3CredentialMount" -}}
- name: s3-credentials
  mountPath: {{ .Values.s3.auth.mountPath }}
  readOnly: true
{{- end -}}

{{- define "profiler-backend.s3CredentialVolume" -}}
- name: s3-credentials
  secret:
    secretName: {{ include "profiler-backend.s3SecretName" . }}
{{- end -}}

{{/* Name of the Secret holding the S3 CA bundle */}}
{{- define "profiler-backend.s3TlsSecretName" -}}
{{- if .Values.s3.tls.existingSecret -}}
{{- .Values.s3.tls.existingSecret -}}
{{- else -}}
{{- printf "%s-s3-ca" (include "profiler-backend.fullname" .) -}}
{{- end -}}
{{- end -}}

{{/* "true" when a private CA bundle is configured, empty otherwise */}}
{{- define "profiler-backend.s3TlsEnabled" -}}
{{- if or .Values.s3.tls.caCert .Values.s3.tls.existingSecret -}}
true
{{- end -}}
{{- end -}}

{{/*
S3 TLS env shared by all three workloads: S3_CA_FILE points into the CA
volume when one is configured, S3_INSECURE_SKIP_VERIFY is the dev/smoke
escape hatch. Both default off — an https:// endpoint with a
publicly-trusted certificate needs neither.
*/}}
{{- define "profiler-backend.s3TlsEnv" -}}
{{- if eq (include "profiler-backend.s3TlsEnabled" .) "true" }}
- name: S3_CA_FILE
  value: {{ printf "%s/ca.crt" .Values.s3.tls.mountPath }}
{{- end }}
{{- if .Values.s3.tls.insecureSkipVerify }}
- name: S3_INSECURE_SKIP_VERIFY
  value: "true"
{{- end }}
{{- end -}}

{{- define "profiler-backend.s3TlsMount" -}}
{{- if eq (include "profiler-backend.s3TlsEnabled" .) "true" }}
- name: s3-ca
  mountPath: {{ .Values.s3.tls.mountPath }}
  readOnly: true
{{- end }}
{{- end -}}

{{- define "profiler-backend.s3TlsVolume" -}}
{{- if eq (include "profiler-backend.s3TlsEnabled" .) "true" }}
- name: s3-ca
  secret:
    secretName: {{ include "profiler-backend.s3TlsSecretName" . }}
{{- end }}
{{- end -}}

{{/*
Pod securityContext shared by all three workloads; pass a dict with .root and
.component (values key: collector, query, or maintain). fsGroup is what makes
a PVC (the collector's /data) writable by the non-root container — without it
the volume mounts owned by root and the container can't write to it. 65532 is
gcr.io/distroless/static-debian12:nonroot's built-in uid:gid (the image's
USER, apps/profiler-backend/Dockerfile) — keep this in sync with the
Dockerfile if that base image ever changes. Values overrides win over these
defaults; skip runAsUser/fsGroup on OpenShift, which assigns both from the
namespace's SCC range.
*/}}
{{- define "profiler-backend.podSecurityContext" -}}
{{- $override := deepCopy ((index .root.Values .component).securityContext | default dict) -}}
{{- $defaults := dict "seccompProfile" (dict "type" "RuntimeDefault") -}}
{{- if not (.root.Capabilities.APIVersions.Has "apps.openshift.io/v1") -}}
{{- $defaults = merge $defaults (dict "runAsUser" 65532 "fsGroup" 65532) -}}
{{- end -}}
{{- $merged := merge $override $defaults -}}
{{/* merge treats explicit "false" as unset, so runAsNonRoot needs its own pass */}}
{{- $_ := set $merged "runAsNonRoot" (ne ($override.runAsNonRoot | toString) "false") -}}
{{- toYaml $merged }}
{{- end -}}

{{/*
Container securityContext shared by all three workloads; pass a dict with
.root and .component. Values overrides win over these defaults.
*/}}
{{- define "profiler-backend.containerSecurityContext" -}}
{{- $override := deepCopy ((index .root.Values .component).containerSecurityContext | default dict) -}}
{{- $defaults := dict "allowPrivilegeEscalation" false "capabilities" (dict "drop" (list "ALL")) -}}
{{- toYaml (merge $override $defaults) }}
{{- end -}}

{{/* Extra env from a name → value map */}}
{{- define "profiler-backend.extraEnv" -}}
{{- range $name, $value := . }}
- name: {{ $name }}
  value: {{ $value | quote }}
{{- end }}
{{- end -}}

{{/*
The clean-tier duration thresholds shared by the collector's write-time
classification and the query's read pruning (01 §6.4). ONE values key renders
into BOTH workloads, so they can never drift — a collect/query mismatch
silently drops rows from /calls. Empty keeps the built-in tier-table defaults
(100ms,1s,10s) in both binaries, which are consistent by construction.
*/}}
{{- define "profiler-backend.durationThresholdsEnv" -}}
{{- with .Values.retention.durationThresholds }}
- name: PROFILER_DURATION_THRESHOLDS
  value: {{ . | quote }}
{{- end }}
{{- end -}}

{{/*
Env shared by both maintain modes: S3 + per-class retention TTLs (01 §9).
The TTL values mirror the tier table of 01 §6.4 (№10): thresholds classify at
the collector, these expire at the maintainer — override them together.
*/}}
{{- define "profiler-backend.maintainEnv" -}}
{{ include "profiler-backend.s3ConfigEnv" . }}
{{ include "profiler-backend.s3CredentialEnv" . }}
{{ include "profiler-backend.s3TlsEnv" . }}
- name: PROFILER_RETENTION_SHORT_CLEAN_TTL
  value: {{ .Values.retention.shortCleanTTL | quote }}
- name: PROFILER_RETENTION_NORMAL_CLEAN_TTL
  value: {{ .Values.retention.normalCleanTTL | quote }}
- name: PROFILER_RETENTION_LONG_CLEAN_TTL
  value: {{ .Values.retention.longCleanTTL | quote }}
- name: PROFILER_RETENTION_HUGE_CLEAN_TTL
  value: {{ .Values.retention.hugeCleanTTL | quote }}
- name: PROFILER_RETENTION_ANY_ERROR_TTL
  value: {{ .Values.retention.anyErrorTTL | quote }}
- name: PROFILER_RETENTION_CORRUPTED_TTL
  value: {{ .Values.retention.corruptedTTL | quote }}
- name: PROFILER_RETENTION_PODS_TTL
  value: {{ .Values.retention.podsTTL | quote }}
{{- include "profiler-backend.extraEnv" .Values.maintain.env }}
{{- end -}}
