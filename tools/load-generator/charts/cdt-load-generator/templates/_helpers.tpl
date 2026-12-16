{{/*
The container image: deployment.image when set (the chart 0.1.0 form),
otherwise image.repository:image.tag, the image CI publishes.
*/}}
{{- define "deployment.image" -}}
{{- if .Values.deployment.image -}}
{{- .Values.deployment.image -}}
{{- else -}}
{{- $image := .Values.image | default dict -}}
{{- $tag := required "image.tag is required when deployment.image is empty" $image.tag -}}
{{- /* A build number such as --set image.tag=123 arrives as a number: print
it as plain digits, not %!s(int64=123) or 2.0261215e+07. */ -}}
{{- if and (or (kindIs "int64" $tag) (kindIs "float64" $tag) (kindIs "int" $tag)) (eq (float64 $tag) (float64 (int64 $tag))) -}}
{{- $tag = int64 $tag -}}
{{- end -}}
{{- printf "%s:%v" (required "image.repository is required when deployment.image is empty" $image.repository) $tag -}}
{{- end -}}
{{- end -}}

{{/*
The run mode, checked: controlled (Deployment, scaled by the run
orchestrator) or constant (Job, fixed VUs for DURATION).
*/}}
{{- define "cdt-load-generator.mode" -}}
{{- $mode := .Values.mode | default "controlled" -}}
{{- if not (has $mode (list "controlled" "constant")) -}}
{{- fail (printf "mode %q is not one of controlled, constant" $mode) -}}
{{- end -}}
{{- $mode -}}
{{- end -}}

{{/*
The container environment as a map: deployment.env plus what the chart
derives from its other values. An explicit deployment.env entry wins.
*/}}
{{- define "cdt-load-generator.env" -}}
{{- $env := deepCopy (.Values.deployment.env | default dict) -}}
{{- if not $env.COLLECTOR_HOST -}}
{{- $_ := set $env "COLLECTOR_HOST" (printf "profiler-backend-collector-agent.%s.svc" .Release.Namespace) -}}
{{- end -}}
{{- $workload := .Values.workload | default dict -}}
{{- if and $workload.profile (not $env.WORKLOAD_PROFILE) -}}
{{- $_ := set $env "WORKLOAD_PROFILE" $workload.profile -}}
{{- end -}}
{{- /* Chart 0.1.0 defaulted PODS_PER_VU to 1, and releases without a
profile may rely on it. Keep it there only: a profile sets its own. */ -}}
{{- if not (or $env.WORKLOAD_PROFILE (hasKey $env "PODS_PER_VU")) -}}
{{- $_ := set $env "PODS_PER_VU" "1" -}}
{{- end -}}
{{- /* The chart mode decides the executor: a MODE in deployment.env must not
turn the Deployment into a constant run that restarts after every DURATION. */ -}}
{{- $mode := include "cdt-load-generator.mode" . -}}
{{- $_ := set $env "MODE" $mode -}}
{{- if eq $mode "constant" -}}
{{- /* dig keeps an explicit 0, which the scenario then rejects. */ -}}
{{- $_ := set $env "VUS" (toString (dig "vus" 1 (.Values.constant | default dict))) -}}
{{- end -}}
{{- /* Stringify the values before the YAML round trip: fromYaml would read
--set SEED=20261215 back as a float and print 2.0261215e+07, which no longer
matches the spec fingerprint. A whole number from a values file prints as
digits too. */ -}}
{{- range $key, $value := $env -}}
{{- if and (or (kindIs "int64" $value) (kindIs "float64" $value) (kindIs "int" $value)) (eq (float64 $value) (float64 (int64 $value))) -}}
{{- $_ := set $env $key (toString (int64 $value)) -}}
{{- else if not (kindIs "invalid" $value) -}}
{{- $_ := set $env $key (toString $value) -}}
{{- end -}}
{{- end -}}
{{- toYaml $env -}}
{{- end -}}

{{- define "ingress.host" -}}
{{- required "Ingress enabled, so host should be specified" (.Values.ingress | default dict).host -}}
{{- end -}}

{{/*
"true" when the chart renders the Ingress, else "". Chart 0.1.0 switched the
Ingress with grafanaDashboard.enabled and ignored ingress.enabled, which
defaulted to true. An upgrade with --reuse-values keeps those 0.1.0 values,
so while grafanaDashboard.enabled is set it decides, as it did in 0.1.0;
otherwise ingress.enabled does.
*/}}
{{- define "cdt-load-generator.ingress" -}}
{{- $legacy := .Values.grafanaDashboard -}}
{{- if and (kindIs "map" $legacy) (hasKey $legacy "enabled") -}}
{{- if $legacy.enabled }}true{{ end -}}
{{- else if (.Values.ingress | default dict).enabled -}}
true
{{- end -}}
{{- end -}}

{{/*
"true" when k6 pushes its metrics through Prometheus remote write, else "".
An explicit global.prometheusRW wins; when it is unset, a configured
endpoint turns remote write on. Chart 0.1.0 defaulted the flag to true, so a
release that set only the endpoint keeps exporting after an upgrade, and a
fresh install without an endpoint stays off.
*/}}
{{- define "cdt-load-generator.remoteWrite" -}}
{{- $flag := (.Values.global | default dict).prometheusRW -}}
{{- $url := ((.Values.deployment | default dict).envRW | default dict).K6_PROMETHEUS_RW_SERVER_URL -}}
{{- if kindIs "bool" $flag -}}
{{- if $flag -}}
{{- $_ := required "Prometheus remote write enabled, so server url should be specified" $url -}}
true
{{- end -}}
{{- else if $url -}}
true
{{- end -}}
{{- end -}}

{{/*
"true" when the chart renders the ServiceMonitor, else "". An explicit
serviceMonitor.enabled wins; when it is unset, the ServiceMonitor renders
only if the cluster serves monitoring.coreos.com/v1. Chart 0.1.0 always
rendered it, so its releases ran on clusters with the CRD and keep their
monitor after an upgrade, also with --reuse-values, where the
serviceMonitor map does not exist at all.
*/}}
{{- define "cdt-load-generator.serviceMonitor" -}}
{{- $flag := (.Values.serviceMonitor | default dict).enabled -}}
{{- if kindIs "bool" $flag -}}
{{- if $flag -}}true{{- end -}}
{{- else if .Capabilities.APIVersions.Has "monitoring.coreos.com/v1/ServiceMonitor" -}}
true
{{- end -}}
{{- end -}}

{{/*
The pod template shared by the Deployment (controlled mode) and the Job
(constant mode).
*/}}
{{- define "cdt-load-generator.podTemplate" -}}
metadata:
  labels:
    app.kubernetes.io/name: {{ .Values.global.name }}
spec:
  {{- if eq (include "cdt-load-generator.mode" .) "constant" }}
  restartPolicy: Never
  {{- end }}
  {{- with .Values.podSecurityContext }}
  securityContext:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.nodeSelector }}
  nodeSelector:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.tolerations }}
  tolerations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.affinity }}
  affinity:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  containers:
  - name: {{ .Values.global.name }}
    image: {{ include "deployment.image" . }}
    {{- with (.Values.image | default dict).pullPolicy }}
    imagePullPolicy: {{ . }}
    {{- end }}
    {{- with .Values.securityContext }}
    securityContext:
      {{- toYaml . | nindent 6 }}
    {{- end }}
    {{- with .Values.resources }}
    resources:
      {{- toYaml . | nindent 6 }}
    {{- end }}
    ports:
    - containerPort: {{ .Values.global.metricsPort }}
    - containerPort: {{ .Values.global.restPort }}
    env:
{{- range $key, $value := (include "cdt-load-generator.env" . | fromYaml) }}
    - name: {{ $key }}
      value: {{ $value | quote }}
{{- end }}
{{- if include "cdt-load-generator.remoteWrite" . }}
{{- range $key, $value := .Values.deployment.envRW }}
    - name: {{ $key }}
      value: {{ $value | quote }}
{{- end }}
{{- $root := . }}
{{- range $key, $value := .Values.deployment.secretEnvRW }}
    - name: {{ $key }}
      valueFrom:
        secretKeyRef:
          name: {{ $root.Values.global.name }}-secret
          key: {{ $key }}
{{- end }}
{{- end }}
    # Expose Pod Information to Containers Through Environment Variables
    - name: K8S_NAMESPACE
      valueFrom:
        fieldRef:
          fieldPath: metadata.namespace
    - name: K8S_POD
      valueFrom:
        fieldRef:
          fieldPath: metadata.name
{{- end -}}
