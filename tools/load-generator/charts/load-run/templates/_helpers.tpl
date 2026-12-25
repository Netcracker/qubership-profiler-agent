{{/* The release's resources share one name: load-run-<testid>. */}}
{{- define "load-run.name" -}}
{{- $id := required "testid is required: the test ID of the run" .Values.testid -}}
{{- if not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $id) -}}
{{- fail (printf "testid %q must be a DNS label: lowercase letters, digits, and hyphens" $id) -}}
{{- end -}}
{{- printf "load-run-%s" $id | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "load-run.labels" -}}
app.kubernetes.io/name: load-run
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
load-generator/testid: {{ .Values.testid | quote }}
{{- end -}}

{{- define "load-run.image" -}}
{{- .Values.image.ref | default (printf "%s:%s" .Values.image.repository .Values.image.tag) -}}
{{- end -}}
