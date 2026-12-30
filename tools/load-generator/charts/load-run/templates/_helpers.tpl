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

{{/* Recursively reject inline S3 credentials under any env/extraEnv map or list. */}}
{{- define "load-run.checkEnvSecrets" -}}
{{- $secretNames := list "S3_ACCESS_KEY" "S3_SECRET_KEY" "ARTIFACTS_S3_ACCESS_KEY" "ARTIFACTS_S3_SECRET_KEY" -}}
{{- if kindIs "map" . -}}
  {{- range $k, $v := . -}}
    {{- if and (or (eq $k "env") (eq $k "extraEnv")) (kindIs "map" $v) -}}
      {{- range $ek, $ev := $v -}}
        {{- if and (has $ek $secretNames) (not (has (toString $ev) (list "" "<nil>"))) -}}
          {{- fail (printf "valuesSnapshot must not contain inline %s in %s; strip credentials with runner sanitize-values before installing load-run" $ek $k) -}}
        {{- end -}}
      {{- end -}}
    {{- else if and (or (eq $k "env") (eq $k "extraEnv")) (kindIs "slice" $v) -}}
      {{- range $item := $v -}}
        {{- if and (kindIs "map" $item) (has (toString (get $item "name")) $secretNames) (not (has (toString (get $item "value")) (list "" "<nil>"))) -}}
          {{- fail (printf "valuesSnapshot must not contain inline %s in %s; strip credentials with runner sanitize-values before installing load-run" (get $item "name") $k) -}}
        {{- end -}}
      {{- end -}}
    {{- else if or (kindIs "map" $v) (kindIs "slice" $v) -}}
      {{- include "load-run.checkEnvSecrets" $v -}}
    {{- end -}}
  {{- end -}}
{{- else if kindIs "slice" . -}}
  {{- range $item := . -}}
    {{- if or (kindIs "map" $item) (kindIs "slice" $item) -}}
      {{- include "load-run.checkEnvSecrets" $item -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}
