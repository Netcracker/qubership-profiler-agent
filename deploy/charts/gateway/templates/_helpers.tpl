{{- define "gateway.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "gateway.fullname" -}}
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

{{/* diag-bootstrap.sh rewrites esc-static-service in any host it is given. */}}
{{- define "gateway.serviceName" -}}
{{- $name := default (include "gateway.fullname" .) .Values.serviceName -}}
{{- if contains "esc-static-service" $name -}}
{{- fail (printf "serviceName %q contains \"esc-static-service\", which diag-bootstrap.sh rewrites to esc-collector-service; choose another name, esc-collector-service is allowed" $name) -}}
{{- end -}}
{{- $name -}}
{{- end -}}

{{- define "gateway.selectorLabels" -}}
app.kubernetes.io/name: {{ include "gateway.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "gateway.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- with .Chart.AppVersion }}
app.kubernetes.io/version: {{ . | quote }}
{{- end }}
app.kubernetes.io/component: gateway
{{ include "gateway.selectorLabels" . }}
{{- end -}}

{{- define "gateway.image" -}}
{{- with .Values.image -}}
{{- if .digest -}}
{{- printf "%s@%s" .repository .digest -}}
{{- else if .tag -}}
{{- printf "%s:%s" .repository (toString .tag) -}}
{{- else -}}
{{- fail "set image.tag (such as 1.5.0) or image.digest (such as sha256:<hex>); the chart has no default tag" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Receiver config and ports of each trace protocol, with diag-proxy's port names. */}}
{{- define "gateway.protocols" -}}
otlp:
  receiver:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318
  ports:
    - { name: otel-grpc, port: 4317 }
    - { name: otel-http, port: 4318 }
jaeger:
  receiver:
    protocols:
      grpc:
        endpoint: 0.0.0.0:14250
      thrift_http:
        endpoint: 0.0.0.0:14268
  ports:
    - { name: jaeger-grpc, port: 14250 }
    - { name: jaeger-thrift, port: 14268 }
zipkin:
  receiver:
    endpoint: 0.0.0.0:9411
  ports:
    - { name: zipkin, port: 9411 }
{{- end -}}

{{/* Ports of the enabled protocols, in a fixed order, as a YAML list. */}}
{{- define "gateway.tracePorts" -}}
{{- $protocols := include "gateway.protocols" . | fromYaml -}}
{{- $ports := list -}}
{{- range $name := list "otlp" "jaeger" "zipkin" -}}
{{- if (index $.Values.traces $name).enabled -}}
{{- $ports = concat $ports (index $protocols $name "ports") -}}
{{- end -}}
{{- end -}}
{{- toYaml (dict "ports" $ports) -}}
{{- end -}}

{{/*
The Collector config. A discarding pipeline exports to nop and skips batch,
which would only hold spans in memory on their way to nop. The nop and
otlp_grpc/upstream exporters are declared only when a pipeline uses them.
*/}}
{{- define "gateway.config" -}}
{{- if not (dig "limits" "memory" "" .Values.resources) -}}
{{- fail "set resources.limits.memory: memory_limiter sizes its limits as a percentage of it" -}}
{{- end -}}
{{- $protocols := include "gateway.protocols" . | fromYaml -}}
{{- $receivers := dict -}}
{{- $exporters := dict -}}
{{- $pipelines := dict -}}
{{- range $name := list "otlp" "jaeger" "zipkin" -}}
{{- $p := index $.Values.traces $name -}}
{{- if $p.enabled -}}
{{- $_ := set $receivers $name (index $protocols $name "receiver") -}}
{{- $id := printf "traces/%s" $name -}}
{{- if eq $p.mode "passthrough" -}}
{{- $_ := set $exporters "otlp_grpc/upstream" (deepCopy $.Values.traces.upstream) -}}
{{- $_ := set $pipelines $id (dict "receivers" (list $name) "processors" (list "memory_limiter" "batch") "exporters" (list "otlp_grpc/upstream")) -}}
{{- else if eq $p.mode "discard" -}}
{{- $_ := set $exporters "nop" dict -}}
{{- $_ := set $pipelines $id (dict "receivers" (list $name) "processors" (list "memory_limiter") "exporters" (list "nop")) -}}
{{- else -}}
{{- fail (printf "traces.%s.mode is %q; use passthrough or discard" $name (toString $p.mode)) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if not $pipelines -}}
{{- fail "every trace protocol is disabled, and the Collector needs at least one pipeline; enable one of traces.otlp, traces.jaeger, traces.zipkin, and use mode: discard to stop all traces" -}}
{{- end -}}
{{- $ml := .Values.memoryLimiter -}}
{{- $config := dict
  "extensions" (dict
    "health_check" (dict
      "endpoint" (printf "0.0.0.0:%d" (int .Values.ports.probes))
      "path" "/probes/ready"))
  "receivers" $receivers
  "processors" (dict
    "memory_limiter" (dict
      "check_interval" $ml.checkInterval
      "limit_percentage" $ml.limitPercentage
      "spike_limit_percentage" $ml.spikeLimitPercentage)
    "batch" dict)
  "exporters" $exporters
  "service" (dict
    "telemetry" (dict
      "metrics" (dict
        "readers" (list (dict
          "pull" (dict
            "exporter" (dict
              "prometheus" (dict
                "host" "0.0.0.0"
                "port" (int .Values.ports.metrics))))))))
    "extensions" (list "health_check")
    "pipelines" $pipelines)
-}}
{{- toYaml (mergeOverwrite $config (deepCopy .Values.config)) -}}
{{- end -}}
