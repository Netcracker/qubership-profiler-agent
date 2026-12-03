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

{{/*
Receiver config and ports of each trace protocol, with diag-proxy's port names.
The key of a port is the path of its listener under the receiver.
*/}}
{{- define "gateway.protocols" -}}
otlp:
  receiver:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318
  ports:
    - { name: otel-grpc, port: 4317, key: protocols.grpc }
    - { name: otel-http, port: 4318, key: protocols.http }
jaeger:
  receiver:
    protocols:
      grpc:
        endpoint: 0.0.0.0:14250
      thrift_http:
        endpoint: 0.0.0.0:14268
  ports:
    - { name: jaeger-grpc, port: 14250, key: protocols.grpc }
    - { name: jaeger-thrift, port: 14268, key: protocols.thrift_http }
zipkin:
  receiver:
    endpoint: 0.0.0.0:9411
  ports:
    - { name: zipkin, port: 9411, key: "" }
{{- end -}}

{{/* Ports of the enabled protocols and extensions, in a fixed order, as a YAML list. */}}
{{- define "gateway.ports" -}}
{{- $protocols := include "gateway.protocols" . | fromYaml -}}
{{- $ports := list -}}
{{- range $name := list "otlp" "jaeger" "zipkin" -}}
{{- if (index $.Values.traces $name).enabled -}}
{{- $ports = concat $ports (index $protocols $name "ports") -}}
{{- end -}}
{{- end -}}
{{- if .Values.dumps.enabled -}}
{{- $ports = append $ports (dict "name" "cdt-http" "port" 8080) -}}
{{- end -}}
{{- if .Values.tcp.enabled -}}
{{- $ports = append $ports (dict "name" "cdt-tcp" "port" 1715) -}}
{{- end -}}
{{- toYaml (dict "ports" $ports) -}}
{{- end -}}

{{/* Non-empty when an extension that reads the rules file is enabled. */}}
{{- define "gateway.rulesEnabled" -}}
{{- if or .Values.dumps.enabled .Values.tcp.enabled -}}true{{- end -}}
{{- end -}}

{{/* Guards on the merged profiler_tcp config. */}}
{{- define "gateway.tcpGuards" -}}
{{- $c := .config -}}
{{- if not (has (toString $c.mode) (list "passthrough" "discard")) -}}
{{- fail (printf "profiler_tcp mode is %q; use passthrough or discard in tcp.mode or config:" (toString $c.mode)) -}}
{{- end -}}
{{- if and (eq (toString $c.mode) "passthrough") (not $c.upstream) -}}
{{- fail "tcp.mode is passthrough and tcp.upstream is empty; set tcp.upstream to host:port, such as profiler-profiler-backend-collector-agent.profiler.svc:1715, or use mode: discard" -}}
{{- end -}}
{{- $endpoint := toString (dig "endpoint" "" $c) -}}
{{- if not (contains ":" $endpoint) -}}
{{- fail (printf "profiler_tcp endpoint is %q; use the host:port form, such as 0.0.0.0:1715" $endpoint) -}}
{{- end -}}
{{- if ne (regexReplaceAll "^.*:" $endpoint "") "1715" -}}
{{- fail (printf "profiler_tcp endpoint is %q; its port must be 1715, the cdt-tcp container and Service port, such as 0.0.0.0:1715" $endpoint) -}}
{{- end -}}
{{- include "gateway.podReachable" (dict "key" "extensions.profiler_tcp.endpoint" "endpoint" $endpoint) -}}
{{- $sizes := dict "copy_buffer_size" (get $c "copy_buffer_size") "discard.required_rotation_size" (dig "discard" "required_rotation_size" nil $c) -}}
{{- range $key, $size := $sizes -}}
{{- if and (not (kindIs "invalid" $size)) (not (kindIs "string" $size)) -}}
{{- fail (printf "profiler_tcp %s is %v, not a string; quote the size in config:, such as \"32KiB\" or \"32768\"" $key $size) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Fails unless the listener at .key binds all interfaces: the Service and the
kubelet reach the container at the pod IP. The host must be 0.0.0.0, ::, or
empty, with or without brackets, or a Collector placeholder that starts with
${env:, such as ${env:MY_POD_IP}. In .endpoint the placeholder may also be
bracketed, such as [${env:MY_POD_IP}]:8080, which an IPv6 pod IP needs. Pass
.endpoint as host:port, where the port follows the last colon, or .host as a
bare host; .hint is appended to the message.
*/}}
{{- define "gateway.podReachable" -}}
{{- $host := toString .host -}}
{{- $bracketedEnv := false -}}
{{- if .endpoint -}}
{{- $host = regexReplaceAll ":[^:]*$" .endpoint "" -}}
{{- $bracketedEnv = regexMatch `^\[\$\{env:[^}]+\}\]$` $host -}}
{{- end -}}
{{- $bare := trimSuffix "]" (trimPrefix "[" $host) -}}
{{- if not (or (has $bare (list "" "0.0.0.0" "::")) (hasPrefix "${env:" $host) $bracketedEnv) -}}
{{- fail (printf "%s is %q; the Service and the kubelet reach the pod IP, so bind 0.0.0.0 or [::]%s" .key (default .host .endpoint) (default "" .hint)) -}}
{{- end -}}
{{- end -}}

{{/*
Guards on the merged receivers: each enabled trace listener must use the port
that the container and the Service open for it, on a host the pod IP reaches.
*/}}
{{- define "gateway.receiverGuards" -}}
{{- $protocols := include "gateway.protocols" .root | fromYaml -}}
{{- range $name := list "otlp" "jaeger" "zipkin" -}}
{{- if (index $.root.Values.traces $name).enabled -}}
{{- range $p := index $protocols $name "ports" -}}
{{- $listener := default dict (dig "receivers" $name dict $.config) -}}
{{- range $k := compact (splitList "." $p.key) -}}
{{- $listener = default dict (dig $k dict $listener) -}}
{{- end -}}
{{- $endpoint := toString (dig "endpoint" "" $listener) -}}
{{- $key := join "." (compact (list "receivers" $name $p.key "endpoint")) -}}
{{- if ne (regexReplaceAll "^.*:" $endpoint "") (toString $p.port) -}}
{{- fail (printf "%s is %q; its port must be %v, the %s container and Service port, such as 0.0.0.0:%v" $key $endpoint $p.port $p.name $p.port) -}}
{{- end -}}
{{- include "gateway.podReachable" (dict "key" $key "endpoint" $endpoint) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Guards on the merged Collector config for the ports the Deployment and the
Service expose: the probes read health_check on ports.probes, and the
ServiceMonitor scrapes the Prometheus pull reader on ports.metrics.
*/}}
{{- define "gateway.probeGuards" -}}
{{- $c := .config -}}
{{- if not (has "health_check" (dig "service" "extensions" list $c)) -}}
{{- fail "service.extensions in config: does not list health_check, which serves the probes; add health_check to that list or remove the list from config:" -}}
{{- end -}}
{{- $hc := dig "extensions" "health_check" dict $c -}}
{{- $endpoint := toString (dig "endpoint" "" $hc) -}}
{{- if ne (regexReplaceAll "^.*:" $endpoint "") (toString (int .ports.probes)) -}}
{{- fail (printf "health_check endpoint is %q; its port must be ports.probes (%v), which the probes use, such as 0.0.0.0:%v" $endpoint .ports.probes .ports.probes) -}}
{{- end -}}
{{- include "gateway.podReachable" (dict "key" "extensions.health_check.endpoint" "endpoint" $endpoint) -}}
{{- if ne (toString (dig "path" "" $hc)) "/probes/ready" -}}
{{- fail (printf "health_check path is %q; it must be /probes/ready, which the probes use" (toString (dig "path" "" $hc))) -}}
{{- end -}}
{{- $metricsPorts := list -}}
{{- range $i, $r := dig "service" "telemetry" "metrics" "readers" list $c -}}
{{- $port := dig "pull" "exporter" "prometheus" "port" nil $r -}}
{{- if not (kindIs "invalid" $port) -}}
{{- $metricsPorts = append $metricsPorts (toString (int $port)) -}}
{{- $host := toString (dig "pull" "exporter" "prometheus" "host" "" $r) -}}
{{- if and $.serviceMonitor (eq (int $port) (int $.ports.metrics)) -}}
{{- include "gateway.podReachable" (dict "key" (printf "service.telemetry.metrics.readers[%d].pull.exporter.prometheus.host" $i) "host" $host "hint" ", or disable metrics.serviceMonitor.enabled") -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if not (has (toString (int .ports.metrics)) $metricsPorts) -}}
{{- fail (printf "the Prometheus pull reader under service.telemetry.metrics serves port(s) %v; it must serve ports.metrics (%v), which the ServiceMonitor scrapes" $metricsPorts .ports.metrics) -}}
{{- end -}}
{{- end -}}

{{- define "gateway.rulesFile" -}}/etc/gateway/rules/rules.yaml{{- end -}}

{{/*
Guards on the merged profiler_dumps config, so a key set through config:
is checked too. Sprig cannot parse Go durations such as 1m30s, so the grace
period guard accepts only an integer followed by s, m, or h.
*/}}
{{- define "gateway.dumpsGuards" -}}
{{- $c := .config -}}
{{- if not (has (toString $c.mode) (list "passthrough" "discard")) -}}
{{- fail (printf "profiler_dumps mode is %q; use passthrough or discard in dumps.mode or config:" (toString $c.mode)) -}}
{{- end -}}
{{- $drain := toString (dig "drain_timeout" "30s" $c) -}}
{{- if not (regexMatch "^[0-9]+[smh]$" $drain) -}}
{{- fail (printf "profiler_dumps drain_timeout is %q; the chart accepts an integer followed by s, m, or h, such as 30s, 2m, or 1h" $drain) -}}
{{- end -}}
{{- $seconds := mul (int64 (regexFind "^[0-9]+" $drain)) (get (dict "s" 1 "m" 60 "h" 3600) (regexFind "[smh]$" $drain)) -}}
{{- $need := add $seconds 15 -}}
{{- if lt (int64 .grace) $need -}}
{{- fail (printf "terminationGracePeriodSeconds is %v, below the profiler_dumps drain_timeout %s plus 15 seconds for the Collector shutdown; set it to at least %d" .grace $drain $need) -}}
{{- end -}}
{{- if and (eq (toString $c.mode) "passthrough") (not $c.upstream) -}}
{{- fail "dumps.mode is passthrough and dumps.upstream is empty; set dumps.upstream to an http or https URL, such as http://cloud-profiler-dumps-collector.profiler.svc:8080, or use mode: discard" -}}
{{- end -}}
{{- $prefix := printf "%s/" (toString (dig "path_prefix" "/diagnostic" $c)) -}}
{{- range $sp := dig "static_path_prefixes" (list "/api/v1/") $c -}}
{{- if or (hasPrefix (toString $sp) $prefix) (hasPrefix $prefix (toString $sp)) -}}
{{- fail (printf "profiler_dumps static_path_prefixes entry %q overlaps path_prefix %q; use a prefix outside path_prefix, such as /api/v1/" (toString $sp) (trimSuffix "/" $prefix)) -}}
{{- end -}}
{{- end -}}
{{- $endpoint := toString (dig "endpoint" "" $c) -}}
{{- if not (contains ":" $endpoint) -}}
{{- fail (printf "profiler_dumps endpoint is %q; use the host:port form, such as 0.0.0.0:8080" $endpoint) -}}
{{- end -}}
{{- if ne (regexReplaceAll "^.*:" $endpoint "") "8080" -}}
{{- fail (printf "profiler_dumps endpoint is %q; its port must be 8080, the cdt-http container and Service port, such as 0.0.0.0:8080" $endpoint) -}}
{{- end -}}
{{- include "gateway.podReachable" (dict "key" "extensions.profiler_dumps.endpoint" "endpoint" $endpoint) -}}
{{- $sizes := dict "max_body_size" (get $c "max_body_size") -}}
{{- range $type, $size := dig "max_body_size_per_type" dict $c -}}
{{- $_ := set $sizes (printf "max_body_size_per_type.%s" $type) $size -}}
{{- end -}}
{{- range $key, $size := $sizes -}}
{{- if not (kindIs "string" $size) -}}
{{- fail (printf "profiler_dumps %s is %v, not a string; quote the size, such as \"10GiB\" or \"1073741824\", in dumps.maxBodySize, dumps.maxBodySizePerType, or config:" $key $size) -}}
{{- end -}}
{{- end -}}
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
{{- $extensions := dict
  "health_check" (dict
    "endpoint" (printf "0.0.0.0:%d" (int .Values.ports.probes))
    "path" "/probes/ready") -}}
{{- $serviceExtensions := list "health_check" -}}
{{- $dumps := .Values.dumps -}}
{{- if $dumps.enabled -}}
{{- $d := dict
  "endpoint" "0.0.0.0:8080"
  "mode" $dumps.mode
  "max_body_size" $dumps.maxBodySize
  "max_body_size_per_type" (deepCopy (default dict $dumps.maxBodySizePerType))
  "max_concurrent_uploads" $dumps.maxConcurrentUploads
  "idle_timeout" $dumps.idleTimeout
  "rules_file" (include "gateway.rulesFile" .) -}}
{{- with $dumps.upstream -}}
{{- $_ := set $d "upstream" . -}}
{{- end -}}
{{- $_ := set $extensions "profiler_dumps" $d -}}
{{- $serviceExtensions = append $serviceExtensions "profiler_dumps" -}}
{{- end -}}
{{- $tcp := .Values.tcp -}}
{{- if $tcp.enabled -}}
{{- $t := dict
  "endpoint" "0.0.0.0:1715"
  "mode" $tcp.mode
  "max_connections" $tcp.maxConnections
  "rules_file" (include "gateway.rulesFile" .) -}}
{{- with $tcp.upstream -}}
{{- $_ := set $t "upstream" . -}}
{{- end -}}
{{- $_ := set $extensions "profiler_tcp" $t -}}
{{- $serviceExtensions = append $serviceExtensions "profiler_tcp" -}}
{{- end -}}
{{- $ml := .Values.memoryLimiter -}}
{{- $config := dict
  "extensions" $extensions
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
    "extensions" $serviceExtensions
    "pipelines" $pipelines)
-}}
{{- $merged := mergeOverwrite $config (deepCopy .Values.config) -}}
{{- $enabledExtensions := dig "service" "extensions" list $merged -}}
{{- range $key, $name := dict "dumps" "profiler_dumps" "tcp" "profiler_tcp" -}}
{{- if and (index $.Values $key "enabled") (not (has $name $enabledExtensions)) -}}
{{- fail (printf "%s.enabled is true, and service.extensions in config: does not list %s; add %s to that list or remove the list from config:" $key $name $name) -}}
{{- end -}}
{{- end -}}
{{- $_ := include "gateway.receiverGuards" (dict "config" $merged "root" .) -}}
{{- $_ := include "gateway.probeGuards" (dict "config" $merged "ports" .Values.ports "serviceMonitor" .Values.metrics.serviceMonitor.enabled) -}}
{{- if $dumps.enabled -}}
{{- $_ := include "gateway.dumpsGuards" (dict "config" $merged.extensions.profiler_dumps "grace" .Values.terminationGracePeriodSeconds) -}}
{{- end -}}
{{- if $tcp.enabled -}}
{{- $_ := include "gateway.tcpGuards" (dict "config" $merged.extensions.profiler_tcp) -}}
{{- end -}}
{{- toYaml $merged -}}
{{- end -}}
