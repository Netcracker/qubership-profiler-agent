{{- define "deployment.image" -}}
{{- required "CDT Load Generator docker image should be specified." .Values.deployment.image -}}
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
