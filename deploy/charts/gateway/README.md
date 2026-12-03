# gateway

A Helm chart that runs the diagnostic gateway: the `qubership-otec` OpenTelemetry Collector with one trace pipeline
per protocol. Each protocol forwards spans to one OTLP gRPC upstream, discards them, or is turned off. With
`dumps.enabled`, the `profiler_dumps` extension also takes diagtools dump uploads on 8080, and with `tcp.enabled`, the
`profiler_tcp` extension takes profiler agent sessions on 1715. The design and its rationale are in
[the gateway plan](../../../docs/plans/2026-11-30-otel-gateway.md), and the extension settings and rules are in
[the gateway README](../../../apps/gateway/README.md).

## Install

The image must include the `nop` exporter and the `memory_limiter` processor. With `dumps.enabled`, it must also
include the `profiler_dumps` extension, and with `tcp.enabled`, the `profiler_tcp` extension. The chart has no default
image tag, so set `image.tag` or `image.digest`:

```bash
helm install gateway deploy/charts/gateway \
  --namespace profiler \
  --set image.tag=<qubership-otec-tag>
```

## What goes where

- OTLP (4317 gRPC, 4318 HTTP), Jaeger (14250 gRPC, 14268 Thrift over HTTP), and Zipkin (9411) spans go to
  `traces.upstream.endpoint` over OTLP gRPC.
- OTLP metrics and logs are not forwarded: the `otlp` receiver feeds trace pipelines only, so a metrics or logs export
  to 4317 or 4318 fails. Add a pipeline through `config:` if a client needs one.
- Dump uploads under `/diagnostic` and downloads under `/api/v1/` on 8080 (`cdt-http`) go to `dumps.upstream`. Every
  other path on 8080 gets 404.
- Profiler agent sessions on 1715 (`cdt-tcp`) go to `tcp.upstream`, byte for byte.
- The listeners have no TLS. The trace upstream connection uses `traces.upstream.tls`, which is the Collector's
  `configtls` client block. The dumps upstream has no TLS settings: an `https` `dumps.upstream` works only when its
  certificate chains to a root in the image's trust store. A dumps collector that serves TLS with the
  `cloud-profiler-tls` certificates fails that check, because the image does not trust their CA.
- `/probes/ready` on 8888 serves both Kubernetes probes. The Service exposes that port as `agent-probes`.
- The Collector's own metrics are on 8889 at `/metrics`.

## Trace modes

| Setting | Pipeline | Client sees |
|---|---|---|
| `mode: passthrough` | `memory_limiter`, `batch`, `otlp_grpc/upstream` | success once `batch` accepts the spans; an upstream failure no longer reaches the client |
| `mode: discard` | `memory_limiter`, `nop` | success |
| `enabled: false` | none; the receiver and its container and Service ports are removed | connection refused |

Under memory pressure `memory_limiter` refuses spans with a retryable error. A mode change alters the
`checksum/config` pod annotation, so `helm upgrade` rolls the pods.

With `replicas` above 1 behind this Service, the spans of one trace reach different pods, so tail sampling needs a
`loadbalancingexporter` in front. The chart ships no tail sampling.

## Values

| Value | Default | Description |
|---|---|---|
| `image.repository` | `ghcr.io/netcracker/qubership-open-telemetry-collector` | Collector image |
| `image.tag` | none | image tag; this or `image.digest` is required |
| `image.digest` | none | `sha256:<hex>`; renders as `repository@sha256:<hex>` and wins over the tag |
| `image.pullPolicy` | `IfNotPresent` | |
| `imagePullSecrets` | `[]` | pod spec |
| `nameOverride`, `fullnameOverride` | `""` | resource names |
| `serviceName` | release full name | Service name |
| `replicas` | `1` | Deployment replicas |
| `traces.upstream.endpoint` | `jaeger-collector.jaeger.svc:4317` | OTLP gRPC upstream for every passthrough pipeline |
| `traces.upstream.tls` | `insecure: true` | TLS client settings of the upstream exporter |
| `traces.{otlp,jaeger,zipkin}.enabled` | `true` | `false` removes the protocol's receiver, pipeline, and ports |
| `traces.{otlp,jaeger,zipkin}.mode` | `passthrough` | `passthrough` or `discard` |
| `dumps.enabled` | `false` | turn on `profiler_dumps`, the `cdt-http` port 8080, and the rules ConfigMap |
| `dumps.upstream` | `http://cloud-profiler-dumps-collector.profiler.svc:8080` | `upstream`: base URL of the dumps collector |
| `dumps.mode` | `passthrough` | `mode`: `passthrough` or `discard` |
| `dumps.maxBodySize` | `"10GiB"` | `max_body_size`, a quoted size |
| `dumps.maxBodySizePerType` | `{}` | `max_body_size_per_type`: quoted sizes keyed by `hprof`, `td`, `gc`, or `other` |
| `dumps.maxConcurrentUploads` | `16` | `max_concurrent_uploads` |
| `dumps.idleTimeout` | `60s` | `idle_timeout` |
| `tcp.enabled` | `false` | turn on `profiler_tcp`, the `cdt-tcp` port 1715, and the rules ConfigMap |
| `tcp.upstream` | `profiler-profiler-backend-collector-agent.profiler.svc:1715` | `upstream`: host:port of the profiler-backend collector |
| `tcp.mode` | `passthrough` | `mode`: `passthrough` or `discard` |
| `tcp.maxConnections` | `256` | `max_connections` |
| `rules` | `[]` | rules shared by the profiler extensions, rendered into the `<fullname>-rules` ConfigMap |
| `memoryLimiter.checkInterval` | `1s` | `memory_limiter` `check_interval` |
| `memoryLimiter.limitPercentage` | `80` | `memory_limiter` `limit_percentage` of the container memory limit |
| `memoryLimiter.spikeLimitPercentage` | `20` | `memory_limiter` `spike_limit_percentage` |
| `ports.probes` | `8888` | `health_check` port |
| `ports.metrics` | `8889` | Collector metrics port |
| `metrics.serviceMonitor.enabled` | `false` | render a `ServiceMonitor` for the `metrics` port |
| `metrics.serviceMonitor.interval` | `30s` | scrape interval |
| `metrics.serviceMonitor.additionalLabels` | `{}` | labels added to the `ServiceMonitor` |
| `terminationGracePeriodSeconds` | `60` | pod spec; see [Grace period](#grace-period) |
| `resources` | requests `cpu: 100m`, `memory: 64Mi`; limits `cpu: 500m`, `memory: 500Mi` | container resources |
| `podSecurityContext`, `securityContext` | non-root, `RuntimeDefault` seccomp, read-only root filesystem, no capabilities | pod and container security context |
| `priorityClassName`, `podAnnotations`, `podLabels`, `nodeSelector`, `tolerations`, `affinity` | `""`, `{}`, `{}`, `{}`, `[]`, `{}` | pod spec |
| `config` | `{}` | merged last into the Collector config |

## Render-time guards

The render fails, naming the key, when:

| Guard | Fails when |
|---|---|
| Image | neither `image.tag` nor `image.digest` is set |
| Modes | a `traces.*.mode`, `dumps.mode`, or `tcp.mode` is not `passthrough` or `discard` |
| At least one pipeline | every trace protocol is disabled; use `mode: discard` to stop all traces |
| Service name | `serviceName` contains `esc-static-service`, which `diag-bootstrap.sh` rewrites to `esc-collector-service`; `esc-collector-service` itself is allowed |
| Memory limit | `resources.limits.memory` is unset, which `memory_limiter` needs |
| Grace period | `dumps.enabled` and `terminationGracePeriodSeconds` is below the effective `drain_timeout` plus 15 seconds, or `drain_timeout` has a form the chart cannot read; see [Grace period](#grace-period) |
| Upstreams | `dumps.enabled` with `mode: passthrough` and no `dumps.upstream`, or the same for `tcp` |
| Static prefixes | a `profiler_dumps` `static_path_prefixes` entry overlaps `path_prefix` |
| Ports | the port of the `profiler_dumps` `endpoint` is not 8080, or the port of the `profiler_tcp` `endpoint` is not 1715, which the container and Service ports use; either `endpoint` has no `host:port` form (no `:`) |
| Receiver ports | for an enabled trace protocol, the port of a merged receiver endpoint (`receivers.otlp.protocols.grpc.endpoint`, `receivers.otlp.protocols.http.endpoint`, `receivers.jaeger.protocols.grpc.endpoint`, `receivers.jaeger.protocols.thrift_http.endpoint`, or `receivers.zipkin.endpoint`) is not the port the container and Service open for it: 4317, 4318, 14250, 14268, or 9411 |
| Probes | the merged `service.extensions` does not list `health_check`, the port of `extensions.health_check.endpoint` is not `ports.probes`, or its `path` is not `/probes/ready` |
| Collector metrics | no Prometheus pull reader under `service.telemetry.metrics.readers` serves `ports.metrics`, which the ServiceMonitor scrapes |
| Hosts that miss the pod IP | a listener the Service exposes does not bind all interfaces: an enabled receiver endpoint from the row above, `extensions.health_check.endpoint`, the `profiler_dumps` or `profiler_tcp` `endpoint` when that extension is enabled, or, when `metrics.serviceMonitor.enabled`, the host of the Prometheus pull reader on `ports.metrics`. The Service and the kubelet reach the pod IP, so the host must be `0.0.0.0`, `::`, `[::]`, empty (`:4317`), or a Collector placeholder that starts with `${env:`, such as `${env:MY_POD_IP}`. In a host:port endpoint the placeholder may be in brackets, such as `[${env:MY_POD_IP}]:8080`; an IPv6 pod needs that form, because `${env:MY_POD_IP}:8080` expands to an IPv6 address without brackets, which the Collector cannot bind. Any other host fails the render, including a loopback or a fixed IP. A metrics reader on any host is allowed without the ServiceMonitor |
| Sizes | `max_body_size`, a `max_body_size_per_type` value, or the `profiler_tcp` `copy_buffer_size` or `discard.required_rotation_size` is not a string; write `"10GiB"` or `"1073741824"`, because a plain integer renders as `1.073741824e+09`, which the size parser rejects |

The extension guards read the merged Collector config, so a key set through `config:` under `extensions.profiler_dumps`
or `extensions.profiler_tcp` is checked too. Each extension validates every other key when the Collector starts.

## Grace period

When `dumps.enabled`, `terminationGracePeriodSeconds` must be at least the `profiler_dumps` `drain_timeout` plus 15
seconds for the Collector's pipeline shutdown, so an upload in flight can finish before the kubelet kills the pod. The
chart reads `drain_timeout` from the merged config, 30s by default, and accepts only an integer followed by `s`, `m`, or
`h`, such as `90s`, `2m`, or `1h`. Any other form, such as `1m30s` or `500ms`, fails the render, because the template
language cannot parse Go durations. The default grace period of 60 seconds covers the default `drain_timeout`.

## Rules

`rules:` renders into the `<fullname>-rules` ConfigMap as `rules.yaml`, which the pod mounts as a directory at
`/etc/gateway/rules`. Both extensions read the same file through `rules_file` and reload it on change, so a rules change
does not alter the `checksum/config` annotation or roll the pods. The ConfigMap exists only when an extension is
enabled. The rule syntax is in [the gateway README](../../../apps/gateway/README.md#rules).

```yaml
dumps:
  enabled: true
tcp:
  enabled: true
rules:
  - match:
      service: "chatty-*"
    mode: discard
  - match:
      namespace: "load-test-*"
      dump_type: [hprof]
    mode: discard
```

## Upstream Service names

The default `dumps.upstream` assumes the dumps-collector chart's default Service name, `cloud-profiler-dumps-collector`,
in namespace `profiler`. The default `tcp.upstream` assumes the profiler-backend chart installed as release `profiler`
in namespace `profiler`, whose agent Service is `profiler-profiler-backend-collector-agent`. Set the upstream when its
chart runs in another namespace or under another name.

## ServiceMonitor discovery

prometheus-operator picks the `ServiceMonitor` up only when `metrics.serviceMonitor.additionalLabels` match the
operator's `serviceMonitorSelector` and the release namespace matches its `serviceMonitorNamespaceSelector`.

## Filtering spans with `config:`

`config:` is merged over the rendered Collector config with `mergeOverwrite`: maps merge key by key, and lists, such as
a pipeline's processors, are replaced whole. To drop spans, declare a `filter` processor and list the pipeline's
processors again with the filter between `memory_limiter` and `batch`. The pipelines are `traces/otlp`,
`traces/jaeger`, and `traces/zipkin`; a discarding pipeline has no `batch`.

```yaml
config:
  processors:
    filter/health:
      error_mode: ignore
      traces:
        span:
          - 'attributes["http.route"] == "/health"'
  service:
    pipelines:
      traces/otlp:
        processors: [memory_limiter, filter/health, batch]
      traces/jaeger:
        processors: [memory_limiter, filter/health, batch]
      traces/zipkin:
        processors: [memory_limiter, filter/health, batch]
```

The image must include the `filter` processor; `qubership-otec` does.
