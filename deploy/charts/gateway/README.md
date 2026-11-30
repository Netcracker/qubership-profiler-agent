# gateway

A Helm chart that runs the diagnostic gateway: the `qubership-otec` OpenTelemetry Collector with one trace pipeline
per protocol. Each protocol forwards spans to one OTLP gRPC upstream, discards them, or is turned off. The design and
its rationale are in [the gateway plan](../../../docs/plans/2026-11-30-otel-gateway.md).

## Install

The image must include the `nop` exporter and the `memory_limiter` processor. The chart has no default image tag, so
set `image.tag` or `image.digest`:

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
- The listeners have no TLS. The upstream connection uses `traces.upstream.tls`, which is the Collector's
  `configtls` client block.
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
| `memoryLimiter.checkInterval` | `1s` | `memory_limiter` `check_interval` |
| `memoryLimiter.limitPercentage` | `80` | `memory_limiter` `limit_percentage` of the container memory limit |
| `memoryLimiter.spikeLimitPercentage` | `20` | `memory_limiter` `spike_limit_percentage` |
| `ports.probes` | `8888` | `health_check` port |
| `ports.metrics` | `8889` | Collector metrics port |
| `metrics.serviceMonitor.enabled` | `false` | render a `ServiceMonitor` for the `metrics` port |
| `metrics.serviceMonitor.interval` | `30s` | scrape interval |
| `metrics.serviceMonitor.additionalLabels` | `{}` | labels added to the `ServiceMonitor` |
| `terminationGracePeriodSeconds` | `60` | pod spec |
| `resources` | requests `cpu: 100m`, `memory: 64Mi`; limits `cpu: 500m`, `memory: 500Mi` | container resources |
| `podSecurityContext`, `securityContext` | non-root, `RuntimeDefault` seccomp, read-only root filesystem, no capabilities | pod and container security context |
| `priorityClassName`, `podAnnotations`, `podLabels`, `nodeSelector`, `tolerations`, `affinity` | `""`, `{}`, `{}`, `{}`, `[]`, `{}` | pod spec |
| `config` | `{}` | merged last into the Collector config |

## Render-time guards

The render fails, naming the key, when:

| Guard | Fails when |
|---|---|
| Image | neither `image.tag` nor `image.digest` is set |
| Modes | a `traces.*.mode` is not `passthrough` or `discard` |
| At least one pipeline | every trace protocol is disabled; use `mode: discard` to stop all traces |
| Service name | `serviceName` contains `esc-static-service`, which `diag-bootstrap.sh` rewrites to `esc-collector-service`; `esc-collector-service` itself is allowed |
| Memory limit | `resources.limits.memory` is unset, which `memory_limiter` needs |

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
