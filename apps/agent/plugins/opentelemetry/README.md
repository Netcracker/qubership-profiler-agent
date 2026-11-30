# OpenTelemetry plugins

The `opentelemetry` and `opentelemetry_javaagent` plugins record the OpenTelemetry trace of each profiled call, so you
can find the call by its trace ID and follow it to the span that called it. Both plugins ship in the installer.

- `opentelemetry` covers an application that brings its own OpenTelemetry SDK, and the context storage of the
  OpenTelemetry Java agent.
- `opentelemetry_javaagent` covers the SDK spans that the OpenTelemetry Java agent creates.

## Supported versions

| Component                            | Versions       |
|--------------------------------------|----------------|
| OpenTelemetry SDK in the application | 1.0 and later  |
| OpenTelemetry Java agent             | 1.13 and later |

A vendor distribution of the Java agent is supported when it keeps the agent's relocated API
(`io.opentelemetry.javaagent.shaded.io.opentelemetry.api`), as distributions built on the upstream agent do.

## Launch order

Put the profiler's `-javaagent` before the OpenTelemetry Java agent:

```shell
java -javaagent:/opt/profiler/lib/qubership-profiler-agent.jar \
     -javaagent:/opt/otel/opentelemetry-javaagent.jar \
     -jar app.jar
```

In the opposite order, the OpenTelemetry agent can load its context classes before the profiler registers its
transformer, and no IDs are recorded.

## Recorded parameters

| Parameter        | Value                                                                       |
|------------------|-----------------------------------------------------------------------------|
| `trace.id`       | The trace the call belongs to.                                              |
| `span.id`        | A span of this process, created in the call or current when it starts.      |
| `parent.span.id` | The span of the caller in another process, taken from a propagated context. |
| `end.to.end.id`  | The trace ID, when no request header has set the end-to-end ID already.     |

Each call records the span that was current on the thread when it started, so a task run through `Context.wrap`, or
any call inside a `makeCurrent()` block, carries the trace even if it creates no span.

The profiler also reads the `traceparent`, `b3`, `X-B3-TraceId`, and `X-B3-SpanId` headers of an incoming servlet
request, with or without these plugins.

## Configuration

- [opentelemetry.xml][opentelemetry-xml]
- [opentelemetry_javaagent.xml][opentelemetry-javaagent-xml]

[opentelemetry-xml]: ./src/main/resources/config/minimal/50main/opentelemetry.xml
[opentelemetry-javaagent-xml]:
  ../opentelemetry_javaagent/src/main/resources/config/minimal/50main/opentelemetry_javaagent.xml
