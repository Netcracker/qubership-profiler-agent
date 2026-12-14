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
transformer, and the hooks on those classes never run. The servlet plugins still record `trace.id` and
`parent.span.id` from the propagation headers of an incoming request.

## Recorded parameters

| Parameter        | Value                                                                                       |
|------------------|---------------------------------------------------------------------------------------------|
| `trace.id`       | The trace the call belongs to.                                                              |
| `span.id`        | A span of this process: created in the call, current when it starts, or made current in it. |
| `parent.span.id` | A span whose OpenTelemetry span context is remote, usually the caller's.                    |
| `end.to.end.id`  | The trace ID, when no request header has set the end-to-end ID already.                     |

Each call kept in the dump records the span that was current on the thread when it started, so a task run through
`Context.wrap`, or any call inside a `makeCurrent()` block, carries the trace even if it creates no span. A call shorter
than `minimal_logged_duration` that writes no event is still dropped.

The profiler also reads the `traceparent`, `b3`, `X-B3-TraceId`, and `X-B3-SpanId` headers of an incoming servlet
request, with or without these plugins. A request carries one context, so `traceparent` sets the trace and the parent
when it is valid, then `b3`, then the B3 multi headers. The headers are a fallback: a call that has recorded a span of
another trace already, such as a server span from a tracer that reads only some of the headers, keeps that trace and
records no parent from the headers.

## Limitations

The plugins hook the default context storage of the OpenTelemetry API, and the relocated copy in the Java agent. An
application that replaces the storage with a `ContextStorage` of its own, one that does not delegate to the default
storage, bypasses the hooks. A context it makes current is not recorded, and a span whose scope it closes can stay
remembered for the thread. A wrapper added with `ContextStorage.addWrapper` is covered when its attach and close reach
the default storage, directly or through other wrappers. A wrapper around a custom storage is not, and neither is a
wrapper that keeps a current context of its own after the default storage restores the previous one. See
[issue #1069][issue-1069].

Two application class loaders that each bring their own OpenTelemetry API share one record per thread. Closing a scope
in one of them can make the profiler forget a span that is still current in the other.

An application that uses `opentelemetry-context` without `opentelemetry-api` has no spans to record, so the hooks on its
context storage return without recording anything.

With the Java agent's API bridge disabled, the application and the agent keep a context each, and the two can belong to
different traces. A call then records the span of the application's storage, and the agent's only when the
application's storage holds none.

## Upgrade and rollback

These plugins replace the `SdkSpan` rule of the `ocelot` plugin, and the injected method that rule called is gone:

- An `ocelot.override.xml` copied from an earlier release must lose its `io.opentelemetry.sdk.trace.SdkSpan` rule.
  The rule calls `logIdAfterStart$profiler`, which no longer exists.
- `trace.id` is declared by `opentelemetry.xml` and `opentelemetry_javaagent.xml`, which load after `ocelot.xml`. A
  setting for it in `ocelot.override.xml`, such as `index="false"`, no longer takes effect: move it to
  `opentelemetry.override.xml` and `opentelemetry_javaagent.override.xml`.
- A distribution that selects plugins one by one must add `opentelemetry` and `opentelemetry_javaagent`. Without them,
  the SDK trace IDs that `ocelot` used to record are lost.

To roll back, install the earlier release into an empty directory. Unpacking it over this one leaves
`lib/qubership-profiler-plugins-opentelemetry*.jar` and `config/minimal/50main/opentelemetry*.xml` in place, and these
plugins need a newer runtime than the earlier release ships.

## Configuration

- [opentelemetry.xml][opentelemetry-xml]
- [opentelemetry_javaagent.xml][opentelemetry-javaagent-xml]

[opentelemetry-xml]: ./src/main/resources/config/minimal/50main/opentelemetry.xml
[opentelemetry-javaagent-xml]:
  ../opentelemetry_javaagent/src/main/resources/config/minimal/50main/opentelemetry_javaagent.xml
[issue-1069]: https://github.com/Netcracker/qubership-profiler-agent/issues/1069
