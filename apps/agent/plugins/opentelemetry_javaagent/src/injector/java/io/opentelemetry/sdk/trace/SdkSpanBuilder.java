package io.opentelemetry.sdk.trace;

import com.netcracker.profiler.agent.TraceIds;

import io.opentelemetry.javaagent.shaded.io.opentelemetry.api.trace.Span;
import io.opentelemetry.javaagent.shaded.io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.javaagent.shaded.io.opentelemetry.context.Context;

/** The span builder of the SDK inside the OpenTelemetry Java agent, compiled against the relocated API. */
public class SdkSpanBuilder {
    /**
     * Records the parent given to the builder when that parent arrived from another process. The
     * span records it too, but only when the sampler keeps the span, as in the {@code opentelemetry}
     * plugin, and is ranked the same way, see {@link SdkSpan#recordAgentSpan$profiler}.
     */
    public void recordAgentRemoteParent$profiler(Context parent) {
        if (parent == null) {
            return;
        }
        Span span = Span.fromContextOrNull(parent);
        SpanContext context = span == null ? null : span.getSpanContext();
        if (context != null && context.isValid() && context.isRemote()) {
            TraceIds.recordStartedSpanRemoteParent(TraceIds.AGENT_STORAGE, context.getTraceId(), context.getSpanId());
        }
    }
}
