package io.opentelemetry.sdk.trace;

import com.netcracker.profiler.agent.TraceIds;

import io.opentelemetry.javaagent.shaded.io.opentelemetry.api.trace.SpanContext;

/**
 * The SDK span inside the OpenTelemetry Java agent. It keeps the name it has in the SDK, and its
 * methods return the relocated API types.
 */
public class SdkSpan {

    public native SpanContext getSpanContext();

    public native SpanContext getParentSpanContext();

    /**
     * Records the span as soon as it exists, and its parent when the parent arrived from another
     * process. The agent's storage ranks last, so neither is recorded while the application's
     * OpenTelemetry, Brave, or OpenTracing holds a span of another trace, see
     * {@link TraceIds#recordStartedSpan}.
     */
    public void recordAgentSpan$profiler() {
        SpanContext context = getSpanContext();
        if (context == null || !context.isValid()) {
            return;
        }
        SpanContext parent = getParentSpanContext();
        if (parent != null && parent.isValid() && parent.isRemote()) {
            TraceIds.recordStartedSpanRemoteParent(TraceIds.AGENT_STORAGE, parent.getTraceId(), parent.getSpanId());
        }
        TraceIds.recordStartedSpan(TraceIds.AGENT_STORAGE, context.getTraceId(), context.getSpanId());
    }
}
