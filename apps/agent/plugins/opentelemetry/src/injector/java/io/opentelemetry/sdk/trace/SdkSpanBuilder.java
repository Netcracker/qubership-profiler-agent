package io.opentelemetry.sdk.trace;

import com.netcracker.profiler.agent.TraceIds;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.context.Context;

/** The span builder of the SDK, which has kept its name since 1.0.0. */
public class SdkSpanBuilder {
    /**
     * Records the parent given to the builder when that parent arrived from another process.
     *
     * <p>The span records such a parent itself, but only when the sampler keeps the span. A span the
     * sampler drops is never built as an SDK span, and an entry point that makes only that span
     * current would leave the caller's span unrecorded.</p>
     */
    public void recordRemoteParent$profiler(Context parent) {
        if (parent == null) {
            return;
        }
        Span span = Span.fromContextOrNull(parent);
        SpanContext context = span == null ? null : span.getSpanContext();
        if (context != null && context.isValid() && context.isRemote()) {
            TraceIds.recordRemoteParent(context.getTraceId(), context.getSpanId());
        }
    }
}
