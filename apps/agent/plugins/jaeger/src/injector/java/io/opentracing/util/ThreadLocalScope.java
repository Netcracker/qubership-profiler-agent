package io.opentracing.util;

import com.netcracker.profiler.agent.TraceIds;

import io.opentracing.Span;
import io.opentracing.SpanContext;

/** The scope that {@link ThreadLocalScopeManager} returns. */
public class ThreadLocalScope {
    private ThreadLocalScopeManager scopeManager;

    /**
     * Reports the span that is active after this scope was closed. A scope closed out of order
     * changes nothing, and reports the span that stays active.
     *
     * <p>{@code TraceIds} keeps one span for every scope manager of the thread. Two tracers built
     * with their own default managers each keep a span active, and closing a scope of one manager
     * reports that manager's span only. When the inner scope belongs to a manager that has no other
     * span, closing it makes the profiler forget the span the other manager keeps active.</p>
     */
    public void restoreActiveSpan$profiler() {
        Span span = scopeManager.activeSpan();
        SpanContext context = span == null ? null : span.context();
        String traceId = context == null ? null : context.toTraceId();
        String spanId = context == null ? null : context.toSpanId();
        if (traceId == null || traceId.isEmpty() || spanId == null || spanId.isEmpty()) {
            TraceIds.restoreCurrentSpan(TraceIds.OPENTRACING_STORAGE, null, null, false);
        } else {
            TraceIds.restoreCurrentSpan(TraceIds.OPENTRACING_STORAGE, traceId, spanId, false);
        }
    }
}
