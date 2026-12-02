package io.opentracing.util;

import com.netcracker.profiler.agent.TraceIds;

import io.opentracing.Span;
import io.opentracing.SpanContext;

/** The scope manager a Jaeger tracer uses unless the application supplies another. */
public class ThreadLocalScopeManager {
    public native Span activeSpan();

    /**
     * Reports the span that has just become active on this thread, which covers a thread that
     * continues a trace without starting a span of its own.
     *
     * <p>Both {@code activate} overloads of OpenTracing 0.32 call this hook, and 0.33 keeps only
     * {@code activate(Span)}.</p>
     *
     * <p>The class belongs to OpenTracing, not to Jaeger, so the hook also fires for any other
     * tracer that keeps the default scope manager.</p>
     *
     * <p>The hook reports outside a profiled call too. A task that activates a handed-over span
     * before its profiled method starts finds the span through what {@code TraceIds} remembers for
     * the thread. Closing a scope restores the previous span without calling {@code activate}, so
     * {@link ThreadLocalScope} reports the span it restores.</p>
     */
    public void recordActiveSpan$profiler(Span span) {
        SpanContext context = span == null ? null : span.context();
        String traceId = context == null ? null : context.toTraceId();
        String spanId = context == null ? null : context.toSpanId();
        // A no-op span has a context, and both of its IDs are empty
        if (traceId == null || traceId.isEmpty() || spanId == null || spanId.isEmpty()) {
            TraceIds.recordCurrentSpan(TraceIds.OPENTRACING_STORAGE, null, null, false);
        } else {
            TraceIds.recordCurrentSpan(TraceIds.OPENTRACING_STORAGE, traceId, spanId, false);
        }
    }
}
