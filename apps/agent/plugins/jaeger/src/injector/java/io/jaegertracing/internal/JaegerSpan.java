package io.jaegertracing.internal;

import com.netcracker.profiler.agent.Profiler;
import com.netcracker.profiler.agent.TraceIds;

import io.opentracing.Span;
import io.opentracing.SpanContext;

public abstract class JaegerSpan implements Span {
    /**
     * The hook of the {@code JaegerTracer$SpanBuilder.start} rule in releases before
     * {@link JaegerTracer.SpanBuilder#recordStartedSpan$profiler}. jaeger.xml no longer calls it, but
     * a {@code jaeger.override.xml} copied from such a release still does, and without the method
     * every span start would throw {@code NoSuchMethodError}.
     *
     * <p>That rule adds {@code start} to the call tree, so a call depth of one means the span was
     * started outside a profiled call. When both rules apply, the second report of the span writes
     * nothing. Removing the rule from {@code jaeger.override.xml} loses nothing.</p>
     *
     * <p>Not marked deprecated: the injector cannot copy the annotation.</p>
     */
    static void logIdAfterStart$profiler(Span span) {
        if (Profiler.getState().sp <= 1) {
            return;
        }
        SpanContext context = span == null ? null : span.context();
        if (context == null) {
            return;
        }
        TraceIds.recordStartedSpan(TraceIds.OPENTRACING_STORAGE, context.toTraceId(), context.toSpanId());
    }
}
