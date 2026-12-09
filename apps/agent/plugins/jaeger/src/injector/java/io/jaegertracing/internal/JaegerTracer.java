package io.jaegertracing.internal;

import com.netcracker.profiler.agent.TraceIds;

import io.opentracing.Span;
import io.opentracing.SpanContext;

public class JaegerTracer {
    @SuppressWarnings("UnusedNestedClass")
    public class SpanBuilder {
        /**
         * Records the span as soon as it is started, which covers a span the application never
         * activates.
         *
         * <p>The builder declares {@code start()} twice, once per return type, and the bridge method
         * that {@code Tracer.SpanBuilder} calls delegates to the other one. Neither adds a frame to
         * the call tree, so a span started outside a profiled call records nothing, whichever method
         * the application calls. The second report of the same span writes nothing.</p>
         *
         * <p>The IDs are recorded as Jaeger renders them. Jaeger 1.0.0 does not zero-pad them, so a
         * span ID can be shorter than 16 characters there, while 1.8.1 pads both IDs.</p>
         */
        public void recordStartedSpan$profiler(Span span) {
            if (span == null) {
                return;
            }
            SpanContext context = span.context();
            if (context == null) {
                return;
            }
            TraceIds.recordStartedSpan(TraceIds.OPENTRACING_STORAGE, context.toTraceId(), context.toSpanId());
        }
    }
}
