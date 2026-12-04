package brave;

import com.netcracker.profiler.agent.Profiler;
import com.netcracker.profiler.agent.TraceIds;

import brave.propagation.TraceContext;

public abstract class RealSpan extends Span {
    /**
     * Set once the IDs of this span are written, so a span reported by both start hooks writes them
     * once.
     */
    private boolean spanIdsLogged$profiler;

    /** Called after {@code start(long)}, which the rule adds to the call tree. */
    void logSpanIds$profiler() {
        if(Profiler.getState().sp <= 1) return; //Do not log traceId/SpanId if it's created under not profiled code
        logSpanIdsOnce$profiler();
    }

    /**
     * Called after {@code start()}, which the rule leaves out of the call tree. From 4.11 to 5.1,
     * {@code start()} starts the span without calling {@code start(long)}. Other releases delegate
     * to {@code start(long)}, whose hook has written the IDs by the time this one runs.
     */
    void logSpanIdsAfterStart$profiler() {
        if (Profiler.getState().sp == 0) {
            return;
        }
        logSpanIdsOnce$profiler();
    }

    private void logSpanIdsOnce$profiler() {
        if (spanIdsLogged$profiler) {
            return;
        }
        TraceContext context = context();
        if (context == null) {
            return;
        }
        // The decision is null while it is deferred, and such a span is skipped like an unsampled one
        if (!Boolean.TRUE.equals(context.sampled())) {
            return;
        }
        spanIdsLogged$profiler = true;
        String traceId = context.traceIdString();
        // The names every tracer plugin shares. The brave.* parameters below predate them and stay
        // for the searches that already use them, so they are written even when the span of
        // another tracer keeps the shared names.
        TraceIds.recordStartedSpan(TraceIds.BRAVE_STORAGE, traceId, TraceIds.toSpanIdString(context.spanId()));

        Profiler.event(traceId, "brave.trace_id");

        Long parentId = context.parentId();
        if (parentId != null) {
            Profiler.event(Long.toHexString(parentId), "brave.parent_id");
        }
        Profiler.event(Long.toHexString(context.spanId()), "brave.span_id");
    }

    void logTag$profiler(String name, String value) {
        if(Profiler.getState().sp <= 1) return; //Do not log traceId/SpanId if it's created under not profiled code
        Profiler.event(value, name);
    }
}
