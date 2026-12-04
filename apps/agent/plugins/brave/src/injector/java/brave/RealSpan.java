package brave;

import com.netcracker.profiler.agent.Profiler;
import com.netcracker.profiler.agent.TraceIds;

import brave.propagation.TraceContext;

public abstract class RealSpan extends Span {
    /**
     * Set by the {@code start(long)} hook when it writes the IDs, and cleared when {@code start()}
     * begins. The {@code start()} hook reads it to tell whether {@code start()} delegated to
     * {@code start(long)}, so a span started once writes its IDs once, and every separate start
     * writes them again.
     */
    private boolean spanIdsLogged$profiler;

    /** Called after {@code start(long)}, which the rule adds to the call tree. */
    void logSpanIds$profiler() {
        if(Profiler.getState().sp <= 1) return; //Do not log traceId/SpanId if it's created under not profiled code
        spanIdsLogged$profiler = logSpanIdsNow$profiler();
    }

    /** Called before {@code start()}. */
    void beforeStart$profiler() {
        spanIdsLogged$profiler = false;
    }

    /**
     * Called after {@code start()}, which the rule leaves out of the call tree. From 4.11 to 5.1,
     * {@code start()} starts the span without calling {@code start(long)}. Other releases delegate
     * to {@code start(long)}, whose hook has written the IDs by the time this one runs.
     *
     * <p>{@code start()} can run outside any profiled call, so the check creates no profiler state
     * for the thread.</p>
     */
    void logSpanIdsAfterStart$profiler() {
        if (spanIdsLogged$profiler || !TraceIds.inProfiledCall()) {
            return;
        }
        logSpanIdsNow$profiler();
    }

    /** Writes the IDs of a sampled span and returns whether it wrote them. */
    private boolean logSpanIdsNow$profiler() {
        TraceContext context = context();
        if (context == null) {
            return false;
        }
        // The decision is null while it is deferred, and such a span is skipped like an unsampled one
        if (!Boolean.TRUE.equals(context.sampled())) {
            return false;
        }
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
        return true;
    }

    void logTag$profiler(String name, String value) {
        if(Profiler.getState().sp <= 1) return; //Do not log traceId/SpanId if it's created under not profiled code
        Profiler.event(value, name);
    }
}
