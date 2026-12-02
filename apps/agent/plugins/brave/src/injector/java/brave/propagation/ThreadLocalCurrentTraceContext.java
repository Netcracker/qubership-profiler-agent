package brave.propagation;

import com.netcracker.profiler.agent.TraceIds;

/**
 * The default current-context implementation from Brave 5.2.0 on.
 *
 * <p>The hooks report outside a profiled call too. {@code CurrentTraceContext.wrap} makes the
 * context current before the task runs, so the call that the task starts finds the span through
 * what {@code TraceIds} remembers for the thread. Closing a scope restores the previous context
 * without calling {@code newScope}, so every scope class reports the context it restores.</p>
 */
public class ThreadLocalCurrentTraceContext {
    /**
     * Reports the context that has just become current on this thread, which covers a thread that
     * continues a trace without starting a span of its own. A null context clears the current span.
     * An unsampled span, and one whose sampling decision is deferred, counts as no span.
     */
    public void recordCurrentSpan$profiler(TraceContext context) {
        boolean sampled = context != null && Boolean.TRUE.equals(context.sampled());
        TraceIds.recordCurrentSpan(TraceIds.BRAVE_STORAGE,
                sampled ? context.traceIdString() : null,
                sampled ? TraceIds.toSpanIdString(context.spanId()) : null,
                false);
    }

    /** Reports that {@code clear()} has removed the current context. */
    public void clearCurrentSpan$profiler() {
        TraceIds.restoreCurrentSpan(TraceIds.BRAVE_STORAGE, null, null, false);
    }

    /** The scope that restores a previous context, from Brave 5.12.0 on. */
    @SuppressWarnings("UnusedNestedClass")
    static final class RevertToPreviousScope {
        TraceContext previous;

        /** Reports the context that closing this scope has just restored. */
        public void restoreCurrentSpan$profiler() {
            TraceContext context = previous;
            boolean sampled = context != null && Boolean.TRUE.equals(context.sampled());
            TraceIds.restoreCurrentSpan(TraceIds.BRAVE_STORAGE,
                    sampled ? context.traceIdString() : null,
                    sampled ? TraceIds.toSpanIdString(context.spanId()) : null,
                    false);
        }
    }

    /** The scope that leaves no context current, from Brave 5.12.0 on. */
    @SuppressWarnings("UnusedNestedClass")
    static final class RevertToNullScope {
        /** Reports that closing this scope has left no context current. */
        public void restoreCurrentSpan$profiler() {
            TraceIds.restoreCurrentSpan(TraceIds.BRAVE_STORAGE, null, null, false);
        }
    }
}
