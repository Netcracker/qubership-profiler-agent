package brave.propagation;

import com.netcracker.profiler.agent.TraceIds;

public class CurrentTraceContext {
    /**
     * The default current-context implementation before Brave 5.2.0. From 5.2.0 on it inherits
     * {@code newScope} from {@link ThreadLocalCurrentTraceContext}, and the hook lives there.
     */
    @SuppressWarnings("UnusedNestedClass")
    public static class Default {
        /** Where the context is kept, see {@link ThreadLocalCurrentTraceContext#local}. */
        ThreadLocal<TraceContext> local;

        /**
         * Reports the context that has just become current on this thread, see
         * {@link ThreadLocalCurrentTraceContext#recordCurrentSpan$profiler}.
         */
        public void recordCurrentSpan$profiler(TraceContext context) {
            boolean sampled = context != null && Boolean.TRUE.equals(context.sampled());
            TraceIds.recordCurrentSpan(TraceIds.BRAVE_STORAGE,
                    sampled ? context.traceIdString() : null,
                    sampled ? TraceIds.toSpanIdString(context.spanId()) : null,
                    false,
                    local instanceof InheritableThreadLocal);
        }
    }
}
