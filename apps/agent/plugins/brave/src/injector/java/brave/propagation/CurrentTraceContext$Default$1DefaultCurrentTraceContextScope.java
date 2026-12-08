package brave.propagation;

import com.netcracker.profiler.agent.TraceIds;

/**
 * The scope that {@code CurrentTraceContext.Default.newScope} returns before Brave 5.2.0.
 *
 * <p>It is a local class of {@code newScope}, so this stub spells out its binary name, and
 * {@code val$previous} is the field the compiler made for the captured {@code previous}.</p>
 */
class CurrentTraceContext$Default$1DefaultCurrentTraceContextScope {
    TraceContext val$previous;

    /** Reports the context that closing this scope has just restored. */
    public void restoreCurrentSpan$profiler() {
        TraceContext context = val$previous;
        boolean sampled = context != null && Boolean.TRUE.equals(context.sampled());
        TraceIds.restoreCurrentSpan(TraceIds.BRAVE_STORAGE,
                sampled ? context.traceIdString() : null,
                sampled ? TraceIds.toSpanIdString(context.spanId()) : null,
                false);
    }
}
