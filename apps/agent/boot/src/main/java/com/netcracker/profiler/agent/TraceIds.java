package com.netcracker.profiler.agent;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Records the distributed-tracing identifiers of the call the current thread is profiling.
 *
 * <p>A tracer reports the same span more than once: when it creates the span, when it makes the span
 * current, and again on every thread the context is handed to. Each identifier is therefore kept in
 * {@link CallInfo}, and an event is written only when the value differs from the last one recorded
 * for the call.</p>
 *
 * <p>Nothing is recorded outside a profiled call, because there is no call to attach the events
 * to. The span that is current on the thread is the exception: a tracer makes it current before
 * the call starts whenever it hands a context to another thread, so it is remembered for the
 * thread, and a call that stays in the dump records the span it started under. A call shorter than
 * {@code minimal_logged_duration} that writes no event is dropped, and records nothing.</p>
 *
 * <p>A storage whose context a new thread inherits, as the default one in Brave does, says so when
 * it reports a span. A thread started while such a span is current starts with that span
 * remembered, so its first call records it although nothing makes a context current on it.</p>
 *
 * <p>The remembered span is kept apart from {@link LocalState}, and no method here creates one. A
 * thread that only passes contexts along, such as a virtual thread that runs a single task, gets no
 * profiler buffer.</p>
 */
public final class TraceIds {
    public static final String TRACE_ID = "trace.id";
    public static final String SPAN_ID = "span.id";
    public static final String PARENT_SPAN_ID = "parent.span.id";
    private static final String END_TO_END_ID = "end.to.end.id";

    /*
     * The context storages a current span is reported from. Plugin code compiled against a released
     * agent has their values inlined, so a released value never changes. STORAGES_BY_RANK sets the
     * order in which a call prefers their spans.
     */
    /** The default context storage of the OpenTelemetry API that the application brings. */
    public static final int APPLICATION_STORAGE = 0;
    /** The relocated context storage of the OpenTelemetry Java agent. */
    public static final int AGENT_STORAGE = 1;
    /**
     * The current trace context of Brave: {@code ThreadLocalCurrentTraceContext}, or
     * {@code CurrentTraceContext.Default} before Brave 5.2.0.
     */
    public static final int BRAVE_STORAGE = 2;
    /** The default scope manager of OpenTracing, {@code ThreadLocalScopeManager}, which Jaeger uses. */
    public static final int OPENTRACING_STORAGE = 3;
    private static final int STORAGE_COUNT = 4;

    /** The storages in the order a call prefers their spans, see {@link CurrentSpans#preferredStorage}. */
    private static final int[] STORAGES_BY_RANK = {
            APPLICATION_STORAGE, BRAVE_STORAGE, OPENTRACING_STORAGE, AGENT_STORAGE
    };
    /** The position of each storage in {@link #STORAGES_BY_RANK}. */
    private static final int[] RANKS = new int[STORAGE_COUNT];

    static {
        for (int rank = 0; rank < STORAGE_COUNT; rank++) {
            RANKS[STORAGES_BY_RANK[rank]] = rank;
        }
    }

    private static final int TRACEPARENT_LENGTH = 55;
    private static final int TRACE_ID_START = 3;
    private static final int TRACE_ID_END = 35;
    private static final int PARENT_ID_START = 36;
    private static final int PARENT_ID_END = 52;
    private static final int B3_SPAN_ID_LENGTH = 16;

    /**
     * The spans current on this thread, or null while no span has been current on it. A thread that
     * looked for inherited spans and found none holds {@link #NOTHING_INHERITED} instead of null.
     */
    private static final ThreadLocal<CurrentSpans> CURRENT_SPANS = new ThreadLocal<CurrentSpans>();

    /**
     * The spans of a thread that has held a span of an inheritable storage: the same object as
     * {@link #CURRENT_SPANS}. A new thread starts with the spans of the storages that its parent
     * marked inheritable, and takes them over on its first lookup, see {@link #currentSpans}.
     *
     * <p>{@code CURRENT_SPANS} is a plain {@code ThreadLocal}, so a thread whose spans no new thread
     * inherits gets no inheritable thread-local map from the profiler, and its children copy none.</p>
     *
     * <p>Once set, the entry stays for the life of the thread, including after the last inheritable
     * span is cleared. A thread started after that copies the entry with a null value and drops it
     * on its first lookup. Removing the entry instead would make the next inheritable span set it
     * again, and {@code ThreadLocalMap.set} allocates a new entry each time. On a pooled worker that
     * happens at every outermost scope, far more often than the worker starts a thread.</p>
     */
    private static final ThreadLocal<CurrentSpans> INHERITED_SPANS = new InheritableThreadLocal<CurrentSpans>() {
        @Override
        protected CurrentSpans childValue(CurrentSpans parent) {
            return parent == null ? null : parent.inheritableCopy();
        }
    };

    /**
     * Set once a storage has reported a span that new threads inherit. Until then no thread looks
     * at {@link #INHERITED_SPANS}: a lookup gives a thread that has no inheritable thread-local map
     * one, even when it finds nothing.
     */
    private static volatile boolean inheritanceUsed;

    /**
     * The value of {@link #CURRENT_SPANS} on a thread that found no inherited spans and has not held
     * a span since. A thread inherits only when it is created, so its later lookups skip
     * {@link #INHERITED_SPANS}.
     */
    private static final CurrentSpans NOTHING_INHERITED = new CurrentSpans(-1);

    /**
     * Changes on every configuration reload. Spans remembered under an earlier value are ignored,
     * see {@link #forgetCurrentSpans}.
     */
    private static final AtomicInteger GENERATION = new AtomicInteger();

    /**
     * By context storage class, a single flag set once a hook in the class has failed to link the
     * trace API, see {@link #traceApiMissing}.
     */
    private static final ClassValue<boolean[]> TRACE_API_MISSING = new ClassValue<boolean[]>() {
        @Override
        protected boolean[] computeValue(Class<?> storageClass) {
            return new boolean[1];
        }
    };

    private TraceIds() {
    }

    /**
     * Declares the identifiers this class records as indexed call parameters, so that a call can be
     * found by any of them.
     *
     * <p>Every plugin that records them calls this method: the servlet plugins read propagation
     * headers without any tracer plugin installed.</p>
     */
    public static void declareParameters(Configuration_01 configuration) {
        configuration.getParameterInfo(TRACE_ID).index(true).list(true);
        configuration.getParameterInfo(SPAN_ID).index(true).list(false).order(800);
        configuration.getParameterInfo(PARENT_SPAN_ID).index(true).list(false).order(810);
    }

    /**
     * Records a span that runs in this process.
     *
     * <p>When this is the first identifier the call records, the span the call started under is
     * recorded first, see {@link #recordSpanAtCallStart}. The call can therefore get identifiers even
     * when both arguments are null.</p>
     *
     * @param traceId the trace the span belongs to, or null to leave the trace as it is
     * @param spanId the span, or null to leave the span as it is
     */
    public static void recordSpan(String traceId, String spanId) {
        LocalState state = callState();
        if (state == null) {
            return;
        }
        recordSpanAtCallStart(state);
        recordSpan(state, traceId, spanId);
    }

    /**
     * Records a span that a tracer has just started, unless a storage that ranks before the tracer's
     * own holds a span of another trace.
     *
     * <p>The ranking is the one {@link #recordCurrentSpan} applies. An application can start a span
     * of one tracer while the span of another tracer is current, and the call then keeps the trace
     * of the storage that ranks first. A span of the same trace, as a bridge between two tracers
     * creates, is recorded.</p>
     *
     * @param storage the storage the tracer makes its spans current in, one of the
     *     {@code *_STORAGE} constants
     * @param traceId the trace the span belongs to
     * @param spanId the span
     */
    public static void recordStartedSpan(int storage, String traceId, String spanId) {
        LocalState state = callState();
        if (state == null) {
            return;
        }
        recordSpanAtCallStart(state);
        CurrentSpans spans = currentSpans(false);
        if (spans != null && spans.outrankedByAnotherTrace(storage, traceId)) {
            return;
        }
        recordSpan(state, traceId, spanId);
    }

    /**
     * Returns the ID as 16 lowercase hex characters, zero-padded on the left: the form that B3 and
     * W3C Trace Context use on the wire.
     */
    public static String toSpanIdString(long spanId) {
        char[] chars = new char[16];
        for (int i = 15; i >= 0; i--) {
            chars[i] = Character.forDigit((int) (spanId & 0xf), 16);
            spanId >>>= 4;
        }
        return new String(chars);
    }

    /**
     * Records a span whose OpenTelemetry span context is remote, usually the span of the caller that
     * propagated its context to this process. It becomes {@code parent.span.id}.
     *
     * <p>When this is the first identifier the call records, the span the call started under is
     * recorded first, see {@link #recordSpanAtCallStart}. The call can therefore get identifiers even
     * when both arguments are null.</p>
     *
     * @param traceId the trace the caller's span belongs to, or null to leave the trace as it is
     * @param parentSpanId the caller's span, or null to leave the parent as it is
     */
    public static void recordRemoteParent(String traceId, String parentSpanId) {
        LocalState state = callState();
        if (state == null) {
            return;
        }
        recordSpanAtCallStart(state);
        recordRemoteParent(state, traceId, parentSpanId);
    }

    /**
     * Records the remote parent of a span that a tracer has just started, unless a storage that
     * ranks before the tracer's own holds a span of another trace, as {@link #recordStartedSpan}
     * does for the span itself.
     *
     * @param storage the storage the tracer makes its spans current in, one of the
     *     {@code *_STORAGE} constants
     * @param traceId the trace the caller's span belongs to
     * @param parentSpanId the caller's span
     */
    public static void recordStartedSpanRemoteParent(int storage, String traceId, String parentSpanId) {
        LocalState state = callState();
        if (state == null) {
            return;
        }
        recordSpanAtCallStart(state);
        CurrentSpans spans = currentSpans(false);
        if (spans != null && spans.outrankedByAnotherTrace(storage, traceId)) {
            return;
        }
        recordRemoteParent(state, traceId, parentSpanId);
    }

    /**
     * Records the span that has just become current in a context storage, and remembers it for the
     * calls that start on this thread while it stays current.
     *
     * <p>A storage that reports through this method must report every scope it closes through
     * {@link #restoreCurrentSpan}. Otherwise the span outlives its scope here, and a later call on
     * the thread records a trace it does not belong to.</p>
     *
     * <p>Attaching the span that is current already changes nothing, so it records nothing either:
     * the call keeps a span created in it after that span became current.</p>
     *
     * <p>A span is remembered but not recorded while a storage that ranks before its own holds a
     * span: the storages can belong to different traces, and the call follows one of them at a
     * time. The application's OpenTelemetry storage ranks first, then Brave and OpenTracing, and the
     * agent's storage last, because the application code does not see the agent's spans. A change
     * in an outranked storage records nothing at all, so a short call that writes no event is still
     * dropped.</p>
     *
     * <p>A span that becomes current in a storage that ranks first is recorded even when the call
     * has recorded a span of another trace already, from a storage that ranks lower or from the
     * same storage. The call then records both values of {@code trace.id}, which is a list.
     * {@code span.id} and {@code parent.span.id} keep a single value each, so in such a call they
     * can belong to different traces.</p>
     *
     * @param storage one of the {@code *_STORAGE} constants. Each storage is tracked apart: the Java
     *     agent keeps its own beside the application's when its API bridge is disabled, and an
     *     application can use more than one tracer.
     * @param traceId the trace the span belongs to, or null when no span is current anymore
     * @param spanId the span, or null when no span is current anymore
     * @param remote the {@code isRemote} flag of the OpenTelemetry span context, which a context
     *     extracted from propagation headers carries. Such a span is recorded as
     *     {@code parent.span.id}, the parent of the work on this thread.
     */
    public static void recordCurrentSpan(int storage, String traceId, String spanId, boolean remote) {
        recordCurrentSpan(storage, traceId, spanId, remote, false);
    }

    /**
     * Records the span that has just become current in a context storage, as
     * {@link #recordCurrentSpan(int, String, String, boolean)} does, for a storage whose context a
     * new thread may inherit.
     *
     * @param inheritable true when the storage keeps its context in an {@link InheritableThreadLocal}.
     *     A thread started while the span stays current then starts with the span remembered. A
     *     scope restored later keeps the value the storage last reported.
     */
    public static void recordCurrentSpan(int storage, String traceId, String spanId, boolean remote,
            boolean inheritable) {
        CurrentSpans spans = currentSpans(traceId != null);
        if (spans == null) {
            return;
        }
        spans.inheritable[storage] = inheritable;
        if (inheritable && traceId != null && !spans.inheritedByNewThreads) {
            spans.inheritedByNewThreads = true;
            inheritanceUsed = true;
            INHERITED_SPANS.set(spans);
        }
        if (spans.holds(storage, traceId, spanId, remote)) {
            return;
        }
        if (spans.outranked(storage)) {
            spans.set(storage, traceId, spanId, remote);
            return;
        }
        LocalState state = callState();
        if (state != null) {
            // The call started under the span that is about to be forgotten
            recordSpanAtCallStart(state);
        }
        spans.set(storage, traceId, spanId, remote);
        if (state != null && spans.preferredStorage() == storage) {
            recordCurrentSpan(state, spans, storage);
        }
    }

    /**
     * Remembers the span that is current in a context storage again after a scope was closed.
     *
     * <p>The call in progress records nothing here. Its {@code span.id} stays the last span it
     * recorded, which is the last span made current in it or a span created in it after that.</p>
     *
     * <p>A scope whose context had the same span, such as one that added only baggage, restores
     * the span already remembered. That changes nothing and records nothing, so a short call that
     * writes no event is still dropped. The same goes for a scope of a storage that another storage
     * outranks.</p>
     *
     * @param storage one of the {@code *_STORAGE} constants
     * @param traceId the trace the span belongs to, or null when no span is current anymore
     * @param spanId the span, or null when no span is current anymore
     * @param remote the {@code isRemote} flag of the OpenTelemetry span context
     */
    public static void restoreCurrentSpan(int storage, String traceId, String spanId, boolean remote) {
        CurrentSpans spans = currentSpans(traceId != null);
        if (spans == null || spans.holds(storage, traceId, spanId, remote)) {
            return;
        }
        if (spans.outranked(storage)) {
            spans.set(storage, traceId, spanId, remote);
            return;
        }
        LocalState state = callState();
        if (state != null) {
            recordSpanAtCallStart(state);
        }
        spans.set(storage, traceId, spanId, remote);
    }

    /**
     * Forgets the span remembered on every thread.
     *
     * <p>The configuration reloader calls this after a reload, because a reload can remove the hook
     * that reports a closed scope. A span remembered before the reload would then stay with its
     * thread, and every later call there would record it. A span that is still current is reported
     * again the next time a context is attached on the thread.</p>
     */
    public static void forgetCurrentSpans() {
        GENERATION.incrementAndGet();
    }

    /**
     * Tells whether a hook in a context storage class has found the OpenTelemetry trace API
     * missing, see {@link #markTraceApiMissing}.
     *
     * <p>An application can use {@code opentelemetry-context} without {@code opentelemetry-api}.
     * The storage hooks read spans through the trace API, so each of them returns at once when
     * this is true. Otherwise every context change would throw {@code NoClassDefFoundError} again.
     * No class is loaded to find the answer, so an application that has the API pays nothing for
     * the check beyond the lookup.</p>
     *
     * @param storageClass the storage class, or its scope class, that the hook is injected into
     */
    public static boolean traceApiMissing(Class<?> storageClass) {
        return TRACE_API_MISSING.get(storageClass)[0];
    }

    /**
     * Records that a hook in a context storage class has failed to link the trace API, so that the
     * hooks of the class return at once from then on.
     *
     * @param storageClass the storage class, or its scope class, that the hook is injected into
     */
    public static void markTraceApiMissing(Class<?> storageClass) {
        TRACE_API_MISSING.get(storageClass)[0] = true;
    }

    /**
     * Tells whether a profiled call is in progress on this thread. A hook that runs outside the call
     * tree checks this instead of {@link Profiler#getState}, which registers the thread and gives it
     * a buffer.
     */
    public static boolean inProfiledCall() {
        return callState() != null;
    }

    /**
     * Returns the state of the profiled call on this thread, or null when no call is in progress.
     *
     * <p>Unlike {@link Profiler#getState}, this creates no state, and so no buffer, for a thread
     * that is not profiled.</p>
     */
    private static LocalState callState() {
        LocalState state = ProfilerData.activeThreads.get(Thread.currentThread());
        return state == null || state.sp == 0 ? null : state;
    }

    /**
     * Returns the spans remembered on this thread, creating them when {@code create} is true. Spans
     * remembered before the last configuration reload are dropped.
     */
    private static CurrentSpans currentSpans(boolean create) {
        CurrentSpans spans = CURRENT_SPANS.get();
        if (spans == null && inheritanceUsed) {
            spans = INHERITED_SPANS.get();
            if (spans != null) {
                CURRENT_SPANS.set(spans);
            } else {
                // get() has left an entry, and a thread whose map has entries passes a copy of the
                // map to every thread it starts. Java 21 does not copy an empty map.
                INHERITED_SPANS.remove();
                CURRENT_SPANS.set(NOTHING_INHERITED);
            }
        } else if (spans == NOTHING_INHERITED) {
            spans = null;
        }
        int generation = GENERATION.get();
        if (spans != null && spans.generation == generation) {
            return spans;
        }
        if (spans != null) {
            CURRENT_SPANS.remove();
            if (spans.inheritedByNewThreads) {
                INHERITED_SPANS.remove();
            }
        }
        if (!create) {
            return null;
        }
        spans = new CurrentSpans(generation);
        CURRENT_SPANS.set(spans);
        return spans;
    }

    /**
     * Records the span that was current when the call started, unless the call has tried already.
     * Of the storages, the one {@link CurrentSpans#preferredStorage} picks supplies it.
     *
     * <p>{@code TraceIds} gets no notice when a call starts, so the spans are recorded on the first
     * of these: another identifier is recorded, a current span changes, or the call reaches
     * {@code LocalState.callFinished}. A remembered span changes only after this method has run, so
     * the spans are still the ones the call started under.</p>
     *
     * <p>A call shorter than {@code minimal_logged_duration} that writes no event is dropped without
     * reaching {@code callFinished}, so it records no span. Recording the span at the start would
     * write an event, which flushes the call and keeps it in the dump.</p>
     */
    static void recordSpanAtCallStart(LocalState state) {
        CallInfo callInfo = state.callInfo;
        if (callInfo.spanAtCallStartRecorded) {
            return;
        }
        callInfo.spanAtCallStartRecorded = true;
        CurrentSpans spans = currentSpans(false);
        if (spans != null) {
            recordCurrentSpan(state, spans, spans.preferredStorage());
        }
    }

    private static void recordCurrentSpan(LocalState state, CurrentSpans spans, int storage) {
        String traceId = spans.traceIds[storage];
        if (traceId == null) {
            return;
        }
        if (spans.remote[storage]) {
            recordRemoteParent(state, traceId, spans.spanIds[storage]);
        } else {
            recordSpan(state, traceId, spans.spanIds[storage]);
        }
    }

    private static void recordSpan(LocalState state, String traceId, String spanId) {
        CallInfo callInfo = state.callInfo;
        recordTraceId(state, traceId);
        if (spanId != null && !spanId.equals(callInfo.getSpanId())) {
            callInfo.setSpanId(spanId);
            event(state, spanId, SPAN_ID);
        }
    }

    private static void recordRemoteParent(LocalState state, String traceId, String parentSpanId) {
        CallInfo callInfo = state.callInfo;
        recordTraceId(state, traceId);
        if (parentSpanId != null && !parentSpanId.equals(callInfo.getParentSpanId())) {
            callInfo.setParentSpanId(parentSpanId);
            event(state, parentSpanId, PARENT_SPAN_ID);
        }
    }

    /**
     * Returns the trace ID and the caller's span ID from the propagation headers of an incoming
     * request, in that order, or null when no header carries them.
     *
     * <p>A request carries one context, so one header supplies both IDs, in this order of
     * precedence: {@code traceparent}, the single B3 header {@code b3}, and then the B3 multi
     * headers. A header that is missing or malformed is skipped. B3 propagation itself prefers
     * {@code b3} to the multi headers.</p>
     *
     * @param traceparent the W3C Trace Context {@code traceparent} header, or null
     * @param b3 the {@code b3} header, or null
     * @param b3TraceId the {@code X-B3-TraceId} header, or null
     * @param b3SpanId the {@code X-B3-SpanId} header, or null
     */
    public static String[] propagationIds(String traceparent, String b3, String b3TraceId, String b3SpanId) {
        String[] ids = traceparentIds(traceparent);
        if (ids == null) {
            ids = b3Ids(b3);
        }
        if (ids == null) {
            ids = b3MultiIds(b3TraceId, b3SpanId);
        }
        return ids;
    }

    /**
     * Records the trace and the caller's span from the propagation headers of an incoming request,
     * see {@link #propagationIds}.
     */
    public static void recordPropagationHeaders(String traceparent, String b3, String b3TraceId, String b3SpanId) {
        recordPropagationIds(propagationIds(traceparent, b3, b3TraceId, b3SpanId));
    }

    /**
     * Records the IDs that {@link #propagationIds} returned for an incoming request, unless the call
     * has recorded another trace already.
     *
     * <p>The headers are a fallback for a call that has no span of its own. A tracer whose
     * propagators read a different header than the one ranked first here, such as a tracer that
     * reads only {@code b3} for a request that also carries {@code traceparent}, continues another
     * trace. The call keeps the IDs of that trace, so that they all belong to the same one.</p>
     *
     * @param ids the trace ID and the caller's span ID, or null to record nothing
     */
    public static void recordPropagationIds(String[] ids) {
        if (ids == null) {
            return;
        }
        LocalState state = callState();
        if (state == null) {
            return;
        }
        recordSpanAtCallStart(state);
        String recordedTraceId = state.callInfo.getTraceId();
        if (recordedTraceId != null && !recordedTraceId.equals(ids[0])) {
            return;
        }
        recordRemoteParent(state, ids[0], ids[1]);
    }

    /**
     * Returns the trace ID and the span ID of the B3 multi headers that Zipkin defines,
     * {@code X-B3-TraceId} and {@code X-B3-SpanId}, or null unless both are valid.
     *
     * <p>The trace ID is returned as received, so a 64-bit ID stays 16 characters. A tracer that
     * pads it to 128 bits later records the padded form as a new value.</p>
     */
    static String[] b3MultiIds(String traceId, String spanId) {
        if (traceId == null || spanId == null) {
            return null;
        }
        traceId = traceId.trim();
        spanId = spanId.trim();
        if (isB3TraceId(traceId, 0, traceId.length()) && isB3SpanId(spanId, 0, spanId.length())) {
            return new String[]{traceId, spanId};
        }
        return null;
    }

    /**
     * Returns the {@code TraceId} and {@code SpanId} fields of a B3 single header, in that order, or
     * null when the header is missing or malformed, or carries only a sampling decision.
     *
     * <p>{@code SpanId} is the span of the caller, so it becomes the {@code parent.span.id} of the
     * call. The optional {@code ParentSpanId} field is the caller's own parent: it is validated, but
     * not returned.</p>
     */
    static String[] b3Ids(String b3) {
        String value = b3WithIds(b3);
        if (value == null) {
            return null;
        }
        int spanStart = value.indexOf('-') + 1;
        return new String[]{value.substring(0, spanStart - 1), value.substring(spanStart, spanStart + B3_SPAN_ID_LENGTH)};
    }

    /**
     * Returns the trimmed header when it has the shape
     * {@code traceid-spanid[-sampling[-parentspanid]]}, and null otherwise.
     *
     * <p>The trace ID is 16 or 32 lowercase hex characters and each span ID is 16. None of the IDs
     * present may be all zeros. The sampling state is {@code 0}, {@code 1}, or {@code d}. A header
     * that is only a sampling state is valid B3, but it carries no IDs, so it yields null as
     * well.</p>
     *
     * <p>{@code traceid-spanid-parentspanid} is accepted too. The specification leaves the sampling
     * state out only at the end, but Brave writes this form when sampling is deferred, and reads
     * it.</p>
     */
    private static String b3WithIds(String b3) {
        if (b3 == null) {
            return null;
        }
        String value = b3.trim();
        int length = value.length();
        int spanStart = value.indexOf('-') + 1;
        int spanEnd = spanStart + B3_SPAN_ID_LENGTH;
        if (spanStart == 0 || !isB3TraceId(value, 0, spanStart - 1)
                || spanEnd > length || !isB3SpanId(value, spanStart, spanEnd)) {
            return null;
        }
        if (spanEnd == length) {
            return value;
        }
        if (length == spanEnd + 1 + B3_SPAN_ID_LENGTH && value.charAt(spanEnd) == '-'
                && isB3SpanId(value, spanEnd + 1, length)) {
            // traceid-spanid-parentspanid: Brave writes a deferred sampling decision this way
            return value;
        }
        // "-" and the sampling state
        int samplingEnd = spanEnd + 2;
        if (samplingEnd > length || value.charAt(spanEnd) != '-' || "01d".indexOf(value.charAt(spanEnd + 1)) < 0) {
            return null;
        }
        if (samplingEnd == length) {
            return value;
        }
        int parentStart = samplingEnd + 1;
        if (value.charAt(samplingEnd) != '-' || length != parentStart + B3_SPAN_ID_LENGTH
                || !isB3SpanId(value, parentStart, length)) {
            return null;
        }
        return value;
    }

    private static boolean isB3TraceId(String value, int start, int end) {
        int length = end - start;
        return (length == B3_SPAN_ID_LENGTH || length == 2 * B3_SPAN_ID_LENGTH) && isNonZeroHex(value, start, end);
    }

    private static boolean isB3SpanId(String value, int start, int end) {
        return end - start == B3_SPAN_ID_LENGTH && isNonZeroHex(value, start, end);
    }

    /**
     * Returns the {@code trace-id} and {@code parent-id} fields of a {@code traceparent} header, in
     * that order, or null when the header is missing or is not valid under W3C Trace Context.
     */
    static String[] traceparentIds(String traceparent) {
        String value = validTraceparent(traceparent);
        if (value == null) {
            return null;
        }
        return new String[]{value.substring(TRACE_ID_START, TRACE_ID_END), value.substring(PARENT_ID_START, PARENT_ID_END)};
    }

    /**
     * Returns the trimmed header when it has the shape {@code version-traceid-parentid-flags}, and
     * null otherwise.
     *
     * <p>Version {@code 00} is exactly 55 characters. A later version may append fields after
     * another dash, and the specification tells a reader to parse the first four as version
     * {@code 00}. Version {@code ff} is forbidden, and so are an all-zero trace ID and an all-zero
     * parent ID.</p>
     */
    private static String validTraceparent(String traceparent) {
        if (traceparent == null) {
            return null;
        }
        String value = traceparent.trim();
        int length = value.length();
        if (length < TRACEPARENT_LENGTH
                || value.charAt(2) != '-'
                || value.charAt(TRACE_ID_END) != '-'
                || value.charAt(PARENT_ID_END) != '-') {
            return null;
        }
        boolean firstVersion = value.charAt(0) == '0' && value.charAt(1) == '0';
        if (firstVersion ? length != TRACEPARENT_LENGTH
                : length > TRACEPARENT_LENGTH && value.charAt(TRACEPARENT_LENGTH) != '-') {
            return null;
        }
        if (value.charAt(0) == 'f' && value.charAt(1) == 'f') {
            return null;
        }
        if (!isHex(value, 0, 2) || !isHex(value, PARENT_ID_END + 1, TRACEPARENT_LENGTH)
                || !isNonZeroHex(value, TRACE_ID_START, TRACE_ID_END)
                || !isNonZeroHex(value, PARENT_ID_START, PARENT_ID_END)) {
            return null;
        }
        return value;
    }

    private static boolean isHex(String value, int start, int end) {
        for (int i = start; i < end; i++) {
            char c = value.charAt(i);
            if ((c < '0' || c > '9') && (c < 'a' || c > 'f')) {
                return false;
            }
        }
        return true;
    }

    private static boolean isNonZeroHex(String value, int start, int end) {
        if (!isHex(value, start, end)) {
            return false;
        }
        for (int i = start; i < end; i++) {
            if (value.charAt(i) != '0') {
                return true;
            }
        }
        return false;
    }

    private static void recordTraceId(LocalState state, String traceId) {
        if (traceId == null) {
            return;
        }
        CallInfo callInfo = state.callInfo;
        if (callInfo.getEndToEndId() == null) {
            // Not setEndToEndId: its event would be lost when the call is finishing, see event()
            event(state, callInfo.storeEndToEndId(traceId), END_TO_END_ID);
        }
        callInfo.setTraceId(traceId);
        if (callInfo.traceIdChanged()) {
            event(state, traceId, TRACE_ID);
        }
    }

    private static void event(LocalState state, String value, String name) {
        int tagId = DumperConstants.DATA_TAG_RECORD | ProfilerData.resolveTag(name);
        if (state.sp == 0) {
            // The call is finishing. LocalState ignores events at this point, so the event goes
            // to the buffer directly, as the CallInfo of the call does.
            state.buffer.event(value, tagId);
        } else {
            state.event(value, tagId);
        }
    }

    /**
     * The span current in each context storage of a thread, indexed by the {@code *_STORAGE}
     * constants. A slot with a null trace ID has no span.
     */
    private static final class CurrentSpans {
        /** The value of {@link TraceIds#GENERATION} the spans were remembered under. */
        final int generation;
        final String[] traceIds = new String[STORAGE_COUNT];
        final String[] spanIds = new String[STORAGE_COUNT];
        final boolean[] remote = new boolean[STORAGE_COUNT];
        /** Whether a new thread inherits the span of each storage, see {@link #inheritableCopy}. */
        final boolean[] inheritable = new boolean[STORAGE_COUNT];
        /** Whether these spans are the value of {@link TraceIds#INHERITED_SPANS} on their thread. */
        boolean inheritedByNewThreads;

        CurrentSpans(int generation) {
            this.generation = generation;
        }

        /**
         * Returns the spans a thread started now inherits: those of the storages marked inheritable,
         * or null when none of them holds a span.
         */
        CurrentSpans inheritableCopy() {
            CurrentSpans copy = null;
            for (int storage = 0; storage < STORAGE_COUNT; storage++) {
                if (inheritable[storage] && traceIds[storage] != null) {
                    if (copy == null) {
                        copy = new CurrentSpans(generation);
                    }
                    copy.set(storage, traceIds[storage], spanIds[storage], remote[storage]);
                    copy.inheritable[storage] = true;
                    copy.inheritedByNewThreads = true;
                }
            }
            return copy;
        }

        /**
         * The storage whose span a call records: the first one that holds a span, in the order of
         * {@link TraceIds#STORAGES_BY_RANK}. When none holds a span, the last storage is returned.
         */
        int preferredStorage() {
            return STORAGES_BY_RANK[firstHolding(STORAGE_COUNT - 1)];
        }

        /**
         * Tells whether another storage holds a span that a call records in preference to the span
         * of {@code storage}, whatever that span is.
         */
        boolean outranked(int storage) {
            int rank = RANKS[storage];
            return firstHolding(rank) < rank;
        }

        /**
         * Tells whether a storage that ranks before {@code storage} holds a span of a trace other
         * than {@code traceId}.
         */
        boolean outrankedByAnotherTrace(int storage, String traceId) {
            int rank = RANKS[storage];
            int first = firstHolding(rank);
            return first < rank && !traceIds[STORAGES_BY_RANK[first]].equals(traceId);
        }

        /** Returns the rank of the first storage ranked before {@code limit} that holds a span, or {@code limit}. */
        private int firstHolding(int limit) {
            for (int rank = 0; rank < limit; rank++) {
                if (traceIds[STORAGES_BY_RANK[rank]] != null) {
                    return rank;
                }
            }
            return limit;
        }

        boolean holds(int storage, String traceId, String spanId, boolean remote) {
            return eq(traceIds[storage], traceId) && eq(spanIds[storage], spanId) && this.remote[storage] == remote;
        }

        void set(int storage, String traceId, String spanId, boolean remote) {
            traceIds[storage] = traceId;
            spanIds[storage] = spanId;
            this.remote[storage] = remote;
        }

        private static boolean eq(String a, String b) {
            return a == null ? b == null : a.equals(b);
        }
    }
}
