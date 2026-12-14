package com.netcracker.profiler.tracing

import com.netcracker.profiler.agent.CallInfo
import com.netcracker.profiler.agent.DumperConstants
import com.netcracker.profiler.agent.Profiler
import com.netcracker.profiler.agent.ProfilerData
import com.netcracker.profiler.agent.TimerCache
import com.netcracker.profiler.agent.TraceIds
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.SpanContext
import io.opentelemetry.api.trace.TraceFlags
import io.opentelemetry.api.trace.TraceState
import io.opentelemetry.context.Context
import io.opentelemetry.context.ContextKey
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.export.SpanExporter
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import java.net.URLClassLoader

/**
 * Runs under the agent and reads back the IDs stored for the profiled call: the ones the
 * `opentelemetry` plugin takes from the OpenTelemetry SDK, and the ones `TraceIds` takes from
 * propagation headers.
 *
 * The dump carries the IDs only as events, so the tests that matter for the dump read the events
 * through [CallEvents]. The `CallInfo` fields are set before each event is written. The event names
 * are spelled out rather than taken from `TraceIds`, so a renamed constant fails here.
 */
class TraceIdsUnderAgentTest {
    // A processor keeps SDK tracing enabled even though these tests do not export spans.
    private val tracer = SdkTracerProvider.builder()
        .addSpanProcessor(SimpleSpanProcessor.create(SpanExporter.composite()))
        .build()
        .get("test")

    private fun <T> profiled(body: () -> T): T {
        Profiler.enter("OpenTelemetryTraceIdsTest.profiled")
        try {
            return body()
        } finally {
            Profiler.exit()
        }
    }

    private fun callInfo(): CallInfo = Profiler.getState().callInfo

    /**
     * Runs a profiled call that touches no tracer and returns its `CallInfo` once the call is over.
     *
     * A span that was current before the call started is recorded no later than the end of the
     * call, so the IDs are read afterward. The event keeps the call from being dropped as too
     * short to log.
     */
    private fun finishedCall(): CallInfo = profiled {
        Profiler.event("value", "test.param")
        callInfo()
    }

    private fun remoteContext(traceId: String, spanId: String): SpanContext =
        SpanContext.createFromRemoteParent(traceId, spanId, TraceFlags.getSampled(), TraceState.getDefault())

    @Test
    fun `a span created in a profiled call is recorded without being made current`() {
        var span: Span? = null
        val events = CallEvents.capture {
            profiled {
                span = tracer.spanBuilder("created").startSpan()
                span!!.end()
            }
        }
        val context = span!!.spanContext
        assertEquals(listOf(context.traceId), events.values("trace.id"), "trace.id events")
        assertEquals(listOf(context.spanId), events.values("span.id"), "span.id events")
        assertEquals(listOf(context.traceId), events.values("end.to.end.id"), "end.to.end.id events")
        assertEquals(emptyList<Any?>(), events.values("parent.span.id"), "parent.span.id events")
    }

    @Test
    fun `a span reported twice in one call is written once`() {
        var span: Span? = null
        val events = CallEvents.capture {
            profiled {
                span = tracer.spanBuilder("created").startSpan()
                span!!.makeCurrent().close()
                span!!.end()
            }
        }
        val context = span!!.spanContext
        assertEquals(listOf(context.traceId), events.values("trace.id"), "trace.id events")
        assertEquals(listOf(context.spanId), events.values("span.id"), "span.id events")
    }

    @Test
    fun `a span created outside a profiled call starts no call`() {
        val before = callInfo()
        tracer.spanBuilder("outside").startSpan().end()
        assertSame(before, callInfo(), "CallInfo of the thread")
    }

    @Test
    fun `a span created elsewhere is recorded when it becomes current`() {
        val span = tracer.spanBuilder("handed over").startSpan()
        try {
            profiled {
                assertNull(callInfo().spanId, "spanId before the span is current")
                span.makeCurrent().use {
                    assertEquals(span.spanContext.traceId, callInfo().traceId, "traceId")
                    assertEquals(span.spanContext.spanId, callInfo().spanId, "spanId")
                }
            }
        } finally {
            span.end()
        }
    }

    @Test
    fun `a context propagated from another process is recorded as the parent`() {
        val remote = remoteContext("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7")
        val events = CallEvents.capture {
            profiled {
                Context.root().with(Span.wrap(remote)).makeCurrent().use {
                    assertEquals(remote.traceId, callInfo().traceId, "traceId")
                    assertEquals(remote.spanId, callInfo().parentSpanId, "parentSpanId")
                    assertNull(callInfo().spanId, "spanId")
                }
            }
        }
        assertEquals(listOf(remote.traceId), events.values("trace.id"), "trace.id events")
        assertEquals(listOf(remote.spanId), events.values("parent.span.id"), "parent.span.id events")
        assertEquals(emptyList<Any?>(), events.values("span.id"), "span.id events")
    }

    @Test
    fun `a span continues a propagated context without the context being made current`() {
        val remote = remoteContext("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331")
        profiled {
            val span = tracer.spanBuilder("server").setParent(Context.root().with(Span.wrap(remote))).startSpan()
            try {
                assertEquals(remote.traceId, callInfo().traceId, "traceId")
                assertEquals(remote.spanId, callInfo().parentSpanId, "parentSpanId")
                assertEquals(span.spanContext.spanId, callInfo().spanId, "spanId")
            } finally {
                span.end()
            }
        }
    }

    @Test
    fun `a context made current before the call starts is recorded as the parent`() {
        val remote = remoteContext("5b8aa5a2d2c872e8321cf37308d69df2", "051581bf3cb55c13")
        var call: CallInfo? = null
        val events = CallEvents.capture {
            Context.root().with(Span.wrap(remote)).wrap(Runnable { call = finishedCall() }).run()
        }
        assertEquals(remote.traceId, call?.traceId, "traceId")
        assertEquals(remote.spanId, call?.parentSpanId, "parentSpanId")
        assertNull(call?.spanId, "spanId")
        assertEquals(remote.traceId, call?.endToEndId, "endToEndId")
        // Recorded at call finish, where LocalState drops events written through Profiler.event
        assertEquals(listOf(remote.traceId), events.values("trace.id"), "trace.id events")
        assertEquals(listOf(remote.spanId), events.values("parent.span.id"), "parent.span.id events")
        assertEquals(listOf(remote.traceId), events.values("end.to.end.id"), "end.to.end.id events")
        assertEquals(emptyList<Any?>(), events.values("span.id"), "span.id events")
    }

    @Test
    fun `a span made current before the call starts is recorded`() {
        val span = tracer.spanBuilder("handed over").startSpan()
        try {
            var call: CallInfo? = null
            val events = CallEvents.capture {
                Context.root().with(span).wrap(Runnable { call = finishedCall() }).run()
            }
            assertEquals(span.spanContext.traceId, call?.traceId, "traceId")
            assertEquals(span.spanContext.spanId, call?.spanId, "spanId")
            assertEquals(listOf(span.spanContext.traceId), events.values("trace.id"), "trace.id events")
            assertEquals(listOf(span.spanContext.spanId), events.values("span.id"), "span.id events")
            assertEquals(listOf(span.spanContext.traceId), events.values("end.to.end.id"), "end.to.end.id events")
        } finally {
            span.end()
        }
    }

    @Test
    fun `every call that starts while a span stays current records it`() {
        val span = tracer.spanBuilder("handed over").startSpan()
        try {
            span.makeCurrent().use {
                finishedCall()
                assertEquals(span.spanContext.spanId, finishedCall().spanId, "spanId of the second call")
            }
        } finally {
            span.end()
        }
    }

    @Test
    fun `a span whose scope closed before the call started is not recorded`() {
        val span = tracer.spanBuilder("closed").startSpan()
        try {
            span.makeCurrent().close()
            val call = finishedCall()
            assertNull(call.traceId, "traceId")
            assertNull(call.spanId, "spanId")
        } finally {
            span.end()
        }
    }

    @Test
    fun `a call that starts under a context without a span records no span`() {
        val span = tracer.spanBuilder("outer").startSpan()
        try {
            span.makeCurrent().use {
                Context.root().makeCurrent().use {
                    val call = finishedCall()
                    assertNull(call.traceId, "traceId")
                    assertNull(call.spanId, "spanId")
                }
            }
        } finally {
            span.end()
        }
    }

    @Test
    fun `closing an inner scope before the call starts leaves the outer span`() {
        val outer = tracer.spanBuilder("outer").startSpan()
        val inner = tracer.spanBuilder("inner").startSpan()
        try {
            outer.makeCurrent().use {
                inner.makeCurrent().close()
                assertEquals(outer.spanContext.spanId, finishedCall().spanId, "spanId")
            }
        } finally {
            inner.end()
            outer.end()
        }
    }

    @Test
    fun `closing a local scope before the call starts leaves the propagated context as the parent`() {
        val remote = remoteContext("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7")
        val inner = tracer.spanBuilder("inner").startSpan()
        try {
            Context.root().with(Span.wrap(remote)).makeCurrent().use {
                inner.makeCurrent().close()
                val call = finishedCall()
                assertEquals(remote.spanId, call.parentSpanId, "parentSpanId")
                assertNull(call.spanId, "spanId")
            }
        } finally {
            inner.end()
        }
    }

    @Test
    fun `a span created in the call follows the span the call started under`() {
        val outer = tracer.spanBuilder("outer").startSpan()
        var child: Span? = null
        try {
            val events = outer.makeCurrent().use {
                CallEvents.capture {
                    profiled {
                        child = tracer.spanBuilder("child").startSpan()
                        assertEquals(outer.spanContext.traceId, callInfo().traceId, "traceId")
                        assertNull(callInfo().parentSpanId, "parentSpanId of a span whose parent runs in this process")
                    }
                }
            }
            assertEquals(listOf(outer.spanContext.spanId, child!!.spanContext.spanId), events.values("span.id"), "span.id events")
            assertEquals(listOf(outer.spanContext.traceId), events.values("trace.id"), "trace.id events")
        } finally {
            child?.end()
            outer.end()
        }
    }

    @Test
    fun `a span made current in the call follows the span the call started under`() {
        val first = tracer.spanBuilder("first").startSpan()
        val second = tracer.spanBuilder("second").startSpan()
        try {
            val events = first.makeCurrent().use {
                CallEvents.capture {
                    profiled {
                        second.makeCurrent().close()
                    }
                }
            }
            assertEquals(listOf(first.spanContext.spanId, second.spanContext.spanId), events.values("span.id"), "span.id events")
        } finally {
            second.end()
            first.end()
        }
    }

    @Test
    fun `attaching the context that is current already keeps the span created in the call`() {
        val outer = tracer.spanBuilder("outer").startSpan()
        var child: Span? = null
        try {
            val events = outer.makeCurrent().use {
                CallEvents.capture {
                    profiled {
                        child = tracer.spanBuilder("child").startSpan()
                        // The storage returns a no-op scope and the current context stays the same
                        Context.current().makeCurrent().close()
                        assertEquals(child!!.spanContext.spanId, callInfo().spanId, "spanId")
                    }
                }
            }
            assertEquals(listOf(outer.spanContext.spanId, child!!.spanContext.spanId), events.values("span.id"), "span.id events")
        } finally {
            child?.end()
            outer.end()
        }
    }

    @Test
    fun `the parent of a span the sampler drops is recorded`() {
        // Not sampled, so the default parent-based sampler drops the child
        val remote = SpanContext.createFromRemoteParent(
            "6e0c63257de34c926f9efcd03919fb88", "8f3a1b2c4d5e6f70", TraceFlags.getDefault(), TraceState.getDefault()
        )
        var child: Span? = null
        val events = CallEvents.capture {
            profiled {
                child = tracer.spanBuilder("server").setParent(Context.root().with(Span.wrap(remote))).startSpan()
                child!!.makeCurrent().close()
            }
        }
        assertEquals(false, child!!.isRecording, "the child is recording")
        assertEquals(listOf(remote.spanId), events.values("parent.span.id"), "parent.span.id events")
        assertEquals(listOf(remote.traceId), events.values("trace.id"), "trace.id events")
        assertEquals(listOf(child!!.spanContext.spanId), events.values("span.id"), "span.id events")
    }

    @Test
    fun `closing a scope of one storage leaves the span current in the other`() {
        // With the Java agent's API bridge disabled, the agent and the application each keep a
        // context of their own. The agent's storage is reported here the way its hook reports it.
        val span = tracer.spanBuilder("application").startSpan()
        try {
            span.makeCurrent().use {
                TraceIds.recordCurrentSpan(TraceIds.AGENT_STORAGE, "11111111111111111111111111111111", "2222222222222222", false)
                TraceIds.restoreCurrentSpan(TraceIds.AGENT_STORAGE, null, null, false)
                val call = finishedCall()
                assertEquals(span.spanContext.spanId, call.spanId, "spanId")
                assertEquals(span.spanContext.traceId, call.traceId, "traceId")
            }
        } finally {
            span.end()
        }
    }

    @Test
    fun `a call under spans of both storages records the application's trace only`() {
        // The agent's storage holds a remote context of another trace, as it can with its API
        // bridge disabled. It is reported here the way its hook reports it.
        val span = tracer.spanBuilder("application").startSpan()
        try {
            span.makeCurrent().use {
                TraceIds.recordCurrentSpan(TraceIds.AGENT_STORAGE, "11111111111111111111111111111111", "2222222222222222", true)
                val events = try {
                    CallEvents.capture { finishedCall() }
                } finally {
                    // Before asserting, so that a failure leaves no span for the next test
                    TraceIds.restoreCurrentSpan(TraceIds.AGENT_STORAGE, null, null, false)
                }
                assertEquals(listOf(span.spanContext.traceId), events.values("trace.id"), "trace.id events")
                assertEquals(listOf(span.spanContext.spanId), events.values("span.id"), "span.id events")
                assertEquals(emptyList<Any?>(), events.values("parent.span.id"), "parent.span.id events")
            }
        } finally {
            span.end()
        }
    }

    @Test
    fun `a context of the agent's storage made current in the call is not recorded beside the application's span`() {
        val span = tracer.spanBuilder("application").startSpan()
        try {
            span.makeCurrent().use {
                val events = CallEvents.capture {
                    profiled {
                        TraceIds.recordCurrentSpan(TraceIds.AGENT_STORAGE, "11111111111111111111111111111111", "2222222222222222", false)
                        TraceIds.restoreCurrentSpan(TraceIds.AGENT_STORAGE, null, null, false)
                        // Keeps the call from being dropped as too short to log
                        Profiler.event("value", "test.param")
                    }
                }
                assertEquals(listOf(span.spanContext.traceId), events.values("trace.id"), "trace.id events")
                assertEquals(listOf(span.spanContext.spanId), events.values("span.id"), "span.id events")
            }
        } finally {
            span.end()
        }
    }

    @Test
    fun `a configuration reload forgets the span current before it`() {
        val span = tracer.spanBuilder("before the reload").startSpan()
        try {
            span.makeCurrent().use {
                TraceIds.forgetCurrentSpans()
                val call = finishedCall()
                assertNull(call.traceId, "traceId")
                assertNull(call.spanId, "spanId")
            }
        } finally {
            span.end()
        }
    }

    @Test
    fun `a context attached on a thread that is not profiled creates no profiler state`() {
        val span = tracer.spanBuilder("handed over").startSpan()
        try {
            var hasState: Boolean? = null
            // Checked while the context is current: the profiler drops a thread's state when it exits
            val worker = Thread(
                Context.root().with(span).wrap(Runnable {
                    hasState = ProfilerData.activeThreads.containsKey(Thread.currentThread())
                })
            )
            worker.start()
            worker.join()
            assertEquals(false, hasState, "the worker has profiler state")
        } finally {
            span.end()
        }
    }

    /**
     * Runs a call that writes no event and lasts either far less or far more than
     * `minimal_logged_duration`. The start time goes into the call's stack entry, so the outcome
     * does not depend on how long the call really takes.
     */
    private fun callStartingIn(millis: Int, body: () -> Unit = {}) {
        val state = Profiler.getState()
        val methodId = ProfilerData.resolveTag("void TraceIdsUnderAgentTest.lazyCall()") or DumperConstants.DATA_ENTER_RECORD
        state.enter((methodId.toLong() and 0xFFFFFFFFL) or ((TimerCache.timer + millis).toLong() shl 32))
        try {
            body()
        } finally {
            state.exit()
        }
    }

    @Test
    fun `a call too short to log is dropped even under a current span`() {
        val span = tracer.spanBuilder("current").startSpan()
        try {
            val events = span.makeCurrent().use {
                CallEvents.capture { callStartingIn(60_000) }
            }
            assertEquals(emptyList<Any?>(), events.values("trace.id"), "trace.id events")
            assertEquals(emptyList<Any?>(), events.values("span.id"), "span.id events")
        } finally {
            span.end()
        }
    }

    @Test
    fun `closing a scope that kept the span leaves a short call dropped`() {
        val span = tracer.spanBuilder("current").startSpan()
        try {
            val events = span.makeCurrent().use {
                CallEvents.capture {
                    callStartingIn(60_000) {
                        // A context with the same span and another key, as baggage adds
                        Context.current().with(ContextKey.named<String>("test"), "value").makeCurrent().close()
                    }
                }
            }
            assertEquals(emptyList<Any?>(), events.values("trace.id"), "trace.id events")
            assertEquals(emptyList<Any?>(), events.values("span.id"), "span.id events")
        } finally {
            span.end()
        }
    }

    @Test
    fun `a scope of the agent's storage under an application span leaves a short call dropped`() {
        val span = tracer.spanBuilder("application").startSpan()
        try {
            val events = span.makeCurrent().use {
                CallEvents.capture {
                    callStartingIn(60_000) {
                        // The agent's storage reported the way its hook reports it, as with the
                        // agent's API bridge disabled
                        try {
                            TraceIds.recordCurrentSpan(TraceIds.AGENT_STORAGE, "11111111111111111111111111111111", "2222222222222222", false)
                        } finally {
                            TraceIds.restoreCurrentSpan(TraceIds.AGENT_STORAGE, null, null, false)
                        }
                    }
                }
            }
            assertEquals(emptyList<Any?>(), events.values("trace.id"), "trace.id events")
            assertEquals(emptyList<Any?>(), events.values("span.id"), "span.id events")
        } finally {
            span.end()
        }
    }

    @Test
    fun `a call long enough to log records the span current when it started`() {
        val span = tracer.spanBuilder("current").startSpan()
        try {
            val events = span.makeCurrent().use {
                CallEvents.capture { callStartingIn(-60_000) }
            }
            assertEquals(listOf(span.spanContext.traceId), events.values("trace.id"), "trace.id events")
            assertEquals(listOf(span.spanContext.spanId), events.values("span.id"), "span.id events")
        } finally {
            span.end()
        }
    }

    @Test
    fun `a traceparent header is recorded as the trace and the parent`() {
        profiled {
            TraceIds.recordPropagationHeaders("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null, null, null)
            assertEquals("0af7651916cd43dd8448eb211c80319c", callInfo().traceId, "traceId")
            assertEquals("b7ad6b7169203331", callInfo().parentSpanId, "parentSpanId")
        }
    }

    @Test
    fun `a b3 single header is recorded as the trace and the parent`() {
        profiled {
            TraceIds.recordPropagationHeaders(null, "80f198ee56343ba864fe8b2a57d3eff7-e457b5a2e4d86bd1-1", null, null)
            assertEquals("80f198ee56343ba864fe8b2a57d3eff7", callInfo().traceId, "traceId")
            assertEquals("e457b5a2e4d86bd1", callInfo().parentSpanId, "parentSpanId")
        }
    }

    @Test
    fun `b3 multi headers are recorded as the trace and the parent`() {
        profiled {
            TraceIds.recordPropagationHeaders(null, null, "463ac35c9f6413ad48485a3953bb6124", "a2fb4a1d1a96d312")
            assertEquals("463ac35c9f6413ad48485a3953bb6124", callInfo().traceId, "traceId")
            assertEquals("a2fb4a1d1a96d312", callInfo().parentSpanId, "parentSpanId")
        }
    }

    @Test
    fun `traceparent wins over both b3 forms`() {
        val events = CallEvents.capture {
            profiled {
                TraceIds.recordPropagationHeaders(
                    "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
                    "80f198ee56343ba864fe8b2a57d3eff7-e457b5a2e4d86bd1-1",
                    "463ac35c9f6413ad48485a3953bb6124",
                    "a2fb4a1d1a96d312",
                )
            }
        }
        assertEquals(listOf("0af7651916cd43dd8448eb211c80319c"), events.values("trace.id"), "trace.id events")
        assertEquals(listOf("b7ad6b7169203331"), events.values("parent.span.id"), "parent.span.id events")
    }

    @Test
    fun `the b3 single header wins over the multi headers`() {
        val events = CallEvents.capture {
            profiled {
                TraceIds.recordPropagationHeaders(
                    null,
                    "80f198ee56343ba864fe8b2a57d3eff7-e457b5a2e4d86bd1-1",
                    "463ac35c9f6413ad48485a3953bb6124",
                    "a2fb4a1d1a96d312",
                )
            }
        }
        assertEquals(listOf("80f198ee56343ba864fe8b2a57d3eff7"), events.values("trace.id"), "trace.id events")
        assertEquals(listOf("e457b5a2e4d86bd1"), events.values("parent.span.id"), "parent.span.id events")
    }

    @Test
    fun `headers of another trace than the call's span are not recorded`() {
        val span = tracer.spanBuilder("server").startSpan()
        try {
            val events = span.makeCurrent().use {
                CallEvents.capture {
                    profiled {
                        TraceIds.recordPropagationHeaders("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", null, null, null)
                    }
                }
            }
            assertEquals(listOf(span.spanContext.traceId), events.values("trace.id"), "trace.id events")
            assertEquals(listOf(span.spanContext.spanId), events.values("span.id"), "span.id events")
            assertEquals(emptyList<Any?>(), events.values("parent.span.id"), "parent.span.id events")
        } finally {
            span.end()
        }
    }

    @Test
    fun `headers of the call's trace add the parent`() {
        val remote = remoteContext("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331")
        val span = tracer.spanBuilder("server").setParent(Context.root().with(Span.wrap(remote))).startSpan()
        try {
            val events = span.makeCurrent().use {
                CallEvents.capture {
                    profiled {
                        TraceIds.recordPropagationHeaders("00-${remote.traceId}-${remote.spanId}-01", null, null, null)
                    }
                }
            }
            assertEquals(listOf(remote.traceId), events.values("trace.id"), "trace.id events")
            assertEquals(listOf(span.spanContext.spanId), events.values("span.id"), "span.id events")
            assertEquals(listOf(remote.spanId), events.values("parent.span.id"), "parent.span.id events")
        } finally {
            span.end()
        }
    }

    @Test
    fun `a context storage that cannot see the trace API runs without the hooks`() {
        // opentelemetry-context and what it needs, as an application that uses only the context has
        // them. Newer releases load the storage through opentelemetry-common.
        val jars = listOfNotNull(
            Context::class.java,
            runCatching { Class.forName("io.opentelemetry.common.ComponentLoader") }.getOrNull(),
        ).map { it.protectionDomain.codeSource.location }.distinct()
        URLClassLoader(jars.toTypedArray(), null).use { loader ->
            val contextClass = loader.loadClass("io.opentelemetry.context.Context")
            val keyClass = loader.loadClass("io.opentelemetry.context.ContextKey")
            val key = keyClass.getMethod("named", String::class.java).invoke(null, "test")
            val root = contextClass.getMethod("root").invoke(null)
            val context = contextClass.getMethod("with", keyClass, Any::class.java).invoke(root, key, "value")
            var hasState: Boolean? = null
            var failure: Throwable? = null
            val worker = Thread {
                try {
                    (contextClass.getMethod("makeCurrent").invoke(context) as AutoCloseable).close()
                    hasState = ProfilerData.activeThreads.containsKey(Thread.currentThread())
                } catch (e: Throwable) {
                    failure = e
                }
            }
            worker.start()
            worker.join()
            failure?.let { throw it }
            // A hook that fails to link reports the error, which gives the thread profiler state
            assertEquals(false, hasState, "the worker has profiler state")
        }
    }

    @Test
    fun `a malformed header gives way to the next one`() {
        profiled {
            TraceIds.recordPropagationHeaders("00-not-a-traceparent", "0", "463ac35c9f6413ad48485a3953bb6124", "a2fb4a1d1a96d312")
            assertEquals("463ac35c9f6413ad48485a3953bb6124", callInfo().traceId, "traceId")
            assertEquals("a2fb4a1d1a96d312", callInfo().parentSpanId, "parentSpanId")
        }
    }

    @Test
    fun `a malformed b3 trace ID is not recorded`() {
        profiled {
            TraceIds.recordPropagationHeaders(null, null, "not-a-trace-id", "a2fb4a1d1a96d312")
            assertNull(callInfo().traceId, "traceId")
            assertNull(callInfo().parentSpanId, "parentSpanId")
        }
    }

    @Test
    fun `a malformed b3 span ID is not recorded`() {
        profiled {
            TraceIds.recordPropagationHeaders(null, null, "463ac35c9f6413ad48485a3953bb6124", "not-a-span-id")
            assertNull(callInfo().traceId, "traceId")
            assertNull(callInfo().parentSpanId, "parentSpanId")
        }
    }
}
