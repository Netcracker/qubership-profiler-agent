package com.netcracker.profiler.tracing

import com.netcracker.profiler.agent.CallInfo
import com.netcracker.profiler.agent.Profiler
import com.netcracker.profiler.agent.TraceIds
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.SpanContext
import io.opentelemetry.api.trace.TraceFlags
import io.opentelemetry.api.trace.TraceState
import io.opentelemetry.context.Context
import io.opentelemetry.sdk.trace.SdkTracerProvider
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test

/**
 * Runs under the agent and reads back the IDs stored for the profiled call: the ones the
 * `opentelemetry` plugin takes from the OpenTelemetry SDK, and the ones `TraceIds` takes from
 * propagation headers.
 *
 * The dump carries the IDs only as events, so the tests that matter for the dump read the events
 * through [CallEvents]. The `CallInfo` fields are set before each event is written.
 */
class TraceIdsUnderAgentTest {
    private val tracer = SdkTracerProvider.builder().build().get("test")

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
        assertEquals(listOf(context.traceId), events.values(TraceIds.TRACE_ID), "trace.id events")
        assertEquals(listOf(context.spanId), events.values(TraceIds.SPAN_ID), "span.id events")
        assertEquals(listOf(context.traceId), events.values("end.to.end.id"), "end.to.end.id events")
        assertEquals(emptyList<Any?>(), events.values(TraceIds.PARENT_SPAN_ID), "parent.span.id events")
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
        assertEquals(listOf(context.traceId), events.values(TraceIds.TRACE_ID), "trace.id events")
        assertEquals(listOf(context.spanId), events.values(TraceIds.SPAN_ID), "span.id events")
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
        assertEquals(listOf(remote.traceId), events.values(TraceIds.TRACE_ID), "trace.id events")
        assertEquals(listOf(remote.spanId), events.values(TraceIds.PARENT_SPAN_ID), "parent.span.id events")
        assertEquals(emptyList<Any?>(), events.values(TraceIds.SPAN_ID), "span.id events")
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
        assertEquals(listOf(remote.traceId), events.values(TraceIds.TRACE_ID), "trace.id events")
        assertEquals(listOf(remote.spanId), events.values(TraceIds.PARENT_SPAN_ID), "parent.span.id events")
        assertEquals(listOf(remote.traceId), events.values("end.to.end.id"), "end.to.end.id events")
        assertEquals(emptyList<Any?>(), events.values(TraceIds.SPAN_ID), "span.id events")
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
            assertEquals(listOf(span.spanContext.traceId), events.values(TraceIds.TRACE_ID), "trace.id events")
            assertEquals(listOf(span.spanContext.spanId), events.values(TraceIds.SPAN_ID), "span.id events")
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
        try {
            outer.makeCurrent().use {
                profiled {
                    val child = tracer.spanBuilder("child").startSpan()
                    try {
                        assertEquals(child.spanContext.spanId, callInfo().spanId, "spanId")
                        assertEquals(outer.spanContext.traceId, callInfo().traceId, "traceId")
                        assertNull(callInfo().parentSpanId, "parentSpanId of a span whose parent runs in this process")
                    } finally {
                        child.end()
                    }
                }
            }
        } finally {
            outer.end()
        }
    }

    @Test
    fun `a traceparent header is recorded as the trace and the parent`() {
        profiled {
            TraceIds.recordTraceparent("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")
            assertEquals("0af7651916cd43dd8448eb211c80319c", callInfo().traceId, "traceId")
            assertEquals("b7ad6b7169203331", callInfo().parentSpanId, "parentSpanId")
        }
    }

    @Test
    fun `a b3 single header is recorded as the trace and the parent`() {
        profiled {
            TraceIds.recordB3("80f198ee56343ba864fe8b2a57d3eff7-e457b5a2e4d86bd1-1")
            assertEquals("80f198ee56343ba864fe8b2a57d3eff7", callInfo().traceId, "traceId")
            assertEquals("e457b5a2e4d86bd1", callInfo().parentSpanId, "parentSpanId")
        }
    }

    @Test
    fun `b3 multi headers are recorded as the trace and the parent`() {
        profiled {
            TraceIds.recordB3("463ac35c9f6413ad48485a3953bb6124", "a2fb4a1d1a96d312")
            assertEquals("463ac35c9f6413ad48485a3953bb6124", callInfo().traceId, "traceId")
            assertEquals("a2fb4a1d1a96d312", callInfo().parentSpanId, "parentSpanId")
        }
    }

    @Test
    fun `a malformed b3 trace ID is not recorded`() {
        profiled {
            TraceIds.recordB3("not-a-trace-id", "a2fb4a1d1a96d312")
            assertNull(callInfo().traceId, "traceId")
            assertNull(callInfo().parentSpanId, "parentSpanId")
        }
    }

    @Test
    fun `a malformed b3 span ID is not recorded`() {
        profiled {
            TraceIds.recordB3("463ac35c9f6413ad48485a3953bb6124", "not-a-span-id")
            assertNull(callInfo().traceId, "traceId")
            assertNull(callInfo().parentSpanId, "parentSpanId")
        }
    }
}
