package com.netcracker.profiler.tracing

import brave.Span
import brave.Tracing
import brave.propagation.TraceContext
import brave.propagation.ThreadLocalCurrentTraceContext
import com.netcracker.profiler.agent.CallInfo
import com.netcracker.profiler.agent.Profiler
import com.netcracker.profiler.agent.TraceIds
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance

/** Runs Brave under the agent and reads back the IDs the `brave` plugin stored for the profiled call. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class BraveTraceIdsTest {
    private val tracing = Tracing.newBuilder().traceId128Bit(true).build()
    private val tracer = tracing.tracer()

    @AfterAll
    fun close() = tracing.close()

    private fun <T> profiled(body: () -> T): T {
        Profiler.enter("BraveTraceIdsTest.profiled")
        try {
            return body()
        } finally {
            Profiler.exit()
        }
    }

    private fun callInfo(): CallInfo = Profiler.getState().callInfo

    /**
     * Runs a profiled call that touches no tracer and returns its `CallInfo` once the call is over.
     * The event keeps the call from being dropped as too short to log.
     */
    private fun finishedCall(): CallInfo = profiled {
        Profiler.event("value", "test.param")
        callInfo()
    }

    private fun current(span: Span) = tracing.currentTraceContext().newScope(span.context())

    /** Runs [body] on a new thread and returns what it returned, or throws what it threw. */
    private fun <T : Any> onNewThread(body: () -> T): T {
        var result: T? = null
        var failure: Throwable? = null
        val thread = Thread {
            try {
                result = body()
            } catch (e: Throwable) {
                failure = e
            }
        }
        thread.start()
        thread.join()
        failure?.let { throw AssertionError("the new thread failed", it) }
        return result ?: throw AssertionError("the new thread returned no result")
    }

    @Test
    fun `a span started under an application span of another trace keeps the application's trace`() {
        // The application's OpenTelemetry storage ranks before Brave's. It is reported here the way
        // its hook reports it.
        val applicationTraceId = "4bf92f3577b34da6a3ce929d0e0e4736"
        val applicationSpanId = "00f067aa0ba902b7"
        TraceIds.recordCurrentSpan(TraceIds.APPLICATION_STORAGE, applicationTraceId, applicationSpanId, false)
        try {
            val events = CallEvents.capture {
                profiled {
                    val span = tracer.newTrace().name("started").start()
                    span.finish()
                }
            }
            assertEquals(listOf(applicationTraceId), events.values("trace.id"), "trace.id events")
            assertEquals(listOf(applicationSpanId), events.values("span.id"), "span.id events")
        } finally {
            TraceIds.restoreCurrentSpan(TraceIds.APPLICATION_STORAGE, null, null, false)
        }
    }

    @Test
    fun `a span started under an application span of the same trace is recorded`() {
        // Bridged tracers share the trace: the Brave span is a child of the application's span
        val applicationTraceId = "4bf92f3577b34da6a3ce929d0e0e4736"
        val applicationSpanId = "00f067aa0ba902b7"
        val child = TraceContext.newBuilder()
            .traceIdHigh(0x4bf92f3577b34da6L).traceId(-0x5c316d62f1f1b8caL)
            .parentId(0x00f067aa0ba902b7L).spanId(0x7).sampled(true).build()
        assertEquals(applicationTraceId, child.traceIdString(), "trace ID of the Brave span")
        TraceIds.recordCurrentSpan(TraceIds.APPLICATION_STORAGE, applicationTraceId, applicationSpanId, false)
        try {
            val events = CallEvents.capture {
                profiled {
                    tracer.toSpan(child).start().finish()
                }
            }
            assertEquals(listOf(applicationTraceId), events.values("trace.id"), "trace.id events")
            assertEquals(listOf(applicationSpanId, "0000000000000007"), events.values("span.id"), "span.id events")
        } finally {
            TraceIds.restoreCurrentSpan(TraceIds.APPLICATION_STORAGE, null, null, false)
        }
    }

    @Test
    fun `a Java agent span of another trace leaves the current Brave span recorded`() {
        // The Java agent's storage ranks after Brave's. It is reported here the way its hook reports it.
        val span = tracer.newTrace().name("current").start()
        try {
            current(span).use {
                val events = try {
                    CallEvents.capture {
                        profiled {
                            TraceIds.recordCurrentSpan(TraceIds.AGENT_STORAGE, "11111111111111111111111111111111", "2222222222222222", false)
                            TraceIds.restoreCurrentSpan(TraceIds.AGENT_STORAGE, null, null, false)
                            Profiler.event("value", "test.param")
                        }
                    }
                } finally {
                    // Before asserting, so that a failure leaves no span for the next test
                    TraceIds.restoreCurrentSpan(TraceIds.AGENT_STORAGE, null, null, false)
                }
                assertEquals(listOf(span.context().traceIdString()), events.values("trace.id"), "trace.id events")
                assertEquals(listOf(span.context().spanIdString()), events.values("span.id"), "span.id events")
                assertEquals(span.context().spanIdString(), finishedCall().spanId, "spanId of the next call")
            }
        } finally {
            span.finish()
        }
    }

    @Test
    fun `the brave parameters keep their format when another trace keeps the shared names`() {
        val applicationTraceId = "4bf92f3577b34da6a3ce929d0e0e4736"
        val applicationSpanId = "00f067aa0ba902b7"
        // Low values show the padding: the brave.* span IDs are written without it
        val child = TraceContext.newBuilder().traceIdHigh(0x1).traceId(0x2).parentId(0x3).spanId(0x4).sampled(true).build()
        TraceIds.recordCurrentSpan(TraceIds.APPLICATION_STORAGE, applicationTraceId, applicationSpanId, false)
        try {
            val events = CallEvents.capture {
                profiled {
                    tracer.toSpan(child).start().finish()
                }
            }
            assertEquals(listOf("00000000000000010000000000000002"), events.values("brave.trace_id"), "brave.trace_id events")
            assertEquals(listOf("4"), events.values("brave.span_id"), "brave.span_id events")
            assertEquals(listOf("3"), events.values("brave.parent_id"), "brave.parent_id events")
            assertEquals(listOf(applicationTraceId), events.values("trace.id"), "trace.id events")
            assertEquals(listOf(applicationSpanId), events.values("span.id"), "span.id events")
        } finally {
            TraceIds.restoreCurrentSpan(TraceIds.APPLICATION_STORAGE, null, null, false)
        }
    }

    @Test
    fun `a span started again in a later call writes the brave parameters in both calls`() {
        val span = tracer.newTrace().name("started twice")
        try {
            val first = CallEvents.capture { profiled { span.start(1) } }
            val second = CallEvents.capture { profiled { span.start(2) } }
            val spanId = java.lang.Long.toHexString(span.context().spanId())
            assertEquals(listOf(spanId), first.values("brave.span_id"), "brave.span_id events of the first call")
            assertEquals(listOf(spanId), second.values("brave.span_id"), "brave.span_id events of the second call")
        } finally {
            span.finish()
        }
    }

    @Test
    fun `a context whose sampling is deferred records no span when it becomes current`() {
        val deferred = TraceContext.newBuilder().traceId(0x5).spanId(0x6).build()
        val events = CallEvents.capture {
            profiled {
                tracing.currentTraceContext().newScope(deferred).use {
                    Profiler.event("value", "test.param")
                }
            }
        }
        assertEquals(emptyList<Any?>(), events.values("profiler.plugin.exception"), "profiler.plugin.exception events")
        assertEquals(emptyList<Any?>(), events.values("trace.id"), "trace.id events")
        assertEquals(emptyList<Any?>(), events.values("span.id"), "span.id events")
    }

    @Test
    fun `a thread started while a context is current records it in its first call`() {
        // Tracing.newBuilder() keeps the context in an InheritableThreadLocal
        val span = tracer.newTrace().name("inherited").start()
        try {
            val call = current(span).use { onNewThread { finishedCall() } }
            assertEquals(span.context().traceIdString(), call.traceId, "traceId")
            assertEquals(span.context().spanIdString(), call.spanId, "spanId")
        } finally {
            span.finish()
        }
    }

    @Test
    fun `a thread started while a context that is not inherited is current records no span`() {
        val notInherited = Tracing.newBuilder().currentTraceContext(ThreadLocalCurrentTraceContext.create()).build()
        try {
            val span = notInherited.tracer().newTrace().name("not inherited").start()
            try {
                val call = notInherited.currentTraceContext().newScope(span.context()).use { onNewThread { finishedCall() } }
                assertNull(call.traceId, "traceId")
                assertNull(call.spanId, "spanId")
            } finally {
                span.finish()
            }
        } finally {
            notInherited.close()
        }
    }

    @Test
    fun `a span started in a profiled call is recorded without being made current`() {
        profiled {
            val span = tracer.newTrace().name("started").start()
            try {
                assertEquals(span.context().traceIdString(), callInfo().traceId, "traceId")
                assertEquals(span.context().spanIdString(), callInfo().spanId, "spanId")
                assertEquals(span.context().traceIdString(), callInfo().endToEndId, "endToEndId")
            } finally {
                span.finish()
            }
        }
    }

    @Test
    fun `a span started elsewhere is recorded when its context becomes current`() {
        val span = tracer.newTrace().name("handed over").start()
        try {
            profiled {
                assertNotEquals(span.context().spanIdString(), callInfo().spanId, "spanId before the span is current")
                tracing.currentTraceContext().newScope(span.context()).use {
                    assertEquals(span.context().traceIdString(), callInfo().traceId, "traceId")
                    assertEquals(span.context().spanIdString(), callInfo().spanId, "spanId")
                }
            }
        } finally {
            span.finish()
        }
    }

    @Test
    fun `a context made current before the call starts is recorded`() {
        val span = tracer.newTrace().name("handed over").start()
        try {
            var call: CallInfo? = null
            val task = current(span).use { tracing.currentTraceContext().wrap(Runnable { call = finishedCall() }) }
            task.run()
            assertEquals(span.context().traceIdString(), call?.traceId, "traceId")
            assertEquals(span.context().spanIdString(), call?.spanId, "spanId")
            assertEquals(span.context().traceIdString(), call?.endToEndId, "endToEndId")
        } finally {
            span.finish()
        }
    }

    @Test
    fun `every call that starts while a context stays current records it`() {
        val span = tracer.newTrace().name("handed over").start()
        try {
            current(span).use {
                finishedCall()
                assertEquals(span.context().spanIdString(), finishedCall().spanId, "spanId of the second call")
            }
        } finally {
            span.finish()
        }
    }

    @Test
    fun `a context whose scope closed before the call started is not recorded`() {
        val span = tracer.newTrace().name("closed").start()
        try {
            current(span).close()
            val call = finishedCall()
            assertNull(call.traceId, "traceId")
            assertNull(call.spanId, "spanId")
        } finally {
            span.finish()
        }
    }

    @Test
    fun `closing an inner scope before the call starts leaves the outer context`() {
        val outer = tracer.newTrace().name("outer").start()
        val inner = tracer.newChild(outer.context()).name("inner").start()
        try {
            current(outer).use {
                current(inner).close()
                assertEquals(outer.context().spanIdString(), finishedCall().spanId, "spanId")
            }
        } finally {
            inner.finish()
            outer.finish()
        }
    }

    @Test
    fun `a call that starts after the context was cleared records no span`() {
        val span = tracer.newTrace().name("cleared").start()
        try {
            current(span).use {
                val before = finishedCall()
                assertEquals(span.context().traceIdString(), before.traceId, "traceId before clear()")
                assertEquals(span.context().spanIdString(), before.spanId, "spanId before clear()")
                (tracing.currentTraceContext() as ThreadLocalCurrentTraceContext).clear()
                val after = finishedCall()
                assertNull(after.traceId, "traceId after clear()")
                assertNull(after.spanId, "spanId after clear()")
            }
        } finally {
            span.finish()
        }
    }

    @Test
    fun `a call that starts under no context records no span`() {
        val span = tracer.newTrace().name("outer").start()
        try {
            current(span).use {
                tracing.currentTraceContext().newScope(null).use {
                    val call = finishedCall()
                    assertNull(call.traceId, "traceId")
                    assertNull(call.spanId, "spanId")
                }
            }
        } finally {
            span.finish()
        }
    }
}
