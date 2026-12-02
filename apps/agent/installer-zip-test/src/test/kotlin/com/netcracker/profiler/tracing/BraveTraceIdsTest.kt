package com.netcracker.profiler.tracing

import brave.Span
import brave.Tracing
import com.netcracker.profiler.agent.CallInfo
import com.netcracker.profiler.agent.Profiler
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
