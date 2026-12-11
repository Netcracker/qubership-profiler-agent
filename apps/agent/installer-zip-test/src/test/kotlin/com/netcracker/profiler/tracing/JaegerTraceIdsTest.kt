package com.netcracker.profiler.tracing

import brave.Tracing
import com.netcracker.profiler.agent.CallInfo
import com.netcracker.profiler.agent.Profiler
import io.jaegertracing.internal.JaegerTracer
import io.jaegertracing.internal.reporters.InMemoryReporter
import io.jaegertracing.internal.samplers.ConstSampler
import io.opentracing.noop.NoopSpan
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance

/** Runs Jaeger under the agent and reads back the IDs the `jaeger` plugin stored for the profiled call. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class JaegerTraceIdsTest {
    private val tracer = JaegerTracer.Builder("test")
        .withReporter(InMemoryReporter())
        .withSampler(ConstSampler(true))
        .withTraceId128Bit()
        .build()

    @AfterAll
    fun close() = tracer.close()

    private fun <T> profiled(body: () -> T): T {
        Profiler.enter("JaegerTraceIdsTest.profiled")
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

    @Test
    fun `a span started in a profiled call is recorded without being activated`() {
        profiled {
            val span = tracer.buildSpan("started").start()
            try {
                assertEquals(span.context().toTraceId(), callInfo().traceId, "traceId")
                assertEquals(span.context().toSpanId(), callInfo().spanId, "spanId")
                assertEquals(span.context().toTraceId(), callInfo().endToEndId, "endToEndId")
            } finally {
                span.finish()
            }
        }
    }

    @Test
    fun `a span started through the OpenTracing interface in a profiled call is recorded`() {
        val openTracingTracer: io.opentracing.Tracer = tracer
        profiled {
            val span = openTracingTracer.buildSpan("started").start()
            try {
                assertEquals(span.context().toTraceId(), callInfo().traceId, "traceId")
                assertEquals(span.context().toSpanId(), callInfo().spanId, "spanId")
            } finally {
                span.finish()
            }
        }
    }

    @Test
    fun `a span started under a current Brave span of another trace keeps Brave's trace`() {
        // Brave's storage ranks before OpenTracing's
        val brave = Tracing.newBuilder().traceId128Bit(true).build()
        try {
            val braveSpan = brave.tracer().newTrace().name("current").start()
            try {
                brave.currentTraceContext().newScope(braveSpan.context()).use {
                    val events = CallEvents.capture {
                        profiled {
                            tracer.buildSpan("started").start().finish()
                        }
                    }
                    assertEquals(listOf(braveSpan.context().traceIdString()), events.values("trace.id"), "trace.id events")
                    assertEquals(listOf(braveSpan.context().spanIdString()), events.values("span.id"), "span.id events")
                }
            } finally {
                braveSpan.finish()
            }
        } finally {
            brave.close()
        }
    }

    @Test
    fun `a span started outside a profiled call starts no call of its own`() {
        // Tracer.SpanBuilder.start() reaches the concrete start() through a bridge method
        val openTracingTracer: io.opentracing.Tracer = tracer
        val before = callInfo()
        openTracingTracer.buildSpan("through the interface").start().finish()
        tracer.buildSpan("through the class").start().finish()
        assertSame(before, callInfo(), "the CallInfo of the thread, which a finished call replaces")
        assertNull(before.spanId, "spanId")
    }

    @Test
    fun `a span started elsewhere is recorded when it is activated`() {
        val span = tracer.buildSpan("handed over").start()
        try {
            profiled {
                assertNotEquals(span.context().toSpanId(), callInfo().spanId, "spanId before the span is active")
                val events = CallEvents.capture {
                    tracer.activateSpan(span).use {
                        assertEquals(span.context().toTraceId(), callInfo().traceId, "traceId")
                        assertEquals(span.context().toSpanId(), callInfo().spanId, "spanId")
                    }
                }
                // Activation only reads the span, so it adds no frame to the call tree. The entry of
                // this call is written late, with its first event, so it can fall in the capture.
                val entered = events.methodsEntered().filter { it != "JaegerTraceIdsTest.profiled" }
                assertEquals(emptyList<String>(), entered, "methods entered")
            }
        } finally {
            span.finish()
        }
    }

    @Test
    fun `a no-op span activated before a real one leaves no empty ID`() {
        val span = tracer.buildSpan("after no-op").start()
        try {
            profiled {
                tracer.activateSpan(NoopSpan.INSTANCE).use {
                    assertNull(callInfo().traceId, "traceId under the no-op span")
                    assertNull(callInfo().spanId, "spanId under the no-op span")
                    assertNull(callInfo().endToEndId, "endToEndId under the no-op span")
                }
                tracer.activateSpan(span).use {
                    assertEquals(span.context().toTraceId(), callInfo().traceId, "traceId")
                    assertEquals(span.context().toSpanId(), callInfo().spanId, "spanId")
                    assertEquals(span.context().toTraceId(), callInfo().endToEndId, "endToEndId")
                }
            }
        } finally {
            span.finish()
        }
    }

    @Test
    fun `a no-op span activated after a real one keeps the recorded IDs`() {
        val span = tracer.buildSpan("before no-op").start()
        try {
            profiled {
                tracer.activateSpan(span).use {
                    tracer.activateSpan(NoopSpan.INSTANCE).use {
                        assertEquals(span.context().toTraceId(), callInfo().traceId, "traceId")
                        assertEquals(span.context().toSpanId(), callInfo().spanId, "spanId")
                    }
                }
            }
        } finally {
            span.finish()
        }
    }

    @Test
    fun `a span activated before the call starts is recorded`() {
        val span = tracer.buildSpan("handed over").start()
        try {
            val call = tracer.activateSpan(span).use { finishedCall() }
            assertEquals(span.context().toTraceId(), call.traceId, "traceId")
            assertEquals(span.context().toSpanId(), call.spanId, "spanId")
            assertEquals(span.context().toTraceId(), call.endToEndId, "endToEndId")
        } finally {
            span.finish()
        }
    }

    @Test
    fun `every call that starts while a span stays active records it`() {
        val span = tracer.buildSpan("handed over").start()
        try {
            tracer.activateSpan(span).use {
                finishedCall()
                assertEquals(span.context().toSpanId(), finishedCall().spanId, "spanId of the second call")
            }
        } finally {
            span.finish()
        }
    }

    @Test
    fun `a span whose scope closed before the call started is not recorded`() {
        val span = tracer.buildSpan("closed").start()
        try {
            tracer.activateSpan(span).close()
            val call = finishedCall()
            assertNull(call.traceId, "traceId")
            assertNull(call.spanId, "spanId")
        } finally {
            span.finish()
        }
    }

    @Test
    fun `closing an inner scope before the call starts leaves the outer span`() {
        val outer = tracer.buildSpan("outer").start()
        val inner = tracer.buildSpan("inner").asChildOf(outer).start()
        try {
            tracer.activateSpan(outer).use {
                tracer.activateSpan(inner).close()
                assertEquals(outer.context().toSpanId(), finishedCall().spanId, "spanId")
            }
        } finally {
            inner.finish()
            outer.finish()
        }
    }

    @Test
    fun `a call that starts under a no-op span records no span`() {
        val span = tracer.buildSpan("outer").start()
        try {
            tracer.activateSpan(span).use {
                tracer.activateSpan(NoopSpan.INSTANCE).use {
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
