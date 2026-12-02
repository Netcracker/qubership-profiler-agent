package com.netcracker.profiler.tracing

import com.netcracker.profiler.agent.CallInfo
import com.netcracker.profiler.agent.Profiler
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import java.io.File
import java.lang.reflect.Proxy
import java.net.URLClassLoader

/**
 * Runs the default scope manager of OpenTracing 0.31 and 0.32 under the agent. The test classpath
 * holds the 0.33 that jaeger-core brings in, so each release is loaded in a class loader of its own,
 * and the test reaches it through reflection.
 */
class LegacyOpenTracingTest {
    private class OpenTracing(version: String) {
        private val loader = URLClassLoader(
            System.getProperty("opentracing.$version.classpath")
                .split(File.pathSeparator)
                .map { File(it).toURI().toURL() }
                .toTypedArray(),
            null
        )
        private val spanClass = loader.loadClass("io.opentracing.Span")
        private val contextClass = loader.loadClass("io.opentracing.SpanContext")
        private val managerClass = loader.loadClass("io.opentracing.util.ThreadLocalScopeManager")
        private val closeMethod = loader.loadClass("io.opentracing.Scope").getMethod("close")
        val manager: Any = managerClass.getConstructor().newInstance()

        /**
         * A span whose context renders the given IDs. A release before 0.32 has no `toTraceId` or
         * `toSpanId`, and its span answers neither.
         */
        fun span(traceId: String, spanId: String): Any {
            val context = Proxy.newProxyInstance(loader, arrayOf(contextClass)) { proxy, method, args ->
                when (method.name) {
                    "toTraceId" -> traceId
                    "toSpanId" -> spanId
                    "baggageItems" -> emptyList<Any>()
                    else -> objectMethod(proxy, method.name, args)
                }
            }
            return Proxy.newProxyInstance(loader, arrayOf(spanClass)) { proxy, method, args ->
                when (method.name) {
                    "context" -> context
                    else -> objectMethod(proxy, method.name, args)
                }
            }
        }

        private fun objectMethod(proxy: Any, name: String, args: Array<Any?>?): Any? = when (name) {
            "hashCode" -> System.identityHashCode(proxy)
            "equals" -> proxy === args?.get(0)
            "toString" -> "test span"
            else -> null
        }

        /** Makes [span] active through `activate(Span, boolean)`, the overload every release has. */
        fun activateLegacy(span: Any): AutoCloseable {
            val scope = managerClass.getMethod("activate", spanClass, Boolean::class.javaPrimitiveType).invoke(manager, span, false)
            return AutoCloseable { closeMethod.invoke(scope) }
        }
    }

    private fun <T> profiled(body: () -> T): T {
        Profiler.enter("LegacyOpenTracingTest.profiled")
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
    fun `a 0_31 scope activates and closes without a plugin exception`() {
        val openTracing = OpenTracing("0.31.0")
        val events = CallEvents.capture {
            profiled {
                openTracing.activateLegacy(openTracing.span(TRACE_ID, SPAN_ID)).use { }
                // Keeps the call from being dropped as too short to log
                Profiler.event("value", "test.param")
            }
        }
        assertEquals(emptyList<Any?>(), events.values("profiler.plugin.exception"), "profiler.plugin.exception events")
        assertEquals(emptyList<Any?>(), events.values("span.id"), "span.id events")
    }

    @Test
    fun `a span 0_32 activates through the legacy overload is recorded`() {
        val openTracing = OpenTracing("0.32.0")
        profiled {
            openTracing.activateLegacy(openTracing.span(TRACE_ID, SPAN_ID)).use {
                assertEquals(TRACE_ID, callInfo().traceId, "traceId")
                assertEquals(SPAN_ID, callInfo().spanId, "spanId")
            }
        }
    }

    @Test
    fun `a 0_32 scope closed before the call starts leaves no span`() {
        val openTracing = OpenTracing("0.32.0")
        openTracing.activateLegacy(openTracing.span(TRACE_ID, SPAN_ID)).close()
        val call = finishedCall()
        assertNull(call.traceId, "traceId")
        assertNull(call.spanId, "spanId")
    }

    private companion object {
        const val TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736"
        const val SPAN_ID = "00f067aa0ba902b7"
    }
}
