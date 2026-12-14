package com.netcracker.profiler.tracing

import com.netcracker.profiler.agent.Profiler
import com.netcracker.profiler.agent.ProfilerData
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Test
import java.io.File
import java.net.URLClassLoader

/**
 * Runs Brave releases older than the one on the test classpath under the agent. Each is loaded in a
 * class loader of its own, and the test reaches it through reflection.
 */
class LegacyBraveTest {
    /**
     * A Brave release loaded in its own class loader. The instances are package-private subclasses,
     * so every method is taken from its public type.
     */
    private class Brave(version: String) {
        private val loader = URLClassLoader(
            System.getProperty("brave.$version.classpath")
                .split(File.pathSeparator)
                .map { File(it).toURI().toURL() }
                .toTypedArray(),
            null
        )
        val tracingClass: Class<*> = loader.loadClass("brave.Tracing")
        val spanClass: Class<*> = loader.loadClass("brave.Span")
        val tracerClass: Class<*> = loader.loadClass("brave.Tracer")
        val contextClass: Class<*> = loader.loadClass("brave.propagation.TraceContext")
        val currentClass: Class<*> = loader.loadClass("brave.propagation.CurrentTraceContext")
        val scopeClass: Class<*> = loader.loadClass("brave.propagation.CurrentTraceContext\$Scope")
        val tracing: Any = loader.loadClass("brave.Tracing\$Builder").getMethod("build")
            .invoke(tracingClass.getMethod("newBuilder").invoke(null))
        val tracer: Any = tracingClass.getMethod("tracer").invoke(tracing)

        fun newTrace(): Any = tracerClass.getMethod("newTrace").invoke(tracer)

        fun context(span: Any): Any = spanClass.getMethod("context").invoke(span)

        fun close() {
            tracingClass.getMethod("close").invoke(tracing)
        }
    }

    private fun <T> profiled(name: String, body: () -> T): T {
        Profiler.enter("LegacyBraveTest.$name")
        try {
            return body()
        } finally {
            Profiler.exit()
        }
    }

    /**
     * Brave 4.5.0 keeps the context of `CurrentTraceContext.Default` in a static
     * `InheritableThreadLocal` and closes the scope in a lambda, so the `brave` plugin records only
     * the spans it starts.
     */
    @Test
    fun `a 4_5 scope opens and closes without a plugin exception`() {
        val brave = Brave("4.5.0")
        try {
            val currentTraceContext = brave.tracingClass.getMethod("currentTraceContext").invoke(brave.tracing)
            val newScope = brave.currentClass.getMethod("newScope", brave.contextClass)
            val close = brave.scopeClass.getMethod("close")
            val events = CallEvents.capture {
                profiled("scope") {
                    val span = brave.newTrace()
                    brave.spanClass.getMethod("start").invoke(span)
                    close.invoke(newScope.invoke(currentTraceContext, brave.context(span)))
                    brave.spanClass.getMethod("finish").invoke(span)
                }
            }
            assertEquals(emptyList<Any?>(), events.values("profiler.plugin.exception"), "profiler.plugin.exception events")
            assertEquals(1, events.values("span.id").size, "span.id events of the started span")
        } finally {
            brave.close()
        }
    }

    /** From Brave 4.11 to 5.1, `start()` starts the span without calling `start(long)`. */
    @Test
    fun `a 4_19 span started without a timestamp is recorded`() {
        val brave = Brave("4.19.3")
        try {
            var traceId: Any? = null
            var spanId: Any? = null
            val events = CallEvents.capture {
                profiled("start") {
                    val span = brave.newTrace()
                    brave.spanClass.getMethod("start").invoke(span)
                    val context = brave.context(span)
                    traceId = brave.contextClass.getMethod("traceIdString").invoke(context)
                    spanId = java.lang.Long.toHexString(brave.contextClass.getMethod("spanId").invoke(context) as Long)
                    brave.spanClass.getMethod("finish").invoke(span)
                }
            }
            assertEquals(listOf(traceId), events.values("trace.id"), "trace.id events")
            assertEquals(listOf(spanId!!.toString().padStart(16, '0')), events.values("span.id"), "span.id events")
            assertEquals(listOf(traceId), events.values("brave.trace_id"), "brave.trace_id events")
            assertEquals(listOf(spanId), events.values("brave.span_id"), "brave.span_id events")
        } finally {
            brave.close()
        }
    }

    @Test
    fun `a 4_19 span started twice with a timestamp writes the brave parameters in both calls`() {
        val brave = Brave("4.19.3")
        try {
            val span = brave.newTrace()
            val start = brave.spanClass.getMethod("start", Long::class.javaPrimitiveType)
            val first = CallEvents.capture { profiled("first") { start.invoke(span, 1L) } }
            val second = CallEvents.capture { profiled("second") { start.invoke(span, 2L) } }
            val spanId = java.lang.Long.toHexString(brave.contextClass.getMethod("spanId").invoke(brave.context(span)) as Long)
            assertEquals(listOf(spanId), first.values("brave.span_id"), "brave.span_id events of the first call")
            assertEquals(listOf(spanId), second.values("brave.span_id"), "brave.span_id events of the second call")
            brave.spanClass.getMethod("finish").invoke(span)
        } finally {
            brave.close()
        }
    }

    @Test
    fun `a 4_19 span started outside a profiled call leaves the thread unregistered`() {
        val brave = Brave("4.19.3")
        try {
            var registered = true
            val thread = Thread {
                val span = brave.newTrace()
                brave.spanClass.getMethod("start").invoke(span)
                registered = ProfilerData.activeThreads.containsKey(Thread.currentThread())
                brave.spanClass.getMethod("finish").invoke(span)
            }
            thread.start()
            thread.join()
            assertFalse(registered, "whether the thread has profiler state")
        } finally {
            brave.close()
        }
    }
}
