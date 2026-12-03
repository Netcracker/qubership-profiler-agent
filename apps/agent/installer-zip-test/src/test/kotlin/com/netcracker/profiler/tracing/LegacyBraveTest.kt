package com.netcracker.profiler.tracing

import com.netcracker.profiler.agent.Profiler
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.io.File
import java.net.URLClassLoader

/**
 * Runs Brave 4.5.0 under the agent. Its `CurrentTraceContext.Default` keeps the context in a static
 * `InheritableThreadLocal` and closes the scope in a lambda, so the `brave` plugin records only the
 * spans it starts. The test classpath holds a later Brave, so 4.5.0 is loaded in a class loader of
 * its own, and the test reaches it through reflection.
 */
class LegacyBraveTest {
    @Test
    fun `a 4_5 scope opens and closes without a plugin exception`() {
        val loader = URLClassLoader(
            System.getProperty("brave.4.5.0.classpath")
                .split(File.pathSeparator)
                .map { File(it).toURI().toURL() }
                .toTypedArray(),
            null
        )
        // The instances are package-private subclasses, so every method is taken from its public type
        val tracingClass = loader.loadClass("brave.Tracing")
        val spanClass = loader.loadClass("brave.Span")
        val tracerClass = loader.loadClass("brave.Tracer")
        val contextClass = loader.loadClass("brave.propagation.TraceContext")
        val currentClass = loader.loadClass("brave.propagation.CurrentTraceContext")
        val builder = tracingClass.getMethod("newBuilder").invoke(null)
        val tracing = loader.loadClass("brave.Tracing\$Builder").getMethod("build").invoke(builder)
        try {
            val tracer = tracingClass.getMethod("tracer").invoke(tracing)
            val currentTraceContext = tracingClass.getMethod("currentTraceContext").invoke(tracing)
            val newScope = currentClass.getMethod("newScope", contextClass)
            val close = loader.loadClass("brave.propagation.CurrentTraceContext\$Scope").getMethod("close")
            val events = CallEvents.capture {
                Profiler.enter("LegacyBraveTest.profiled")
                try {
                    val span = tracerClass.getMethod("newTrace").invoke(tracer)
                    spanClass.getMethod("start").invoke(span)
                    val context = spanClass.getMethod("context").invoke(span)
                    close.invoke(newScope.invoke(currentTraceContext, context))
                    spanClass.getMethod("finish").invoke(span)
                } finally {
                    Profiler.exit()
                }
            }
            assertEquals(emptyList<Any?>(), events.values("profiler.plugin.exception"), "profiler.plugin.exception events")
            assertEquals(1, events.values("span.id").size, "span.id events of the started span")
        } finally {
            tracingClass.getMethod("close").invoke(tracing)
        }
    }
}
