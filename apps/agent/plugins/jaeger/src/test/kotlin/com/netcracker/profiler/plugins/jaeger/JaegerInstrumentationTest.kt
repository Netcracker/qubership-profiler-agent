package com.netcracker.profiler.plugins.jaeger

import com.netcracker.profiler.testkit.instrumentation.LibraryUnderTest
import com.netcracker.profiler.testkit.instrumentation.PluginInstrumentation
import com.netcracker.profiler.testkit.instrumentation.PluginInstrumentationTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.MethodSource

/**
 * OpenTracing 0.32 makes a span active through either `activate` overload, and 0.33 keeps only
 * `activate(Span)`. The versions in `build.gradle.kts` cover both.
 */
class JaegerInstrumentationTest : PluginInstrumentationTest() {
    @ParameterizedTest
    @MethodSource("com.netcracker.profiler.testkit.instrumentation.PluginInstrumentation#librariesUnderTest")
    fun `every activate overload the release has is instrumented`(library: LibraryUnderTest) {
        val selected = PluginInstrumentation.selectedMethods(library)
        val manager = "io/opentracing/util/ThreadLocalScopeManager"
        val expected = mutableListOf("$manager.activate(Lio/opentracing/Span;)Lio/opentracing/Scope;")
        if (library.name == "opentracing-util 0.32.0") {
            expected += "$manager.activate(Lio/opentracing/Span;Z)Lio/opentracing/Scope;"
        }
        assertEquals(expected.sorted(), selected.filter { "$manager.activate(" in it }.sorted(), "activate methods selected in $library")
        assertEquals(
            listOf("io/opentracing/util/ThreadLocalScope.close()V"),
            selected.filter { "ThreadLocalScope." in it },
            "scope methods selected in $library"
        )
    }
}
