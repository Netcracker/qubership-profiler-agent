package com.netcracker.profiler.plugins.postgresql

import com.netcracker.profiler.testkit.instrumentation.LibraryUnderTest
import com.netcracker.profiler.testkit.instrumentation.PluginInstrumentation
import com.netcracker.profiler.testkit.instrumentation.PluginInstrumentationTest

import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.MethodSource

class PostgresqlInstrumentationTest : PluginInstrumentationTest() {
    @ParameterizedTest
    @MethodSource("libraries")
    fun `no connection request is instrumented twice`(library: LibraryUnderTest) =
        PluginInstrumentation.assertNoOperationIsInstrumentedTwice(library)
}
