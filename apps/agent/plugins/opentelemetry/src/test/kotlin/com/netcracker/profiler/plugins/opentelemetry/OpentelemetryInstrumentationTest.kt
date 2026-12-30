package com.netcracker.profiler.plugins.opentelemetry

import com.netcracker.profiler.testkit.instrumentation.LibraryUnderTest
import com.netcracker.profiler.testkit.instrumentation.PluginInstrumentation
import com.netcracker.profiler.testkit.instrumentation.PluginInstrumentationTest
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.MethodSource

/**
 * The SDK renamed its span class in 1.13.0, and the context scope changed from a lambda to
 * `ScopeImpl` in 1.22.0. The plugin carries a rule per form, and the versions in `build.gradle.kts`
 * cover each one.
 */
class OpentelemetryInstrumentationTest : PluginInstrumentationTest() {
    /**
     * The generic checks pass when a class has any selected method, so a release whose scope the
     * rules miss would still pass them: the storage's `attach` is selected in every release. This
     * test names the form of the scope, and of the SDK span, each release has.
     */
    @ParameterizedTest
    @MethodSource("com.netcracker.profiler.testkit.instrumentation.PluginInstrumentation#librariesUnderTest")
    fun `each class is instrumented in the form the release has`(library: LibraryUnderTest) {
        val selected = PluginInstrumentation.selectedMethods(library)
        val (artifact, version) = library.name.split(' ')
        val (major, minor) = version.split('.').map { it.toInt() }
        // The Java agent 1.x bundles the API 1.x up to 1.21
        val lambdaScope = if (artifact == "opentelemetry-javaagent") major < 2 else major == 1 && minor < 22
        val scopeClose = if (lambdaScope) "ThreadLocalContextStorage.lambda\$attach\$0(" else "ThreadLocalContextStorage\$ScopeImpl.close()"
        assertTrue(selected.any { "ThreadLocalContextStorage.attach(" in it }, "attach is selected in $library: $selected")
        assertTrue(selected.any { scopeClose in it }, "$scopeClose is selected in $library: $selected")
        if (artifact == "opentelemetry-sdk-trace") {
            assertTrue(selected.any { "SdkSpanBuilder.setParent(" in it }, "SdkSpanBuilder.setParent is selected in $library: $selected")
            // The span class was renamed in 1.13.0
            val span = if (major == 1 && minor < 13) "sdk/trace/RecordEventsReadableSpan.<init>(" else "sdk/trace/SdkSpan.<init>("
            assertTrue(selected.any { span in it }, "$span is selected in $library: $selected")
        }
    }
}
