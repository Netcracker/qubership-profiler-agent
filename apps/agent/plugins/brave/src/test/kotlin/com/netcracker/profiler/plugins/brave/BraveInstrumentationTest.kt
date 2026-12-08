package com.netcracker.profiler.plugins.brave

import com.netcracker.profiler.testkit.instrumentation.LibraryUnderTest
import com.netcracker.profiler.testkit.instrumentation.PluginInstrumentation
import com.netcracker.profiler.testkit.instrumentation.PluginInstrumentationTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.MethodSource

/**
 * Brave moved `newScope` from `CurrentTraceContext.Default` to `ThreadLocalCurrentTraceContext` in
 * 5.2.0, so this plugin carries a rule per class and the versions in `build.gradle.kts` cover both.
 */
class BraveInstrumentationTest : PluginInstrumentationTest() {
    /**
     * The generic checks pass when a class has any selected method, and `RealSpan.start` is selected
     * in every release, so a release whose `newScope` or scope the rules miss would still pass them.
     * This test names the class each release declares them in.
     */
    @ParameterizedTest
    @MethodSource("com.netcracker.profiler.testkit.instrumentation.PluginInstrumentation#librariesUnderTest")
    fun `newScope and the scope are instrumented where the release declares them`(library: LibraryUnderTest) {
        val selected = PluginInstrumentation.selectedMethods(library)
        val version = library.name.substringAfter(' ').split('.').map { it.toInt() }
        val (newScopeOwner, scopes) = when {
            // 4.0.0 has no current-context class at all, and up to 4.5.0 the hooks cannot read it
            !atLeast(version, 4, 6, 0) -> null to emptyList()
            !atLeast(version, 5, 2, 0) -> "CurrentTraceContext\$Default" to
                listOf("CurrentTraceContext\$Default\$1DefaultCurrentTraceContextScope")
            !atLeast(version, 5, 12, 0) -> "ThreadLocalCurrentTraceContext" to
                listOf("ThreadLocalCurrentTraceContext\$1ThreadLocalScope")
            else -> "ThreadLocalCurrentTraceContext" to
                listOf("ThreadLocalCurrentTraceContext\$RevertToNullScope", "ThreadLocalCurrentTraceContext\$RevertToPreviousScope")
        }
        assertEquals(
            listOfNotNull(newScopeOwner?.let { "brave/propagation/$it" }),
            selected.filter { ".newScope(" in it }.map { it.substringBefore('.') },
            "classes whose newScope is selected in $library: $selected"
        )
        assertEquals(
            scopes.map { "brave/propagation/$it" },
            selected.filter { ".close()" in it }.map { it.substringBefore('.') }.sorted(),
            "scope classes whose close is selected in $library: $selected"
        )
    }

    private fun atLeast(version: List<Int>, major: Int, minor: Int, patch: Int): Boolean {
        val wanted = listOf(major, minor, patch)
        for (i in wanted.indices) {
            val part = version.getOrElse(i) { 0 }
            if (part != wanted[i]) {
                return part > wanted[i]
            }
        }
        return true
    }
}
