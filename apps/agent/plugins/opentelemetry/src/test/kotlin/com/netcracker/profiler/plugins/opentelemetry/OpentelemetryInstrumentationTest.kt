package com.netcracker.profiler.plugins.opentelemetry

import com.netcracker.profiler.testkit.instrumentation.PluginInstrumentationTest

/**
 * The SDK renamed its span class in 1.13.0, and the context scope changed from a lambda to
 * `ScopeImpl` in 1.22.0. The plugin carries a rule per form, and the versions in `build.gradle.kts`
 * cover each one.
 */
class OpentelemetryInstrumentationTest : PluginInstrumentationTest()
