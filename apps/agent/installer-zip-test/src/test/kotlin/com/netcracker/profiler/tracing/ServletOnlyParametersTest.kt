package com.netcracker.profiler.tracing

import com.netcracker.profiler.agent.Bootstrap
import com.netcracker.profiler.agent.Configuration_01
import com.netcracker.profiler.agent.EnhancementRegistry
import com.netcracker.profiler.agent.EnhancerRegistryPlugin
import com.netcracker.profiler.agent.ParameterInfo
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.w3c.dom.Element
import java.lang.reflect.Proxy

/**
 * A servlet plugin records `trace.id` and `parent.span.id` from propagation headers without any
 * tracer plugin installed, so it has to declare them as indexed itself. It declares `span.id`,
 * which only a tracer plugin records, along with them, and the test checks all three declarations.
 *
 * Each plugin the agent loaded is initialized again against a configuration that holds nothing
 * else, as in a distribution with no tracer plugin. The full configuration of
 * the agent would not do: the tracer plugins in it declare the same parameters.
 */
class ServletOnlyParametersTest {
    private val parameters = mutableMapOf<String, ParameterInfo>()

    private fun configuration(): Configuration_01 {
        val registry = Proxy.newProxyInstance(javaClass.classLoader, arrayOf(EnhancementRegistry::class.java)) { _, _, _ -> null }
        return Proxy.newProxyInstance(javaClass.classLoader, arrayOf(Configuration_01::class.java)) { _, method, args ->
            when (method.name) {
                "getParameterInfo" -> parameters.getOrPut(args[0] as String) { ParameterInfo(args[0] as String) }
                "getEnhancementRegistry" -> registry
                else -> null
            }
        } as Configuration_01
    }

    @ParameterizedTest
    @ValueSource(strings = ["http", "jetty_http", "jetty10_http", "tomcat_http", "tomcat10_http", "undertow_http", "undertow23_http"])
    fun `a servlet plugin indexes the trace IDs on its own`(plugin: String) {
        // The agent's own instance: creating one would register it with the running agent
        val enhancer = Bootstrap.getPlugin(EnhancerRegistryPlugin::class.java).getEnhancerPlugin(plugin)
        assertNotNull(enhancer, "the agent loaded the $plugin plugin")
        enhancer.javaClass.getMethod("init", Element::class.java, Configuration_01::class.java)
            .invoke(enhancer, null, configuration())
        assertEquals(true, parameters["trace.id"]?.index, "trace.id is indexed")
        assertEquals(true, parameters["trace.id"]?.list, "trace.id is a list")
        assertEquals(true, parameters["span.id"]?.index, "span.id is indexed")
        assertEquals(true, parameters["parent.span.id"]?.index, "parent.span.id is indexed")
    }
}
