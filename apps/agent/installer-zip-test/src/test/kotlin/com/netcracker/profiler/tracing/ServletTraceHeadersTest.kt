package com.netcracker.profiler.tracing

import com.netcracker.profiler.agent.CallInfo
import com.netcracker.profiler.agent.Profiler
import com.netcracker.profiler.agent.http.HttpServletLogUtils
import com.netcracker.profiler.agent.http.ServletRequestAdapter
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.export.SpanExporter
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.lang.reflect.Proxy

/**
 * Runs `HttpServletLogUtils.dumpRequest` under the agent on a request that carries only headers, and
 * reads back the trace, the parent span, and the end-to-end ID it stores for the call.
 *
 * The end-to-end ID comes from the first of `X-EndToEndId`, the `nc.esc.tid` and `PT` cookies,
 * `X-B3-TraceId`, and `x-client-transaction-id` that the request carries, and otherwise from the
 * trace of the propagation headers. The trace and the parent come from one header: `traceparent`,
 * then `b3`, then the B3 multi headers.
 */
class ServletTraceHeadersTest {
    private val traceparentTraceId = "0af7651916cd43dd8448eb211c80319c"
    private val traceparentParentId = "b7ad6b7169203331"
    private val traceparent = "00-$traceparentTraceId-$traceparentParentId-01"
    private val b3TraceId = "80f198ee56343ba864fe8b2a57d3eff7"
    private val b3SpanId = "e457b5a2e4d86bd1"
    private val b3 = "$b3TraceId-$b3SpanId-1"
    private val multiTraceId = "463ac35c9f6413ad48485a3953bb6124"
    private val multiSpanId = "a2fb4a1d1a96d312"

    /**
     * A Jakarta `HttpServletRequest` with [headers] and nothing else. The interface is loaded at
     * run time, because the profiler reaches every request method through reflection as well.
     */
    private fun request(
        headers: Map<String, String>,
        cookies: Map<String, String>,
        attributes: MutableMap<String, Any?> = mutableMapOf(),
    ): Any {
        val type = Class.forName("jakarta.servlet.http.HttpServletRequest")
        return Proxy.newProxyInstance(type.classLoader, arrayOf(type)) { proxy, method, args ->
            when (method.name) {
                "setAttribute" -> attributes.put(args[0] as String, args[1]).let { null }
                "getHeader" -> headers.entries.firstOrNull { it.key.equals(args[0] as String, ignoreCase = true) }?.value
                "getCookies" -> if (cookies.isEmpty()) null else cookies(cookies)
                "getRequestURL" -> StringBuffer("http://localhost/orders")
                "getMethod" -> "GET"
                "getRemoteAddr" -> "127.0.0.1"
                "getRemoteHost" -> "localhost"
                "hashCode" -> System.identityHashCode(proxy)
                "equals" -> proxy === args[0]
                "toString" -> "request with $headers"
                else -> null
            }
        }
    }

    /** Jakarta `Cookie` objects, in the order of [cookies]. */
    private fun cookies(cookies: Map<String, String>): Any {
        val type = Class.forName("jakarta.servlet.http.Cookie")
        val constructor = type.getConstructor(String::class.java, String::class.java)
        val array = java.lang.reflect.Array.newInstance(type, cookies.size)
        cookies.entries.forEachIndexed { index, (name, value) ->
            java.lang.reflect.Array.set(array, index, constructor.newInstance(name, value))
        }
        return array
    }

    private fun dumpRequest(vararg headers: Pair<String, String>): CallInfo =
        dumpRequest(headers.toMap(), emptyMap())

    /**
     * Logs a request in a profiled call and returns the call's `CallInfo`. [before] runs in the call
     * first, as the code that handles the request before the profiler logs it would.
     */
    private fun dumpRequest(
        headers: Map<String, String>,
        cookies: Map<String, String>,
        before: (CallInfo) -> Unit = {},
    ): CallInfo {
        Profiler.enter("ServletTraceHeadersTest.dumpRequest")
        try {
            val callInfo = Profiler.getState().callInfo
            before(callInfo)
            HttpServletLogUtils.dumpRequest(ServletRequestAdapter(request(headers, cookies)))
            return callInfo
        } finally {
            Profiler.exit()
        }
    }

    @Test
    fun `a traceparent header sets the trace, the parent, and the end-to-end ID`() {
        val call = dumpRequest("traceparent" to traceparent)
        assertEquals(traceparentTraceId, call.traceId, "traceId")
        assertEquals(traceparentParentId, call.parentSpanId, "parentSpanId")
        assertEquals(traceparentTraceId, call.endToEndId, "endToEndId")
    }

    @Test
    fun `a b3 header sets the trace, the parent, and the end-to-end ID`() {
        val call = dumpRequest("b3" to b3)
        assertEquals(b3TraceId, call.traceId, "traceId")
        assertEquals(b3SpanId, call.parentSpanId, "parentSpanId")
        assertEquals(b3TraceId, call.endToEndId, "endToEndId")
    }

    @Test
    fun `b3 multi headers set the trace, the parent, and the end-to-end ID`() {
        val call = dumpRequest("X-B3-TraceId" to multiTraceId, "X-B3-SpanId" to multiSpanId)
        assertEquals(multiTraceId, call.traceId, "traceId")
        assertEquals(multiSpanId, call.parentSpanId, "parentSpanId")
        assertEquals(multiTraceId, call.endToEndId, "endToEndId")
    }

    @Test
    fun `X-EndToEndId ranks above X-B3-TraceId`() {
        val call = dumpRequest(
            "X-EndToEndId" to "e2e-1",
            "X-B3-TraceId" to multiTraceId,
            "X-B3-SpanId" to multiSpanId,
        )
        assertEquals("e2e-1", call.endToEndId, "endToEndId")
        assertEquals(multiTraceId, call.traceId, "traceId")
    }

    @Test
    fun `X-B3-TraceId ranks above x-client-transaction-id`() {
        val call = dumpRequest(
            "X-B3-TraceId" to multiTraceId,
            "X-B3-SpanId" to multiSpanId,
            "x-client-transaction-id" to "tx-42",
        )
        assertEquals(multiTraceId, call.endToEndId, "endToEndId")
    }

    @Test
    fun `x-client-transaction-id ranks above b3`() {
        val call = dumpRequest("b3" to b3, "x-client-transaction-id" to "tx-42")
        assertEquals("tx-42", call.endToEndId, "endToEndId")
        assertEquals(b3TraceId, call.traceId, "traceId")
        assertEquals(b3SpanId, call.parentSpanId, "parentSpanId")
    }

    @Test
    fun `traceparent wins over b3 for the end-to-end ID, the trace, and the parent`() {
        // A propagator that sends both sends the same context in each. When they differ, one
        // header supplies all three, so they belong to the same trace.
        val call = dumpRequest("b3" to b3, "traceparent" to traceparent)
        assertEquals(traceparentTraceId, call.endToEndId, "endToEndId")
        assertEquals(traceparentTraceId, call.traceId, "traceId")
        assertEquals(traceparentParentId, call.parentSpanId, "parentSpanId")
    }

    /**
     * A span of another trace is current when the request is logged. Each header format has to
     * give the request the same end-to-end ID, which `afterRequest` passes on as `x-nc-trace-id`.
     */
    @ParameterizedTest
    @ValueSource(strings = ["traceparent", "b3"])
    fun `every header format gives the same end-to-end ID under a span of another trace`(header: String) {
        val value = if (header == "b3") "$traceparentTraceId-$traceparentParentId-1" else traceparent
        // A processor keeps SDK tracing enabled even though this test does not export spans.
        val span = SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(SpanExporter.composite()))
            .build()
            .get("test").spanBuilder("unrelated").startSpan()
        val attributes = mutableMapOf<String, Any?>()
        try {
            span.makeCurrent().use {
                Profiler.enter("ServletTraceHeadersTest.dumpRequest")
                try {
                    val adapter = ServletRequestAdapter(request(mapOf(header to value), emptyMap(), attributes))
                    HttpServletLogUtils.dumpRequest(adapter)
                    HttpServletLogUtils.afterRequest(adapter)
                } finally {
                    Profiler.exit()
                }
            }
        } finally {
            span.end()
        }
        assertEquals(traceparentTraceId, attributes["x-nc-trace-id"], "x-nc-trace-id")
    }

    @Test
    fun `the raw B3 multi headers are written beside the IDs taken from them`() {
        val events = CallEvents.capture {
            dumpRequest("X-B3-TraceId" to multiTraceId, "X-B3-SpanId" to multiSpanId, "X-B3-ParentSpanId" to traceparentParentId)
        }
        assertEquals(listOf(multiTraceId), events.values("X-B3-TraceId"), "X-B3-TraceId events")
        assertEquals(listOf(multiSpanId), events.values("X-B3-SpanId"), "X-B3-SpanId events")
        assertEquals(listOf(traceparentParentId), events.values("X-B3-ParentSpanId"), "X-B3-ParentSpanId events")
        assertEquals(listOf(multiTraceId), events.values("trace.id"), "trace.id events")
        assertEquals(listOf(multiSpanId), events.values("parent.span.id"), "parent.span.id events")
        assertEquals(listOf(multiTraceId), events.values("end.to.end.id"), "end.to.end.id events")
    }

    @Test
    fun `the b3 header wins over b3 multi headers for the trace and the parent`() {
        val call = dumpRequest("b3" to b3, "X-B3-TraceId" to multiTraceId, "X-B3-SpanId" to multiSpanId)
        assertEquals(b3TraceId, call.traceId, "traceId")
        assertEquals(b3SpanId, call.parentSpanId, "parentSpanId")
        // X-B3-TraceId keeps the rank it had for the end-to-end ID before b3 was read
        assertEquals(multiTraceId, call.endToEndId, "endToEndId")
    }

    @Test
    fun `the nc_esc_tid cookie ranks above every propagation header`() {
        val call = dumpRequest(
            mapOf("X-B3-TraceId" to multiTraceId, "X-B3-SpanId" to multiSpanId, "b3" to b3, "traceparent" to traceparent),
            mapOf("nc.esc.tid" to "cookie-e2e"),
        )
        assertEquals("cookie-e2e", call.endToEndId, "endToEndId")
        assertEquals(traceparentTraceId, call.traceId, "traceId")
    }

    @Test
    fun `the PT cookie ranks above every propagation header`() {
        val call = dumpRequest(
            mapOf("X-B3-TraceId" to multiTraceId, "X-B3-SpanId" to multiSpanId, "b3" to b3),
            mapOf("PT" to "pt.source=orders&pt.start=1700000000000&sn.uid=u1"),
        )
        assertEquals("orders#1700000000000#u1", call.endToEndId, "endToEndId")
    }

    @Test
    fun `X-EndToEndId ranks above the cookies`() {
        val call = dumpRequest(mapOf("X-EndToEndId" to "e2e-1"), mapOf("nc.esc.tid" to "cookie-e2e"))
        assertEquals("e2e-1", call.endToEndId, "endToEndId")
    }

    @Test
    fun `a b3 header leaves an end-to-end ID the call has already`() {
        val call = dumpRequest(mapOf("b3" to b3), emptyMap()) { it.setEndToEndId("set-earlier") }
        assertEquals("set-earlier", call.endToEndId, "endToEndId")
        assertEquals(b3TraceId, call.traceId, "traceId")
    }

    @Test
    fun `an empty X-EndToEndId leaves the propagation headers to supply the end-to-end ID`() {
        val call = dumpRequest("X-EndToEndId" to "", "b3" to b3)
        assertEquals(b3TraceId, call.traceId, "traceId")
    }

    @Test
    fun `an empty X-EndToEndId leaves X-B3-TraceId to supply the end-to-end ID`() {
        val call = dumpRequest("X-EndToEndId" to "", "X-B3-TraceId" to multiTraceId, "X-B3-SpanId" to multiSpanId)
        assertEquals(multiTraceId, call.endToEndId, "endToEndId")
    }

    @Test
    fun `a request without propagation headers records no trace`() {
        val call = dumpRequest("x-request-id" to "r-1")
        assertNull(call.traceId, "traceId")
        assertNull(call.parentSpanId, "parentSpanId")
        assertNull(call.endToEndId, "endToEndId")
    }
}
