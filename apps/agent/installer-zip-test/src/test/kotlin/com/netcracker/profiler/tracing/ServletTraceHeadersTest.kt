package com.netcracker.profiler.tracing

import com.netcracker.profiler.agent.CallInfo
import com.netcracker.profiler.agent.Profiler
import com.netcracker.profiler.agent.http.HttpServletLogUtils
import com.netcracker.profiler.agent.http.ServletRequestAdapter
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy

/**
 * Runs `HttpServletLogUtils.dumpRequest` under the agent on a request that carries only headers, and
 * reads back the trace, the parent span, and the end-to-end ID it stores for the call.
 *
 * The end-to-end ID comes from the first of `X-EndToEndId`, `X-B3-TraceId`,
 * `x-client-transaction-id`, `b3`, and `traceparent` that the request carries.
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
    private fun request(headers: Map<String, String>): Any {
        val type = Class.forName("jakarta.servlet.http.HttpServletRequest")
        return Proxy.newProxyInstance(type.classLoader, arrayOf(type)) { proxy, method, args ->
            when (method.name) {
                "getHeader" -> headers.entries.firstOrNull { it.key.equals(args[0] as String, ignoreCase = true) }?.value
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

    private fun dumpRequest(vararg headers: Pair<String, String>): CallInfo {
        Profiler.enter("ServletTraceHeadersTest.dumpRequest")
        try {
            HttpServletLogUtils.dumpRequest(ServletRequestAdapter(request(mapOf(*headers))))
            return Profiler.getState().callInfo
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
    fun `b3 ranks above traceparent for the end-to-end ID, and traceparent sets the parent`() {
        // A propagator that sends both sends the same context in each. When they differ, the
        // header read last, traceparent, sets the trace and the parent.
        val call = dumpRequest("b3" to b3, "traceparent" to traceparent)
        assertEquals(b3TraceId, call.endToEndId, "endToEndId")
        assertEquals(traceparentTraceId, call.traceId, "traceId")
        assertEquals(traceparentParentId, call.parentSpanId, "parentSpanId")
    }

    @Test
    fun `a request without propagation headers records no trace`() {
        val call = dumpRequest("x-request-id" to "r-1")
        assertNull(call.traceId, "traceId")
        assertNull(call.parentSpanId, "parentSpanId")
        assertNull(call.endToEndId, "endToEndId")
    }
}
