package com.netcracker.profiler.agent

import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource

/**
 * A `traceparent` header is `version-traceid-parentid-flags` in lowercase hex, as W3C Trace Context
 * defines it. A `b3` header is `traceid-spanid[-sampling[-parentspanid]]`, as Zipkin's B3 single
 * format defines it. A header that breaks its format yields no ID at all, so a malformed value never
 * reaches the call as a trace ID.
 */
class TraceIdsTest {
    private val traceId = "4bf92f3577b34da6a3ce929d0e0e4736"
    private val parentId = "00f067aa0ba902b7"

    @Test
    fun `a version 00 header yields its trace ID and parent ID`() {
        assertArrayEquals(arrayOf(traceId, parentId), TraceIds.traceparentIds("00-$traceId-$parentId-01"))
    }

    @Test
    fun `whitespace around the header is ignored`() {
        assertArrayEquals(arrayOf(traceId, parentId), TraceIds.traceparentIds("  00-$traceId-$parentId-00\t"))
    }

    @Test
    fun `a later version is read by its first four fields`() {
        assertArrayEquals(arrayOf(traceId, parentId), TraceIds.traceparentIds("01-$traceId-$parentId-01-extra"))
    }

    @Test
    fun `a missing header yields nothing`() {
        assertNull(TraceIds.traceparentIds(null))
    }

    @ParameterizedTest
    @ValueSource(
        strings = [
            "",
            "00",
            // Version 00 has no fields after the flags
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
            // A later version separates an extra field with a dash
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01extra",
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-011",
            "00_4bf92f3577b34da6a3ce929d0e0e4736_00f067aa0ba902b7_01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7_01",
            "0g-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0x",
        ]
    )
    fun `a malformed header yields no IDs`(header: String) {
        assertNull(TraceIds.traceparentIds(header))
    }

    @ParameterizedTest
    @ValueSource(
        strings = [
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-d",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0-05e3ac9a4f6e3b90",
            // Deferred sampling with a parent, as Brave writes it
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-05e3ac9a4f6e3b90",
            " 4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1 ",
        ]
    )
    fun `a b3 header yields its trace ID and span ID`(header: String) {
        assertArrayEquals(arrayOf(traceId, parentId), TraceIds.b3Ids(header))
    }

    @Test
    fun `a b3 header keeps a 64-bit trace ID as it is`() {
        assertArrayEquals(arrayOf("a3ce929d0e0e4736", parentId), TraceIds.b3Ids("a3ce929d0e0e4736-$parentId-1"))
    }

    @Test
    fun `a missing b3 header yields nothing`() {
        assertNull(TraceIds.b3Ids(null))
    }

    @ParameterizedTest
    @ValueSource(
        strings = [
            "",
            "4bf92f3577b34da6a3ce929d0e0e4736",
            "4bf92f3577b34da6a3ce929d0e0e4736-",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b",
            "4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7",
            "4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7",
            "00000000000000000000000000000000-00f067aa0ba902b7",
            "4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-2",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b71",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1-",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1-05e3ac9a4f6e3b9",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1-05E3AC9A4F6E3B90",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1-0000000000000000",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1-05e3ac9a4f6e3b90-1",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-05e3ac9a4f6e3b90-1",
            "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0000000000000000",
        ]
    )
    fun `a malformed b3 header yields no IDs`(header: String) {
        assertNull(TraceIds.b3Ids(header))
    }

    /** Valid B3: the header carries a sampling decision and nothing else. */
    @ParameterizedTest
    @ValueSource(strings = ["0", "1", "d"])
    fun `a sampling-only b3 header yields no IDs`(header: String) {
        assertNull(TraceIds.b3Ids(header))
    }

    @Test
    fun `b3 multi headers yield their trace ID and span ID`() {
        assertArrayEquals(
            arrayOf("463ac35c9f6413ad48485a3953bb6124", "a2fb4a1d1a96d312"),
            TraceIds.b3MultiIds(" 463ac35c9f6413ad48485a3953bb6124", "a2fb4a1d1a96d312 "),
        )
    }

    @ParameterizedTest(name = "X-B3-TraceId={0}, X-B3-SpanId={1}")
    @CsvSource(
        value = [
            "463ac35c9f6413ad48485a3953bb6124, NULL",
            "NULL, a2fb4a1d1a96d312",
            "463ac35c9f6413ad48485a3953bb6124, a2fb4a1d1a96d31",
        ],
        nullValues = ["NULL"],
    )
    fun `b3 multi headers yield no IDs unless both are valid`(traceId: String?, spanId: String?) {
        assertNull(TraceIds.b3MultiIds(traceId, spanId))
    }

    @Test
    fun `a valid traceparent outranks b3 and the B3 multi headers`() {
        assertArrayEquals(
            arrayOf(traceId, parentId),
            TraceIds.propagationIds(
                "00-$traceId-$parentId-01",
                "80f198ee56343ba864fe8b2a57d3eff7-e457b5a2e4d86bd1-1",
                "463ac35c9f6413ad48485a3953bb6124",
                "a2fb4a1d1a96d312",
            ),
        )
    }

    @Test
    fun `b3 outranks the B3 multi headers`() {
        assertArrayEquals(
            arrayOf("80f198ee56343ba864fe8b2a57d3eff7", "e457b5a2e4d86bd1"),
            TraceIds.propagationIds(
                "00-not-a-traceparent",
                "80f198ee56343ba864fe8b2a57d3eff7-e457b5a2e4d86bd1-1",
                "463ac35c9f6413ad48485a3953bb6124",
                "a2fb4a1d1a96d312",
            ),
        )
    }

    @Test
    fun `no propagation header yields no IDs`() {
        assertNull(TraceIds.propagationIds(null, "1", null, null))
    }

    @Test
    fun `a numeric span ID is rendered as 16 hex characters`() {
        assertEquals("00f067aa0ba902b7", TraceIds.toSpanIdString(0x00f067aa0ba902b7L))
        assertEquals("0000000000000001", TraceIds.toSpanIdString(1L))
        assertEquals("ffffffffffffffff", TraceIds.toSpanIdString(-1L))
    }

    @Test
    fun `storage IDs keep their released values`() {
        // Plugin code inlines these constants, so a plugin built against a released agent passes
        // the released values to a newer boot runtime
        assertEquals(0, TraceIds.APPLICATION_STORAGE, "APPLICATION_STORAGE, released in 4.0.11")
        assertEquals(1, TraceIds.AGENT_STORAGE, "AGENT_STORAGE, released in 4.0.11")
    }
}
