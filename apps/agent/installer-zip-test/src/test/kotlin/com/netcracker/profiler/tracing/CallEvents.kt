package com.netcracker.profiler.tracing

import com.netcracker.profiler.agent.DumperConstants
import com.netcracker.profiler.agent.Profiler
import com.netcracker.profiler.agent.ProfilerData
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Assertions.assertSame

/**
 * The events that reached the thread's buffer while an action ran: what the dumper writes to the
 * dump, as opposed to the `CallInfo` fields, which it does not read.
 */
class CallEvents private constructor(private val events: List<Pair<Int, Any?>>) {
    /** The values written for the event [name], in the order they were written. */
    fun values(name: String): List<Any?> {
        val tagId = DumperConstants.DATA_TAG_RECORD or ProfilerData.resolveTag(name)
        return events.filter { it.first == tagId }.map { it.second }
    }

    /** The methods whose entry was recorded, in the order they were entered. */
    fun methodsEntered(): List<String> = events
        .filter { it.first and DumperConstants.DATA_TYPE_MASK == DumperConstants.DATA_ENTER_RECORD }
        .map { ProfilerData.resolveMethodId(it.first and DumperConstants.DATA_ID_MASK) }

    companion object {
        /**
         * Runs [action] on a fresh buffer and returns the events written while it ran.
         *
         * The test JVM runs with a 16-entry `LocalBuffer`, so the action must stay small: a buffer
         * that fills up is handed to the dumper with its events, and the capture fails rather than
         * miss them.
         *
         * The capture also fails when the buffer is reset in place, which discards its events. That
         * happens when the dumper is dead or its queue rejects a buffer. A reset buffer points to
         * itself as the previous one.
         */
        fun capture(action: () -> Unit): CallEvents {
            val state = Profiler.getState()
            Profiler.exchangeBuffer(state.buffer)
            val buffer = state.buffer
            assertNotSame(buffer, buffer.prevBuffer, "The thread's buffer was reset instead of exchanged, so the dumper takes no buffers")
            val start = buffer.count
            action()
            assertSame(buffer, state.buffer, "The events overflowed the thread's buffer, so some of them are not captured")
            assertNotSame(buffer, buffer.prevBuffer, "The thread's buffer was reset, so the events written to it are discarded")
            return CallEvents((start until buffer.count).map { buffer.data[it].toInt() to buffer.value[it] })
        }
    }
}
