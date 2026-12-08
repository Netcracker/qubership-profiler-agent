package org.qubership.profiler.diagtools

import com.netcracker.profiler.test.agent.LogToConsolePrinter
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.fail
import org.junit.jupiter.api.Test
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy
import org.testcontainers.utility.MountableFile
import java.io.File
import java.time.Duration

class DiagBootstrapTest {
    @Test
    fun doesNotFetchExternalConfigWhenModeOff() {
        val output = runBootstrap(mapOf("NC_DIAGNOSTIC_MODE" to "off")).calls
        assertFalse(output.contains("consulCfg")) {
            "diagtools consulCfg should not be called when NC_DIAGNOSTIC_MODE=off. Calls:\n${output}"
        }
    }

    @Test
    fun fetchesExternalConfigWhenModeIsNotSet() {
        val output = runBootstrap(emptyMap()).calls
        assertTrue(output.contains("consulCfg")) {
            "diagtools consulCfg should be called when mode is not set and consul is enabled. Calls:\n${output}"
        }
    }

    @Test
    fun emptyModeWithoutProfilerEnabledResolvesToOff() {
        assertMode(mapOf("NC_DIAGNOSTIC_MODE" to ""), expectedMode = "off", expectAgent = false)
    }

    @Test
    fun emptyModeWithEmptyProfilerEnabledResolvesToOff() {
        assertMode(
            mapOf("NC_DIAGNOSTIC_MODE" to "", "PROFILER_ENABLED" to ""),
            expectedMode = "off",
            expectAgent = false,
        )
    }

    @Test
    fun emptyModeWithProfilerEnabledTrueResolvesToDev() {
        assertMode(
            mapOf("NC_DIAGNOSTIC_MODE" to "", "PROFILER_ENABLED" to "true"),
            expectedMode = "dev",
            expectAgent = true,
            alreadyUpdated = true,
        )
    }

    @Test
    fun emptyModeWithProfilerEnabledFalseResolvesToOff() {
        assertMode(
            mapOf("NC_DIAGNOSTIC_MODE" to "", "PROFILER_ENABLED" to "false"),
            expectedMode = "off",
            expectAgent = false,
        )
    }

    @Test
    fun emptyModeWithOtherProfilerEnabledValueResolvesToOff() {
        assertMode(
            mapOf("NC_DIAGNOSTIC_MODE" to "", "PROFILER_ENABLED" to "yes"),
            expectedMode = "off",
            expectAgent = false,
        )
    }

    @Test
    fun unsetModeWithoutProfilerEnabledResolvesToProd() {
        assertMode(emptyMap(), expectedMode = "prod", expectAgent = true)
    }

    @Test
    fun unsetModeWithProfilerEnabledTrueResolvesToDev() {
        assertMode(
            mapOf("PROFILER_ENABLED" to "true"),
            expectedMode = "dev",
            expectAgent = true,
            alreadyUpdated = true,
        )
    }

    @Test
    fun explicitProdIsKept() {
        assertMode(
            mapOf("NC_DIAGNOSTIC_MODE" to "prod", "PROFILER_ENABLED" to "false"),
            expectedMode = "prod",
            expectAgent = true,
        )
    }

    @Test
    fun explicitDevIsKept() {
        assertMode(
            mapOf("NC_DIAGNOSTIC_MODE" to "dev", "PROFILER_ENABLED" to "false"),
            expectedMode = "dev",
            expectAgent = true,
            alreadyUpdated = true,
        )
    }

    @Test
    fun explicitOffIsKept() {
        assertMode(
            mapOf("NC_DIAGNOSTIC_MODE" to "off", "PROFILER_ENABLED" to "true"),
            expectedMode = "off",
            expectAgent = false,
        )
    }

    /**
     * Runs the bootstrap and checks the mode it resolves and whether it attaches the agent.
     *
     * A `dev` run sources the bootstrap with `UPDATED`, the argument the script passes to itself after it downloads
     * an update. Without it, the download fails in the container and the script switches the mode to `prod`, so the
     * test could not observe `dev`.
     */
    private fun assertMode(
        env: Map<String, String>,
        expectedMode: String,
        expectAgent: Boolean,
        alreadyUpdated: Boolean = false,
    ) {
        val result = runBootstrap(env, alreadyUpdated)
        assertEquals(expectedMode, result.mode) {
            "Unexpected NC_DIAGNOSTIC_MODE for env $env. X_JAVA_ARGS: ${result.javaArgs}"
        }
        assertEquals(expectAgent, result.javaArgs.contains("-javaagent:")) {
            "Unexpected -javaagent presence for env $env. X_JAVA_ARGS: ${result.javaArgs}"
        }
    }

    private class BootstrapResult(val calls: String, val mode: String, val javaArgs: String)

    private fun runBootstrap(extraEnv: Map<String, String>, alreadyUpdated: Boolean = false): BootstrapResult {
        val bootstrapScript = File("scripts/diag-bootstrap.sh").absoluteFile
        val libScript = File("scripts/diag-lib.sh").absoluteFile
        require(bootstrapScript.isFile) { "diag-bootstrap script not found at $bootstrapScript" }
        require(libScript.isFile) { "diag-lib script not found at $libScript" }

        val bootstrapArgs = if (alreadyUpdated) " UPDATED" else ""
        val cmd =
            // language=bash
            """
            set -e
            chmod +x /app/diag/diag-bootstrap.sh
            cat > /app/diag/diagtools << 'SH'
            #!/bin/sh
            echo "$@" >> /tmp/diagtools_calls.log
            exit 0
            SH
            chmod +x /app/diag/diagtools

            . /app/diag/diag-bootstrap.sh$bootstrapArgs

            echo '===CALLS_START==='
            cat /tmp/diagtools_calls.log 2>/dev/null || true
            echo '===CALLS_END==='
            echo "===MODE_START===${'$'}{NC_DIAGNOSTIC_MODE}===MODE_END==="
            echo "===ARGS_START===${'$'}{X_JAVA_ARGS}===ARGS_END==="
            """.trimIndent()

        GenericContainer("eclipse-temurin:21-jdk")
            .withLogConsumer(LogToConsolePrinter("[diag-bootstrap-test] "))
            .withEnv("NC_DIAGNOSTIC_FOLDER", "/app/diag")
            .withEnv("CONSUL_ENABLED", "true")
            .withEnv("CONSUL_URL", "http://consul:8500")
            .withEnv("DIAGNOSTIC_CENTER_DUMPS_ENABLED", "false")
            .withStartupCheckStrategy(
                OneShotStartupCheckStrategy().withTimeout(Duration.ofSeconds(30))
            )
            .withCopyFileToContainer(
                MountableFile.forHostPath(bootstrapScript.absolutePath, 0b111_101_101),
                "/app/diag/diag-bootstrap.sh"
            )
            .withCopyFileToContainer(
                MountableFile.forHostPath(libScript.absolutePath, 0b111_101_101),
                "/app/diag/diag-lib.sh"
            )
            .withCommand("bash", "-c", cmd)
            .apply {
                for ((key, value) in extraEnv) {
                    withEnv(key, value)
                }
            }
            .use { container ->
                container.start()
                val logs = container.logs
                return BootstrapResult(
                    calls = section(logs, "CALLS"),
                    mode = section(logs, "MODE"),
                    javaArgs = section(logs, "ARGS"),
                )
            }
    }

    /**
     * Returns the text between `===<name>_START===` and the next `===<name>_END===` in [logs].
     *
     * Fails the test and prints the whole container output when either marker is missing.
     */
    private fun section(logs: String, name: String): String {
        val startMarker = "===${name}_START==="
        val endMarker = "===${name}_END==="
        val start = logs.indexOf(startMarker)
        if (start < 0) {
            fail<Nothing>("Marker $startMarker not found in container output:\n$logs")
        }
        val contentStart = start + startMarker.length
        val end = logs.indexOf(endMarker, contentStart)
        if (end < 0) {
            fail<Nothing>("Marker $endMarker not found after $startMarker in container output:\n$logs")
        }
        return logs.substring(contentStart, end)
    }
}
