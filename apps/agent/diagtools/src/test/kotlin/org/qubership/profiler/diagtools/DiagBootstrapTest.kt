package org.qubership.profiler.diagtools

import com.netcracker.profiler.test.agent.LogToConsolePrinter
import org.junit.jupiter.api.Assertions.assertAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.fail
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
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

    @Test
    fun `runtime data goes to a writable app ncdiag and the agent reads a copy of its config there`() {
        val folders = resolveFolders("mkdir /app/ncdiag")
        assertAll(
            { assertEquals("/app/diag", folders.home, "NC_DIAGNOSTIC_HOME") },
            { assertEquals("/app/ncdiag", folders.folder, "NC_DIAGNOSTIC_FOLDER") },
            { assertJavaArg(folders, "-javaagent:/app/diag/lib/agent.jar") },
            { assertJavaArg(folders, "-Dprofiler.home=/app/diag") },
            { assertJavaArg(folders, "-Dprofiler.config=/app/ncdiag/config/_config.xml") },
            { assertJavaArg(folders, "-Dprofiler.dump=/app/ncdiag/localdump") },
        )
    }

    @Test
    fun `an explicit NC_DIAGNOSTIC_FOLDER equal to the install folder keeps one folder`() {
        val folders = resolveFolders("mkdir /app/ncdiag", mapOf("NC_DIAGNOSTIC_FOLDER" to "/app/diag"))
        assertOneFolder(folders, "/app/diag")
    }

    @Test
    fun `a legacy PROFILER_FOLDER equal to the install folder keeps one folder`() {
        val folders = resolveFolders("mkdir /app/ncdiag", mapOf("PROFILER_FOLDER" to "/app/diag"))
        assertOneFolder(folders, "/app/diag")
    }

    @Test
    fun `settings and configuration left in app ncdiag by an earlier container are not used`() {
        // An emptyDir at /app/ncdiag outlives a container restart
        val folders = resolveFolders(
            // language=bash
            """
            mkdir -p /app/ncdiag/properties /app/ncdiag/config/default
            echo false > /app/ncdiag/properties/NC_DIAGNOSTIC_ESC_ENABLED
            echo '<profiler-configuration/>' > /app/ncdiag/config/default/custom-config.xml
            """.trimIndent(),
            probe = "ls /app/ncdiag/config/default",
        )
        assertAll(
            { assertJavaArg(folders, "-javaagent:/app/diag/lib/agent.jar") },
            { assertEquals("", folders.probe, "files in /app/ncdiag/config/default") },
        )
    }

    @Test
    fun `runtime data stays in the install folder when app ncdiag does not exist`() {
        val folders = resolveFolders("")
        assertOneFolder(folders, "/app/diag")
    }

    @Test
    fun `runtime data stays in the install folder when app ncdiag is not writable`() {
        // The OpenShift case: the image created /app/ncdiag, and the pod runs under another uid
        val folders = resolveFolders("mkdir /app/ncdiag && chown -R 1000:1000 /app/diag", runAsUid = 1000)
        assertOneFolder(folders, "/app/diag")
    }

    @Test
    fun `runtime data stays in the install folder when diag-lib predates NC_DIAGNOSTIC_HOME`() {
        val folders = resolveFolders("mkdir /app/ncdiag && cp /fixtures/diag-lib-before-home-split.sh /app/diag/diag-lib.sh")
        assertOneFolder(folders, "/app/diag")
    }

    @ParameterizedTest
    @ValueSource(strings = ["NC_DIAGNOSTIC_FOLDER", "PROFILER_FOLDER"])
    fun `an explicit runtime folder falls back to the install folder when diag-lib predates NC_DIAGNOSTIC_HOME`(
        variable: String,
    ) {
        val folders = resolveFolders(
            // language=bash
            """
            mkdir -p /app/ncdiag /data/diag
            cp /fixtures/diag-lib-before-home-split.sh /app/diag/diag-lib.sh
            """.trimIndent(),
            mapOf(variable to "/data/diag"),
            probe = "ls -A /data/diag",
        )
        assertAll(
            { assertOneFolder(folders, "/app/diag") },
            {
                assertContains(
                    folders.log,
                    "WARNING: /app/diag/diag-lib.sh does not support a separate runtime folder. Using /app/diag as NC_DIAGNOSTIC_FOLDER instead of /data/diag",
                )
            },
            { assertEquals("", folders.probe, "files in /data/diag") },
        )
    }

    @Test
    fun `the agent folder named by NC_DIAGNOSTIC_FOLDER is the home when the bootstrap script is elsewhere`() {
        val folders = resolveFolders(
            // language=bash
            """
            mkdir /app/ncdiag /opt/scripts
            cp /app/diag/diag-bootstrap.sh /app/diag/diag-lib.sh /opt/scripts/
            mv /app/diag /app/agent
            """.trimIndent(),
            mapOf("NC_DIAGNOSTIC_FOLDER" to "/app/agent"),
            bootstrap = "/opt/scripts/diag-bootstrap.sh",
        )
        assertOneFolder(folders, "/app/agent")
    }

    @ParameterizedTest
    @ValueSource(strings = ["NC_DIAGNOSTIC_FOLDER", "PROFILER_FOLDER"])
    fun `an explicit folder without an agent holds only runtime data`(variable: String) {
        val folders = resolveFolders("mkdir /app/ncdiag", mapOf(variable to "/data/diag"))
        assertAll(
            { assertEquals("/app/diag", folders.home, "NC_DIAGNOSTIC_HOME") },
            { assertEquals("/data/diag", folders.folder, "NC_DIAGNOSTIC_FOLDER") },
            { assertJavaArg(folders, "-javaagent:/app/diag/lib/agent.jar") },
            { assertJavaArg(folders, "-Dprofiler.config=/data/diag/config/_config.xml") },
            { assertJavaArg(folders, "-Dprofiler.dump=/data/diag/localdump") },
        )
    }

    @ParameterizedTest
    @ValueSource(strings = ["NC_DIAGNOSTIC_FOLDER", "PROFILER_FOLDER"])
    fun `an explicit folder with another installed agent selects that agent and keeps its config`(variable: String) {
        val folders = resolveFolders(
            // language=bash
            """
            mkdir /app/ncdiag
            cp -R /app/diag /opt/agent
            touch /opt/agent/config/default/own.xml
            """.trimIndent(),
            mapOf(variable to "/opt/agent"),
            probe = "ls /opt/agent/config/default",
        )
        assertOneFolder(folders, "/opt/agent")
        assertEquals("own.xml", folders.probe, "files in /opt/agent/config/default")
    }

    @Test
    fun `NC_DIAGNOSTIC_HOME names the agent folder when the bootstrap script is elsewhere`() {
        val folders = resolveFolders(
            // language=bash
            """
            mkdir /app/ncdiag /opt/scripts
            cp /app/diag/diag-bootstrap.sh /opt/scripts/
            mv /app/diag /app/agent
            """.trimIndent(),
            mapOf("NC_DIAGNOSTIC_HOME" to "/app/agent"),
            bootstrap = "/opt/scripts/diag-bootstrap.sh",
        )
        assertAll(
            { assertEquals("/app/agent", folders.home, "NC_DIAGNOSTIC_HOME") },
            { assertEquals("/app/ncdiag", folders.folder, "NC_DIAGNOSTIC_FOLDER") },
            { assertJavaArg(folders, "-javaagent:/app/agent/lib/agent.jar") },
        )
    }

    @ParameterizedTest
    @CsvSource(
        "NC_DIAGNOSTIC_MODE, off, /app/ncdiag",
        "NC_DIAGNOSTIC_MODE, prod, /app/ncdiag",
        "NC_DIAGNOSTIC_MODE, dev, /app/ncdiag",
        "NC_DIAGNOSTIC_FOLDER, /app/ncdiag, /app/ncdiag",
        "NC_DIAGNOSTIC_FOLDER, /data, /data",
        "NC_DIAGNOSTIC_FOLDER, /app/diag, /app/diag",
        "PROFILER_FOLDER, /data, /data",
    )
    fun `the bootstrap removes the pod name and settings of the previous run and keeps its dumps`(
        variable: String,
        value: String,
        folder: String,
    ) {
        val folders = resolveFolders(
            // language=bash
            """
            mkdir -p /app/ncdiag $folder/properties $folder/localdump
            echo oldhost_1111 > $folder/pod.name
            echo false > $folder/properties/NC_DIAGNOSTIC_ESC_ENABLED
            touch $folder/localdump/old
            """.trimIndent() + "\n" + stubUpdate(unzipExitCode = 0),
            mapOf(variable to value),
            probe = "cd $folder && ls -d pod.name properties localdump/old 2>/dev/null",
        )
        assertEquals("localdump/old", folders.probe, "files of the previous run in $folder")
    }

    @Test
    fun `diagtools runs from the install folder`() {
        val folders = resolveFolders(
            // language=bash
            """
            mkdir /app/ncdiag
            printf '#!/bin/sh\necho "${'$'}0 ${'$'}1 ${'$'}2" >> /tmp/calls\n' > /app/diag/diagtools
            """.trimIndent(),
            mapOf("CONSUL_ENABLED" to "true"),
            probe = "send_crash_dump >/dev/null; cat /tmp/calls",
        )
        assertAll(
            { assertContains(folders.probe, "/app/diag/diagtools consulCfg /app/ncdiag/properties") },
            { assertContains(folders.probe, "/app/diag/diagtools scan") },
        )
    }

    @Test
    fun `the agent reads the installed config when the copy fails`() {
        // The stub stands for a volume that fills up during the copy
        val folders = resolveFolders(
            // language=bash
            """
            touch /app/diag/config/default/own.xml
            chmod -R a-w /app/diag/config
            mkdir /app/ncdiag
            chown 1001 /app/ncdiag
            printf '#!/bin/sh\n/bin/cp "${'$'}@"\nexit 1\n' > /usr/local/bin/cp
            chmod +x /usr/local/bin/cp
            """.trimIndent(),
            mapOf("NC_DIAGNOSTIC_CUSTOM_CONFIG" to "<profiler-configuration/>"),
            runAsUid = 1001,
            probe = "cd /app/ncdiag && find . -path \"./config*\"",
        )
        assertAll(
            {
                assertFalse(folders.javaArgs.contains("-Dprofiler.config")) {
                    "X_JAVA_ARGS should not name the incomplete copy: ${folders.javaArgs}"
                }
            },
            { assertContains(folders.log, "WARNING: failed to copy /app/diag/config to /app/ncdiag/config.") },
            { assertEquals("", folders.probe, "files of the incomplete copy in /app/ncdiag/config") },
        )
    }

    @Test
    fun `the custom config applies when the image keeps its config folder read-only`() {
        val folders = resolveFolders(
            // language=bash
            """
            chmod -R a-w /app/diag/config
            mkdir /app/ncdiag
            chown 1001 /app/ncdiag
            """.trimIndent(),
            mapOf("NC_DIAGNOSTIC_CUSTOM_CONFIG" to "<profiler-configuration/>"),
            runAsUid = 1001,
            probe = "cd /app/ncdiag/config && find . -type f | sort",
        )
        assertEquals("./_config.xml ./default/custom-config.xml", folders.probe, "files in /app/ncdiag/config")
    }

    @Test
    fun `the agent reads the installed config when a file in the runtime folder blocks the copy`() {
        // The root-owned file stands for a read-only file mounted at the same path
        val folders = resolveFolders(
            // language=bash
            """
            mkdir -p /app/ncdiag/config
            echo '<profiler-configuration/>' > /app/ncdiag/config/_config.xml
            chown 1001 /app/ncdiag
            """.trimIndent(),
            runAsUid = 1001,
        )
        assertFalse(folders.javaArgs.contains("-Dprofiler.config")) {
            "X_JAVA_ARGS should not name the file in /app/ncdiag/config: ${folders.javaArgs}"
        }
    }

    @Test
    fun `a relative link in the installed config is copied as the file it points to`() {
        val folders = resolveFolders(
            // language=bash
            """
            mkdir /app/ncdiag /app/diag/rules
            echo site > /app/diag/rules/site.xml
            ln -s ../../rules/site.xml /app/diag/config/default/site.xml
            """.trimIndent(),
            probe = "cat /app/ncdiag/config/default/site.xml",
        )
        assertEquals("site", folders.probe, "/app/ncdiag/config/default/site.xml")
    }

    @Test
    fun `blank folder variables count as unset`() {
        val folders = resolveFolders(
            "mkdir /app/ncdiag",
            mapOf("NC_DIAGNOSTIC_HOME" to " ", "NC_DIAGNOSTIC_FOLDER" to " ", "PROFILER_FOLDER" to "/data"),
        )
        assertAll(
            { assertEquals("/app/diag", folders.home, "NC_DIAGNOSTIC_HOME") },
            { assertEquals("/data", folders.folder, "NC_DIAGNOSTIC_FOLDER") },
        )
    }

    @Test
    fun `a volume mounted at the config folder receives the copy and the custom config`() {
        val folders = resolveFolders(
            "",
            mapOf("NC_DIAGNOSTIC_CUSTOM_CONFIG" to "<profiler-configuration/>"),
            probe = "cd /app/ncdiag/config && find . -type f | sort",
            tmpFs = "/app/ncdiag/config",
        )
        assertAll(
            { assertEquals("./_config.xml ./default/custom-config.xml", folders.probe, "files in /app/ncdiag/config") },
            { assertJavaArg(folders, "-Dprofiler.config=/app/ncdiag/config/_config.xml") },
        )
    }

    @Test
    fun `a failing custom config write leaves no truncated xml file behind`() {
        val folders = resolveFolders(
            "",
            mapOf("NC_DIAGNOSTIC_CUSTOM_CONFIG" to oversizedCustomConfig),
            probe = "ls -A /app/ncdiag/config/default",
            tmpFs = "/app/ncdiag",
            tmpFsOptions = "rw,size=64k",
        )
        assertAll(
            { assertEquals("", folders.probe, "files in /app/ncdiag/config/default") },
            {
                assertContains(
                    folders.log,
                    "WARNING: failed to write /app/ncdiag/config/default/custom-config.xml. NC_DIAGNOSTIC_CUSTOM_CONFIG is not applied",
                )
            },
            { assertJavaArg(folders, "-Dprofiler.config=/app/ncdiag/config/_config.xml") },
        )
    }

    @Test
    fun `a failing custom config write keeps an earlier custom config file intact`() {
        val folders = resolveFolders(
            "echo '<earlier/>' > /app/diag/config/default/custom-config.xml",
            mapOf("NC_DIAGNOSTIC_CUSTOM_CONFIG" to oversizedCustomConfig),
            probe = "ls -A /app/ncdiag/config/default; cat /app/ncdiag/config/default/custom-config.xml",
            tmpFs = "/app/ncdiag",
            tmpFsOptions = "rw,size=64k",
        )
        assertAll(
            {
                assertEquals(
                    "custom-config.xml <earlier/>",
                    folders.probe,
                    "files and content in /app/ncdiag/config/default",
                )
            },
            {
                assertContains(
                    folders.log,
                    "WARNING: failed to write /app/ncdiag/config/default/custom-config.xml. NC_DIAGNOSTIC_CUSTOM_CONFIG is not applied",
                )
            },
        )
    }

    @Test
    fun `a custom config write warns when the target path is a directory`() {
        val folders = resolveFolders(
            "mkdir -p /app/ncdiag /app/diag/config/default/custom-config.xml",
            mapOf("NC_DIAGNOSTIC_CUSTOM_CONFIG" to "<profiler-configuration/>"),
            probe = "find /app/ncdiag/config/default -mindepth 1 | sort",
        )
        assertAll(
            {
                assertEquals(
                    "/app/ncdiag/config/default/custom-config.xml",
                    folders.probe,
                    "entries in /app/ncdiag/config/default",
                )
            },
            {
                assertContains(
                    folders.log,
                    "WARNING: failed to write /app/ncdiag/config/default/custom-config.xml. NC_DIAGNOSTIC_CUSTOM_CONFIG is not applied",
                )
            },
        )
    }

    @ParameterizedTest
    @CsvSource(
        "NC_DIAGNOSTIC_FOLDER, /app/ncdiag",
        "NC_DIAGNOSTIC_FOLDER, /data",
        "PROFILER_FOLDER, /data",
        "UNRELATED, /app/ncdiag",
    )
    fun `a dev mode update keeps the runtime folder and links diagtools into it`(variable: String, folder: String) {
        // The collector may serve an agent.jar that runs diagtools from NC_DIAGNOSTIC_FOLDER
        val folders = resolveFolders(
            "mkdir /app/ncdiag\n" + stubUpdate(unzipExitCode = 0),
            mapOf("NC_DIAGNOSTIC_MODE" to "dev", variable to folder),
            probe = "readlink $folder/diagtools; cat /app/diag/lib/agent.jar; ls -A /app/diag",
        )
        assertAll(
            { assertEquals("dev", folders.mode, "NC_DIAGNOSTIC_MODE") },
            { assertEquals("/app/diag", folders.home, "NC_DIAGNOSTIC_HOME") },
            { assertEquals(folder, folders.folder, "NC_DIAGNOSTIC_FOLDER") },
            { assertJavaArg(folders, "-Dprofiler.dump=$folder/localdump") },
            {
                assertEquals(
                    "/app/diag/diagtools updated config diag-bootstrap.sh diag-lib.sh diagtools lib",
                    folders.probe,
                    "target of $folder/diagtools, content of agent.jar, files in /app/diag",
                )
            },
        )
    }

    @Test
    fun `settings fetched before a dev mode update stay when the fetch after it fails`() {
        val folders = resolveFolders(
            // language=bash
            """
            mkdir /app/ncdiag
            cat > /app/diag/diagtools << 'SH'
            #!/bin/sh
            [ "${'$'}1" = consulCfg ] && [ ! -e /tmp/fetched ] || exit 0
            touch /tmp/fetched
            mkdir -p "${'$'}2"
            echo false > "${'$'}2/NC_DIAGNOSTIC_ESC_ENABLED"
            touch /app/ncdiag/config/default/00-custom-config.xml
            SH
            """.trimIndent() + "\n" + stubUpdate(unzipExitCode = 0),
            mapOf("NC_DIAGNOSTIC_MODE" to "dev", "CONSUL_ENABLED" to "true"),
            probe = "ls /app/ncdiag/config/default",
        )
        assertAll(
            { assertEquals("dev", folders.mode, "NC_DIAGNOSTIC_MODE") },
            {
                assertFalse(folders.javaArgs.contains("-javaagent")) {
                    "The stored NC_DIAGNOSTIC_ESC_ENABLED=false should disable the agent: ${folders.javaArgs}"
                }
            },
            { assertEquals("00-custom-config.xml", folders.probe, "files in /app/ncdiag/config/default") },
        )
    }

    @Test
    fun `a dev mode update reaches an agent folder given as a relative path`() {
        val folders = resolveFolders(
            "mkdir /app/ncdiag\ncd /app\n" + stubUpdate(unzipExitCode = 0),
            mapOf("NC_DIAGNOSTIC_MODE" to "dev", "NC_DIAGNOSTIC_HOME" to "./diag"),
            probe = "readlink /app/ncdiag/diagtools; cat /app/diag/lib/agent.jar",
        )
        assertEquals(
            "/app/diag/diagtools updated",
            folders.probe,
            "target of /app/ncdiag/diagtools, content of agent.jar",
        )
    }

    @ParameterizedTest
    @ValueSource(strings = ["NC_DIAGNOSTIC_FOLDER", "PROFILER_FOLDER"])
    fun `a relative runtime folder is exported as an absolute path`(variable: String) {
        val folders = resolveFolders(
            "mkdir /app/ncdiag /work\ncd /work",
            mapOf(variable to "./data"),
            probe = """cd /tmp && exported=${'$'}(printenv NC_DIAGNOSTIC_FOLDER) && test -f "${'$'}exported/config/_config.xml" && test -d "${'$'}exported/localdump" && echo "${'$'}exported"""",
        )
        assertAll(
            { assertEquals("/work/data", folders.folder, "NC_DIAGNOSTIC_FOLDER") },
            { assertJavaArg(folders, "-Dprofiler.config=/work/data/config/_config.xml") },
            { assertJavaArg(folders, "-Dprofiler.dump=/work/data/localdump") },
            { assertEquals("/work/data", folders.probe, "exported NC_DIAGNOSTIC_FOLDER after cd") },
        )
    }

    @Test
    fun `a dev mode update starts the agent when the bootstrap script is elsewhere`() {
        val folders = resolveFolders(
            // language=bash
            """
            mkdir /app/ncdiag /opt/scripts
            mv /app/diag/diag-bootstrap.sh /opt/scripts/
            """.trimIndent() + "\n" + stubUpdate(unzipExitCode = 0),
            mapOf("NC_DIAGNOSTIC_MODE" to "dev", "NC_DIAGNOSTIC_HOME" to "/app/diag"),
            bootstrap = "/opt/scripts/diag-bootstrap.sh",
        )
        assertAll(
            { assertEquals("dev", folders.mode, "NC_DIAGNOSTIC_MODE") },
            { assertJavaArg(folders, "-javaagent:/app/diag/lib/agent.jar") },
        )
    }

    @Test
    fun `a dev mode update that fails to unpack leaves the installed agent and runs it in prod mode`() {
        val folders = resolveFolders(
            "mkdir /app/ncdiag\necho installed > /app/diag/lib/agent.jar\n" + stubUpdate(unzipExitCode = 3),
            mapOf("NC_DIAGNOSTIC_MODE" to "dev"),
            probe = "readlink /app/ncdiag/diagtools; cat /app/diag/lib/agent.jar; ls -A /app/diag",
        )
        assertAll(
            { assertEquals("prod", folders.mode, "NC_DIAGNOSTIC_MODE") },
            { assertEquals("/app/ncdiag", folders.folder, "NC_DIAGNOSTIC_FOLDER") },
            { assertJavaArg(folders, "-javaagent:/app/diag/lib/agent.jar") },
            {
                assertEquals(
                    "/app/diag/diagtools installed config diag-bootstrap.sh diag-lib.sh diagtools lib",
                    folders.probe,
                    "target of /app/ncdiag/diagtools, content of agent.jar, files in /app/diag",
                )
            },
            { assertContains(folders.log, "Failed to unpack the ESC agent update") },
            { assertContains(folders.log, "Failed to install the ESC agent update into /app/diag. Agent will run with PROD profile.") },
        )
    }

    @Test
    fun `dev mode runs the installed agent in prod mode when the install folder is not writable`() {
        val folders = resolveFolders(
            "mkdir -m 777 /app/ncdiag\n" + stubUpdate(unzipExitCode = 0),
            mapOf("NC_DIAGNOSTIC_MODE" to "dev"),
            runAsUid = 1000,
        )
        assertAll(
            { assertEquals("prod", folders.mode, "NC_DIAGNOSTIC_MODE") },
            { assertJavaArg(folders, "-javaagent:/app/diag/lib/agent.jar") },
            { assertContains(folders.log, "Failed to update the ESC agent in /app/diag: the folder is not writable.") },
        )
    }

    @Test
    fun `a dev mode update that installs a legacy diag-lib falls back to the install folder`() {
        val folders = resolveFolders(
            "mkdir /app/ncdiag\n" +
                stubUpdate(unzipExitCode = 0, extraUnzip = """cp /fixtures/diag-lib-before-home-split.sh "${'$'}2/diag-lib.sh""""),
            mapOf("NC_DIAGNOSTIC_MODE" to "dev"),
        )
        assertAll(
            { assertEquals("dev", folders.mode, "NC_DIAGNOSTIC_MODE") },
            { assertOneFolder(folders, "/app/diag") },
            {
                assertContains(
                    folders.log,
                    "WARNING: /app/diag/diag-lib.sh does not support a separate runtime folder. Using /app/diag as NC_DIAGNOSTIC_FOLDER instead of /app/ncdiag",
                )
            },
        )
    }

    /**
     * Returns commands that stub a successful download, and an `unzip` that writes `lib/agent.jar` holding `updated`
     * into its target folder and exits with [unzipExitCode].
     */
    private fun stubUpdate(unzipExitCode: Int, extraUnzip: String = ""): String =
        // language=bash
        """
        printf '#!/bin/sh\ntouch /tmp/installer.zip\necho 200\n' > /usr/local/bin/curl
        cat > /usr/local/bin/unzip << 'SH'
        #!/bin/bash
        while [[ "${'$'}1" != -d && "${'$'}1" != -od ]]; do shift; done
        mkdir -p "${'$'}2/lib" && echo updated > "${'$'}2/lib/agent.jar"
        $extraUnzip
        exit $unzipExitCode
        SH
        chmod +x /usr/local/bin/curl /usr/local/bin/unzip
        """.trimIndent()

    private class Folders(
        val home: String,
        val folder: String,
        val mode: String,
        val javaArgs: String,
        val probe: String,
        val log: String,
    )

    private fun assertContains(text: String, expected: String) {
        assertTrue(text.contains(expected)) { "Expected <$expected> in <$text>" }
    }

    private fun assertJavaArg(folders: Folders, arg: String) {
        assertTrue(folders.javaArgs.split(' ').contains(arg)) { "X_JAVA_ARGS lacks $arg: ${folders.javaArgs}" }
    }

    private fun assertOneFolder(folders: Folders, folder: String) {
        assertAll(
            { assertEquals(folder, folders.home, "NC_DIAGNOSTIC_HOME") },
            { assertEquals(folder, folders.folder, "NC_DIAGNOSTIC_FOLDER") },
            { assertJavaArg(folders, "-javaagent:$folder/lib/agent.jar") },
            { assertJavaArg(folders, "-Dprofiler.dump=$folder/localdump") },
            {
                assertFalse(folders.javaArgs.contains("-Dprofiler.config")) {
                    "X_JAVA_ARGS should use the config in $folder: ${folders.javaArgs}"
                }
            },
        )
    }

    /**
     * Sources the bootstrap in a container where `/app/diag` holds the scripts, a `diagtools` stub, an empty
     * `lib/agent.jar` and `config/_config.xml`, after running [setup] as root.
     * [Folders.probe] is the output of [probe], run after the bootstrap, with lines joined by spaces, and
     * [Folders.log] is the diagnostic log in the same form. Docker mounts a tmpfs at [tmpFs].
     */
    private fun resolveFolders(
        setup: String,
        extraEnv: Map<String, String> = emptyMap(),
        bootstrap: String = "/app/diag/diag-bootstrap.sh",
        runAsUid: Int? = null,
        probe: String = "true",
        tmpFs: String? = null,
        tmpFsOptions: String = "rw",
    ): Folders {
        val runAs = if (runAsUid == null) "" else "setpriv --reuid=$runAsUid --regid=$runAsUid --clear-groups "
        val cmd =
            // language=bash
            """
            set -e
            mkdir -p /app/diag/lib /app/diag/config/default
            touch /app/diag/lib/agent.jar
            echo '<profiler-configuration/>' > /app/diag/config/_config.xml
            printf '#!/bin/sh\nexit 0\n' > /app/diag/diagtools
            chmod +x /app/diag/diagtools
            $setup
            ${runAs}bash -c '
              set -e
              . $bootstrap
              echo "===HOME=${'$'}{NC_DIAGNOSTIC_HOME}"
              echo "===FOLDER=${'$'}{NC_DIAGNOSTIC_FOLDER}"
              echo "===MODE=${'$'}{NC_DIAGNOSTIC_MODE}"
              echo "===ARGS=${'$'}{X_JAVA_ARGS}"
              echo "===LOG=${'$'}(echo ${'$'}(cat /tmp/diagnostic/log/*.log))"
              echo "===PROBE=${'$'}(echo ${'$'}($probe))"
            '
            """.trimIndent()
        val logs = bootstrapContainer(cmd, mapOf("DIAGNOSTIC_CENTER_DUMPS_ENABLED" to "false") + extraEnv, tmpFs, tmpFsOptions)
        fun value(name: String) =
            logs.lineSequence().firstOrNull { it.startsWith("===$name=") }?.substringAfter("===$name=")
                ?: throw AssertionError("The bootstrap printed no $name.\n\n$logs")
        return Folders(value("HOME"), value("FOLDER"), value("MODE"), value("ARGS"), value("PROBE"), value("LOG"))
    }

    private class BootstrapResult(val calls: String, val mode: String, val javaArgs: String)

    private fun runBootstrap(extraEnv: Map<String, String>, alreadyUpdated: Boolean = false): BootstrapResult {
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

        val logs = bootstrapContainer(
            cmd,
            mapOf(
                "NC_DIAGNOSTIC_FOLDER" to "/app/diag",
                "CONSUL_ENABLED" to "true",
                "CONSUL_URL" to "http://consul:8500",
                "DIAGNOSTIC_CENTER_DUMPS_ENABLED" to "false",
            ) + extraEnv
        )
        return BootstrapResult(
            calls = section(logs, "CALLS"),
            mode = section(logs, "MODE"),
            javaArgs = section(logs, "ARGS"),
        )
    }

    /** Runs [cmd] with the bootstrap scripts in `/app/diag` and returns the container log. */
    private fun bootstrapContainer(
        cmd: String,
        env: Map<String, String>,
        tmpFs: String? = null,
        tmpFsOptions: String = "rw",
    ): String {
        val bootstrapScript = File("scripts/diag-bootstrap.sh").absoluteFile
        val libScript = File("scripts/diag-lib.sh").absoluteFile
        val oldLibScript = File("src/test/resources/diag-lib-before-home-split.sh").absoluteFile
        require(bootstrapScript.isFile) { "diag-bootstrap script not found at $bootstrapScript" }
        require(libScript.isFile) { "diag-lib script not found at $libScript" }
        require(oldLibScript.isFile) { "older diag-lib script not found at $oldLibScript" }

        return GenericContainer("eclipse-temurin:21-jdk")
            .withLogConsumer(LogToConsolePrinter("[diag-bootstrap-test] "))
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
            .withCopyFileToContainer(
                MountableFile.forHostPath(oldLibScript.absolutePath, 0b110_100_100),
                "/fixtures/diag-lib-before-home-split.sh"
            )
            .withCommand("bash", "-c", cmd)
            .withEnv(env)
            .withTmpFs(if (tmpFs == null) emptyMap() else mapOf(tmpFs to tmpFsOptions))
            .use { container ->
                container.start()
                container.logs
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

    companion object {
        // Larger than the 64 KiB tmpfs so writing fails partway with ENOSPC, and below Linux's 128 KiB env-var limit
        private val oversizedCustomConfig =
            "<profiler-configuration>" + "<!-- padding -->".repeat(5000) + "</profiler-configuration>"
    }
}
