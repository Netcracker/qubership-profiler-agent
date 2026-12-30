package com.netcracker.profiler.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.HashMap;
import java.util.Map;

public class DiagtoolsCommandTest {
    @ParameterizedTest
    @CsvSource({
            "heap, /app/diag/diagtools heap",
            "td, /app/diag/diagtools dump",
            "top, /app/diag/diagtools dump",
    })
    public void collectorCommandRunsDiagtoolsFromInstallFolder(String command, String expected) {
        assertEquals(expected, DefaultCollectorClient.diagtoolsCommand(env("/app/diag", "/app/ncdiag"), command));
    }

    @ParameterizedTest(name = "NC_DIAGNOSTIC_HOME=[{0}]")
    @CsvSource(value = {"null", "''", "' '"}, nullValues = "null")
    public void runtimeFolderIsUsedWithoutInstallFolder(String home) {
        // An older diag-bootstrap.sh exports only NC_DIAGNOSTIC_FOLDER
        assertEquals("/app/diag/diagtools heap",
                DefaultCollectorClient.diagtoolsCommand(env(home, "/app/diag"), "heap"));
    }

    @ParameterizedTest(name = "NC_DIAGNOSTIC_FOLDER=[{0}]")
    @CsvSource(value = {"null", "''", "' '"}, nullValues = "null")
    public void noCommandWhenBothFoldersAreBlank(String folder) {
        assertNull(DefaultCollectorClient.diagtoolsCommand(env("", folder), "heap"));
    }

    @Test
    public void noCommandForUnknownCollectorCommand() {
        assertNull(DefaultCollectorClient.diagtoolsCommand(env("/app/diag", "/app/ncdiag"), "reboot"));
    }

    private static Map<String, String> env(String home, String folder) {
        Map<String, String> env = new HashMap<>();
        if (home != null) {
            env.put("NC_DIAGNOSTIC_HOME", home);
        }
        if (folder != null) {
            env.put("NC_DIAGNOSTIC_FOLDER", folder);
        }
        return env;
    }
}
