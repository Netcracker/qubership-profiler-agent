package com.netcracker.profiler.instrument.enhancement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.MalformedURLException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.CodeSource;
import java.security.ProtectionDomain;
import java.security.cert.Certificate;
import java.util.jar.JarOutputStream;
import java.util.zip.ZipEntry;

/**
 * The location of a class comes from the URL of its code source, so a space in the path arrives as
 * {@code %20}. The OpenTelemetry plugins tell the Java agent's SDK from an application's SDK by an
 * entry next to the class, and both layouts below have to answer.
 */
class ClassInfoHasJarEntryTest {
    private static final String ENTRY = "io/opentelemetry/javaagent/shaded/io/opentelemetry/api/trace/SpanContext.class";

    @TempDir
    Path tempDir;

    private static ClassInfo classFrom(File location) throws MalformedURLException {
        ClassInfo info = new ClassInfo() {
            @Override
            public String getJarAttribute(String name) {
                return null;
            }

            @Override
            public String getJarSubAttribute(String entryName, String attrName) {
                return null;
            }
        };
        info.setClassName("io/opentelemetry/sdk/trace/SdkSpan");
        info.setProtectionDomain(new ProtectionDomain(new CodeSource(location.toURI().toURL(), (Certificate[]) null), null));
        return info;
    }

    private File jarWith(String entryName) throws IOException {
        Path dir = Files.createDirectories(tempDir.resolve("dir with spaces"));
        File jar = dir.resolve("sdk.jar").toFile();
        try (OutputStream out = new FileOutputStream(jar); JarOutputStream jarOut = new JarOutputStream(out)) {
            jarOut.putNextEntry(new ZipEntry(entryName));
            jarOut.closeEntry();
        }
        return jar;
    }

    @Test
    void aJarInAPathWithSpacesIsRead() throws IOException {
        File jar = jarWith(ENTRY);
        assertEquals(Boolean.TRUE, classFrom(jar).hasJarEntry(ENTRY));
        assertEquals(Boolean.FALSE, classFrom(jar).hasJarEntry("io/example/Missing.class"));
    }

    @Test
    void aJarNestedInAFatJarUnderADirectoryThatStartsWithAnExclamationMarkIsRead() throws IOException {
        File fatJar = Files.createDirectories(tempDir.resolve("!app")).resolve("app.jar").toFile();
        try (OutputStream out = new FileOutputStream(fatJar); JarOutputStream jarOut = new JarOutputStream(out)) {
            jarOut.putNextEntry(new ZipEntry("BOOT-INF/lib/sdk.jar"));
            jarOut.write(Files.readAllBytes(jarWith(ENTRY).toPath()));
            jarOut.closeEntry();
        }
        ClassInfo info = classFrom(new File(fatJar, "!BOOT-INF/lib/sdk.jar"));
        assertEquals(Boolean.TRUE, info.hasJarEntry(ENTRY));
        assertEquals(Boolean.FALSE, info.hasJarEntry("io/example/Missing.class"));
    }

    @Test
    void aClassDirectoryIsRead() throws IOException {
        Path classes = Files.createDirectories(tempDir.resolve("exploded sdk"));
        Path entry = classes.resolve(ENTRY);
        Files.createDirectories(entry.getParent());
        Files.createFile(entry);
        assertEquals(Boolean.TRUE, classFrom(classes.toFile()).hasJarEntry(ENTRY));
        assertEquals(Boolean.FALSE, classFrom(classes.toFile()).hasJarEntry("io/example/Missing.class"));
    }

    @Test
    void aMissingLocationIsUnknown() throws IOException {
        assertNull(classFrom(tempDir.resolve("missing.jar").toFile()).hasJarEntry(ENTRY));
    }

    /**
     * Choosing the rules and injecting their hooks both ask, and a rule must not call a hook that
     * was left out.
     */
    @Test
    void theAnswerStaysTheSameWhenTheJarGoesAway() throws IOException {
        File jar = jarWith(ENTRY);
        ClassInfo info = classFrom(jar);
        assertEquals(Boolean.TRUE, info.hasJarEntry(ENTRY));
        Files.delete(jar.toPath());
        assertEquals(Boolean.TRUE, info.hasJarEntry(ENTRY));
        assertNull(classFrom(jar).hasJarEntry(ENTRY), "a new transformation reads the location again");
    }
}
