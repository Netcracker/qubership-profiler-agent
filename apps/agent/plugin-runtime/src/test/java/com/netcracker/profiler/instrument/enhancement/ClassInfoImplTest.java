package com.netcracker.profiler.instrument.enhancement;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URL;
import java.net.URLConnection;
import java.net.URLStreamHandler;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.CodeSource;
import java.security.ProtectionDomain;
import java.security.cert.Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import java.util.stream.Stream;

/**
 * Each case gives the class the code source URL its class loader reports: {@code jar:nested:…/!…!/} for the Spring
 * Boot loader since 3.2, {@code jar:file:…!/…!/} for the loader before 3.2, and {@code file:…} for a plain jar.
 */
class ClassInfoImplTest {
    private static final String[] DIRECTORIES = {"app", "my app", "app!", "!app", "a%b", "a%20b", "a+b"};

    @TempDir
    Path tempDir;

    /** How a Spring Boot loader writes the code source of a class in a nested jar. */
    enum Loader {
        BEFORE_3_2 {
            @Override
            String url(Path outerJar, String entry) {
                return "file:" + outerJar.toUri().getRawPath() + "!/" + entry + "!/";
            }
        },
        V3_2_0 {
            @Override
            String url(Path outerJar, String entry) {
                return "nested:" + outerJar.toUri().getPath() + "/!" + entry + "!/";
            }
        },
        SINCE_3_2_1 {
            @Override
            String url(Path outerJar, String entry) {
                return "nested:" + outerJar.toUri().getRawPath().replace("!", "%21") + "/!" + entry + "!/";
            }
        };

        abstract String url(Path outerJar, String entry);
    }

    @Test
    void aJarNestedInABoot32FatJarReportsItsOwnManifest() throws IOException {
        Path fatJar = fatJarWithLib(tempDir, "BOOT-INF/lib/postgresql.jar", jarBytes("42.7.14"));

        assertEquals("42.7.14", implementationVersion(jarUrl("nested:" + fatJar.toUri().getPath() + "/!BOOT-INF/lib/postgresql.jar!/")));
    }

    @Test
    void aJarNestedInALegacyFatJarReportsItsOwnManifest() throws IOException {
        Path fatJar = fatJarWithLib(tempDir, "BOOT-INF/lib/postgresql.jar", jarBytes("42.7.14"));

        assertEquals("42.7.14", implementationVersion(jarUrl("file:" + fatJar.toUri().getPath() + "!/BOOT-INF/lib/postgresql.jar!/")));
    }

    @Test
    void aMissingNestedJarReportsUnknown() throws IOException {
        Path fatJar = fatJarWithLib(tempDir, "BOOT-INF/lib/postgresql.jar", jarBytes("42.7.14"));

        assertEquals("unknown", implementationVersion(jarUrl("nested:" + fatJar.toUri().getPath() + "/!BOOT-INF/lib/absent.jar!/")));
    }

    @Test
    void aNestedJarWithoutAManifestIsReadAndHasNone() throws IOException {
        Path fatJar = fatJarWithLib(tempDir, "BOOT-INF/lib/no-manifest.jar", jarBytes(null));

        // A jar that cannot be opened throws instead
        assertNull(ClassInfoImpl.readManifest(fatJar + "/!BOOT-INF/lib/no-manifest.jar"));
    }

    static List<Arguments> nestedJars() {
        List<Arguments> cases = new ArrayList<>();
        for (Loader loader : Loader.values()) {
            for (String directory : DIRECTORIES) {
                for (String lib : new String[]{"x.jar", "a b.jar", "a%20b.jar"}) {
                    cases.add(Arguments.of(loader, directory, lib));
                }
            }
        }
        return cases;
    }

    /** The loaders differ in the separator and in whether they encode the outer path; none of them encodes the entry. */
    @ParameterizedTest
    @MethodSource("nestedJars")
    void aNestedJarReportsItsOwnManifestWhateverTheOuterDirectoryIsNamed(Loader loader, String directory, String lib) throws IOException {
        String entry = "BOOT-INF/lib/" + lib;
        Path fatJar = fatJarWithLib(Files.createDirectories(tempDir.resolve(directory)), entry, jarBytes("42.7.14"));

        assertEquals("42.7.14", implementationVersion(jarUrl(loader.url(fatJar, entry))));
    }

    /** A file or directory next to the application whose name the jar name can also be read as. */
    static List<Arguments> neighbors() {
        return Arrays.asList(
                Arguments.of("app!", "app", true),
                Arguments.of("my app", "my%20app/app.jar", true),
                Arguments.of("my app", "my%20app/app.jar", false));
    }

    @ParameterizedTest
    @MethodSource("neighbors")
    void aNeighborDoesNotReplaceTheOuterJar(String directory, String neighbor, boolean neighborIsFile) throws IOException {
        createNeighbor(neighbor, neighborIsFile);
        String entry = "BOOT-INF/lib/postgresql.jar";
        Path fatJar = fatJarWithLib(Files.createDirectories(tempDir.resolve(directory)), entry, jarBytes("42.7.14"));

        assertAll(Stream.of(Loader.BEFORE_3_2, Loader.SINCE_3_2_1).map(loader -> () ->
                assertEquals("42.7.14", implementationVersion(jarUrl(loader.url(fatJar, entry))), loader.name())));
    }

    @Test
    void aDirectoryAtTheDecodedPathDoesNotReplaceAnUnencodedOuterJar() throws IOException {
        createNeighbor("my app/app.jar", false);
        String entry = "BOOT-INF/lib/postgresql.jar";
        Path fatJar = fatJarWithLib(Files.createDirectories(tempDir.resolve("my%20app")), entry, jarBytes("42.7.14"));

        assertEquals("42.7.14", implementationVersion(jarUrl(Loader.V3_2_0.url(fatJar, entry))));
    }

    @ParameterizedTest
    @MethodSource("neighbors")
    void aNeighborDoesNotReplaceAPlainJar(String directory, String neighbor, boolean neighborIsFile) throws IOException {
        createNeighbor(neighbor, neighborIsFile);
        Path plainJar = Files.createDirectories(tempDir.resolve(directory)).resolve("app.jar");
        Files.write(plainJar, jarBytes("42.7.14"));

        assertEquals("42.7.14", implementationVersion(plainJar.toUri().toURL()));
    }

    private void createNeighbor(String name, boolean isFile) throws IOException {
        Path path = tempDir.resolve(name);
        if (isFile) {
            Files.createDirectories(path.getParent());
            Files.write(path, jarBytes("0.0.1-neighbor"));
        } else {
            Files.createDirectories(path);
        }
    }

    static List<String> directories() {
        return Arrays.asList(DIRECTORIES);
    }

    @ParameterizedTest
    @MethodSource("directories")
    void aPlainJarReportsItsOwnManifestWhateverItsDirectoryIsNamed(String directory) throws IOException {
        Path plainJar = Files.createDirectories(tempDir.resolve(directory)).resolve("postgresql.jar");
        Files.write(plainJar, jarBytes("42.7.14"));

        assertEquals("42.7.14", implementationVersion(plainJar.toUri().toURL()));
    }

    private static String implementationVersion(URL codeSourceLocation) {
        ClassInfoImpl info = new ClassInfoImpl();
        info.setProtectionDomain(
                new ProtectionDomain(new CodeSource(codeSourceLocation, (Certificate[]) null), null));
        return info.getJarAttribute("Implementation-Version");
    }

    /**
     * Builds a {@code jar:} URL without the JDK handler, which refuses the {@code nested:} protocol that only the
     * Spring Boot loader registers.
     */
    private static URL jarUrl(String file) throws IOException {
        return new URL("jar", "", -1, file, new URLStreamHandler() {
            @Override
            protected URLConnection openConnection(URL u) {
                throw new UnsupportedOperationException(u.toString());
            }
        });
    }

    /**
     * Builds {@code app.jar} in {@code dir}, with {@code lib} at {@code libEntry}. The manifest of the fat jar itself
     * says {@code 1.0.0-app}, so a reader that returns the outer manifest fails the assertion.
     */
    private static Path fatJarWithLib(Path dir, String libEntry, byte[] lib) throws IOException {
        Path fatJar = dir.resolve("app.jar");
        try (OutputStream out = Files.newOutputStream(fatJar);
             JarOutputStream jar = new JarOutputStream(out, manifest("1.0.0-app"))) {
            jar.putNextEntry(new JarEntry(libEntry));
            jar.write(lib);
            jar.closeEntry();
        }
        return fatJar;
    }

    /** Builds a jar with one class entry, and with no manifest when {@code implementationVersion} is null. */
    private static byte[] jarBytes(String implementationVersion) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (JarOutputStream jar = implementationVersion == null
                ? new JarOutputStream(bytes)
                : new JarOutputStream(bytes, manifest(implementationVersion))) {
            jar.putNextEntry(new JarEntry("org/postgresql/Driver.class"));
            jar.closeEntry();
        }
        return bytes.toByteArray();
    }

    private static Manifest manifest(String implementationVersion) {
        Manifest manifest = new Manifest();
        manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
        manifest.getMainAttributes().put(Attributes.Name.IMPLEMENTATION_VERSION, implementationVersion);
        return manifest;
    }
}
