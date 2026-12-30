package com.netcracker.profiler.instrument.enhancement;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.jar.Attributes;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.Manifest;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

public class ClassInfoImpl extends ClassInfo {
    private static final Logger log = LoggerFactory.getLogger(ClassInfoImpl.class);
    private Manifest jarManifest;

    @Override
    public String getJarAttribute(String name) {
        Manifest manifest = getJarManifest();
        if(manifest == null) {
            return "unknown";
        }
        return jarManifest.getMainAttributes().getValue(name);
    }

    @Override
    public String getJarSubAttribute(String entryName, String attrName) {
        Manifest manifest = getJarManifest();
        if(manifest == null) return "unknown";

        Attributes attr = manifest.getAttributes(entryName);
        if(attr == null) return "unknown";

        return attr.getValue(attrName);
    }

    private Manifest getJarManifest() {
        if(jarManifest != null) {
            return jarManifest;
        }

        String fullJarName = getJarName();

        if (fullJarName == null) {
            log.info("Unable to get attribute for class {} since jar name is not known for protection domain {}", getClassName(), getProtectionDomain());
            return null;
        }

        try {
            jarManifest = readManifest(fullJarName);
        } catch (IOException e) {
            //do not spam exceptions in logs with this one
            log.warn("Unable to open jar file {}", fullJarName);
            log.debug("Unable to open jar file", e);
        }

        return jarManifest;
    }

    /**
     * Reads the manifest of a jar named the way {@code TypeUtils.getFullJarName} names it, or returns {@code null}
     * when the jar has no manifest. {@link JarLocation#of} describes how a jar nested in another one is found.
     *
     * @throws IOException if there is no such jar on disk or in the outer jar, or if it cannot be read
     */
    static Manifest readManifest(String fullJarName) throws IOException {
        JarLocation location = JarLocation.of(fullJarName);
        if (location == null) {
            throw new FileNotFoundException(fullJarName);
        }
        try (JarFile jarFile = new JarFile(location.file)) {
            if (location.nestedJar == null) {
                return jarFile.getManifest();
            }
            JarEntry nestedJar = jarFile.getJarEntry(location.nestedJar);
            if (nestedJar == null) {
                throw new FileNotFoundException(location.nestedJar + " is not found in " + location.file);
            }
            try (ZipInputStream nestedJarStream = new ZipInputStream(jarFile.getInputStream(nestedJar))) {
                for (ZipEntry entry; (entry = nestedJarStream.getNextEntry()) != null; ) {
                    if (JarFile.MANIFEST_NAME.equalsIgnoreCase(entry.getName())) {
                        return new Manifest(nestedJarStream);
                    }
                }
            }
        }
        return null;
    }
}
