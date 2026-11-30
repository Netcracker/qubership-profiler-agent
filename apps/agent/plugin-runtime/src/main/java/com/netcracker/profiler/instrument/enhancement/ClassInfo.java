package com.netcracker.profiler.instrument.enhancement;

import com.netcracker.profiler.instrument.TypeUtils;

import java.io.IOException;
import java.security.ProtectionDomain;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

public abstract class ClassInfo {
    private String className;
    private String jarName;
    private ProtectionDomain protectionDomain;
    private boolean jarNameSet;

    public abstract String getJarAttribute(String name);

    public abstract String getJarSubAttribute(String entryName, String attrName);

    /**
     * Tells whether the jar the class comes from contains an entry.
     *
     * @param entryName the entry path inside the jar, such as {@code com/example/Foo.class}
     * @return {@code TRUE} or {@code FALSE}, or null when the jar is not known or cannot be read
     */
    public Boolean hasJarEntry(String entryName) {
        String fullJarName = getJarName();
        if (fullJarName == null) {
            return null;
        }
        int jarSeparatorIdx = fullJarName.indexOf("!/");
        if (jarSeparatorIdx == -1) {
            jarSeparatorIdx = fullJarName.indexOf("/!");
        }
        try {
            if (jarSeparatorIdx == -1) {
                try (JarFile jarFile = new JarFile(fullJarName)) {
                    return jarFile.getEntry(entryName) != null;
                }
            }
            // A jar nested in another one, as in a Spring Boot fat jar
            try (JarFile outerJar = new JarFile(fullJarName.substring(0, jarSeparatorIdx))) {
                JarEntry nestedJar = outerJar.getJarEntry(fullJarName.substring(jarSeparatorIdx + 2));
                if (nestedJar == null) {
                    return null;
                }
                try (ZipInputStream entries = new ZipInputStream(outerJar.getInputStream(nestedJar))) {
                    for (ZipEntry entry; (entry = entries.getNextEntry()) != null; ) {
                        if (entryName.equals(entry.getName())) {
                            return true;
                        }
                    }
                }
                return false;
            }
        } catch (IOException e) {
            return null;
        }
    }

    public String getClassName() {
        return className;
    }

    public void setClassName(String className) {
        this.className = className;
    }

    public String getJarName() {
        if (jarNameSet) {
            return jarName;
        }
        jarNameSet = true;
        String fullJarName = TypeUtils.getFullJarName(getProtectionDomain());
        setJarName(fullJarName);
        return jarName;
    }

    public void setJarName(String jarName) {
        this.jarName = jarName;
    }

    public ProtectionDomain getProtectionDomain() {
        return protectionDomain;
    }

    public void setProtectionDomain(ProtectionDomain protectionDomain) {
        this.protectionDomain = protectionDomain;
    }
}
