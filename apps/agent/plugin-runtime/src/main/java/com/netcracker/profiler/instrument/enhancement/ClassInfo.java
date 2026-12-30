package com.netcracker.profiler.instrument.enhancement;

import com.netcracker.profiler.instrument.TypeUtils;

import java.io.File;
import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.URLDecoder;
import java.security.ProtectionDomain;
import java.util.HashMap;
import java.util.Map;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;

public abstract class ClassInfo {
    private String className;
    private String jarName;
    private ProtectionDomain protectionDomain;
    private boolean jarNameSet;
    /** The answers {@link #hasJarEntry} gave, null ones included, by entry name. */
    private Map<String, Boolean> jarEntries;

    public abstract String getJarAttribute(String name);

    public abstract String getJarSubAttribute(String entryName, String attrName);

    /**
     * Tells whether the jar or the class directory the class comes from contains an entry.
     *
     * <p>The answer is kept for the rest of the transformation. Several steps of it ask the same
     * question, such as choosing the rules for a class and injecting the hooks those rules call,
     * and they have to agree even when the jar changes or stops being readable in between.</p>
     *
     * @param entryName the entry path inside the jar, such as {@code com/example/Foo.class}
     * @return {@code TRUE} or {@code FALSE}, or null when the location is not known or cannot be read
     */
    public Boolean hasJarEntry(String entryName) {
        if (jarEntries == null) {
            jarEntries = new HashMap<String, Boolean>();
        } else if (jarEntries.containsKey(entryName)) {
            return jarEntries.get(entryName);
        }
        Boolean result = readJarEntry(entryName);
        jarEntries.put(entryName, result);
        return result;
    }

    private Boolean readJarEntry(String entryName) {
        String fullJarName = getJarName();
        if (fullJarName == null) {
            return null;
        }
        int jarSeparatorIdx = fullJarName.indexOf("!/");
        if (jarSeparatorIdx == -1) {
            jarSeparatorIdx = fullJarName.indexOf("/!");
        }
        String outerName = jarSeparatorIdx == -1 ? fullJarName : fullJarName.substring(0, jarSeparatorIdx);
        File outer = existingFile(outerName);
        if (outer == null) {
            return null;
        }
        if (outer.isDirectory()) {
            // An exploded jar, or the class output of a build
            return jarSeparatorIdx == -1 ? new File(outer, entryName).isFile() : null;
        }
        try {
            if (jarSeparatorIdx == -1) {
                try (JarFile jarFile = new JarFile(outer)) {
                    return jarFile.getEntry(entryName) != null;
                }
            }
            // A jar nested in another one, as in a Spring Boot fat jar
            try (JarFile outerJar = new JarFile(outer)) {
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

    /**
     * Returns the file at {@code path}, or null when there is none. The jar name keeps the
     * percent escapes of the URL it comes from, such as {@code %20} for a space, so the decoded
     * path is tried as well.
     */
    private static File existingFile(String path) {
        File file = new File(path);
        if (file.exists()) {
            return file;
        }
        if (path.indexOf('%') == -1) {
            return null;
        }
        try {
            // URLDecoder also turns "+" into a space, which a path does not mean
            file = new File(URLDecoder.decode(path.replace("+", "%2B"), "UTF-8"));
        } catch (UnsupportedEncodingException | IllegalArgumentException e) {
            return null;
        }
        return file.exists() ? file : null;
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
