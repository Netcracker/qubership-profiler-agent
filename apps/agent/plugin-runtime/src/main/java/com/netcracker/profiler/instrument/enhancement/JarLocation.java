package com.netcracker.profiler.instrument.enhancement;

import java.io.File;
import java.io.UnsupportedEncodingException;
import java.net.URLDecoder;

/**
 * The file on disk that a name returned by {@code TypeUtils.getFullJarName} points to, and the entry in it when the
 * name is that of a jar nested in another jar.
 */
final class JarLocation {
    /** The plain jar, the class directory, or the outer jar of a nested one. */
    final File file;
    /** The entry of the nested jar in {@link #file}, or null when the name is not that of a nested jar. */
    final String nestedJar;

    private JarLocation(File file, String nestedJar) {
        this.file = file;
        this.nestedJar = nestedJar;
    }

    /**
     * Finds the file that {@code fullJarName} points to, or returns null when there is none.
     *
     * <p>The Spring Boot loader before 3.2 names a nested jar {@code outer.jar!/BOOT-INF/lib/x.jar}, and the loader
     * since 3.2 names it {@code outer.jar/!BOOT-INF/lib/x.jar}. A directory name can also start or end with
     * {@code !}, so a name that exists as a whole is not that of a nested jar, and otherwise the outer jar ends at the
     * last separator that has a regular file before it.
     *
     * <p>The path on disk may be percent-encoded, as {@link #existingFile} describes. The loader never encodes the
     * entry, so the entry is kept as written.
     */
    static JarLocation of(String fullJarName) {
        File file = existingFile(fullJarName, true);
        if (file != null) {
            return new JarLocation(file, null);
        }
        for (int i = fullJarName.length() - 2; i > 0; i--) {
            if (fullJarName.startsWith("!/", i) || fullJarName.startsWith("/!", i)) {
                File outerJar = existingFile(fullJarName.substring(0, i), false);
                if (outerJar != null) {
                    return new JarLocation(outerJar, fullJarName.substring(i + 2));
                }
            }
        }
        return null;
    }

    /**
     * Returns the file at {@code path}, or null when there is none. The jar name keeps the
     * percent escapes of the URL it comes from, such as {@code %20} for a space, so the decoded
     * path is tried first. The path as written is tried next, because the Spring Boot 3.2.0 loader
     * and some other class loaders do not encode it. A directory counts only when
     * {@code allowDirectory} is true.
     */
    private static File existingFile(String path, boolean allowDirectory) {
        if (path.indexOf('%') != -1) {
            try {
                // URLDecoder also turns "+" into a space, which a path does not mean
                File decoded = new File(URLDecoder.decode(path.replace("+", "%2B"), "UTF-8"));
                if (decoded.isFile() || allowDirectory && decoded.exists()) {
                    return decoded;
                }
            } catch (UnsupportedEncodingException | IllegalArgumentException e) {
                // The path is not percent-encoded
            }
        }
        File file = new File(path);
        return file.isFile() || allowDirectory && file.exists() ? file : null;
    }
}
