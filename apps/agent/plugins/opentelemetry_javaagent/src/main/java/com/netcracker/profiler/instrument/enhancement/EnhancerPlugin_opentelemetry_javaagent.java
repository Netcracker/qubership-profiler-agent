package com.netcracker.profiler.instrument.enhancement;

public class EnhancerPlugin_opentelemetry_javaagent extends EnhancerPlugin {
    /** The relocated API that the SDK inside the Java agent is compiled against. */
    private static final String RELOCATED_API_ENTRY =
            "io/opentelemetry/javaagent/shaded/io/opentelemetry/api/trace/SpanContext.class";

    /**
     * Accepts only the SDK that the OpenTelemetry Java agent carries, or a vendor distribution built
     * on it. The SDK an application brings itself has the same class names and belongs to the
     * {@code opentelemetry} plugin. The two are told apart by the relocated API in the jar, which
     * every distribution keeps, while its {@code Premain-Class} may differ.
     */
    @Override
    public boolean accept(ClassInfo info) {
        return Boolean.TRUE.equals(info.hasJarEntry(RELOCATED_API_ENTRY));
    }
}
