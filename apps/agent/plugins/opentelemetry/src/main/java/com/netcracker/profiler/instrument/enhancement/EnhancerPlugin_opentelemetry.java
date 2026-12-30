package com.netcracker.profiler.instrument.enhancement;

public class EnhancerPlugin_opentelemetry extends EnhancerPlugin {
    /**
     * An entry that only the jar of the OpenTelemetry Java agent, or a distribution built on it,
     * contains: the API relocated to the package the agent's SDK classes are compiled against.
     */
    private static final String RELOCATED_API_ENTRY =
            "io/opentelemetry/javaagent/shaded/io/opentelemetry/api/trace/SpanContext.class";

    /**
     * Leaves the SDK that the OpenTelemetry Java agent carries to the {@code opentelemetry_javaagent}
     * plugin.
     *
     * <p>The agent keeps the SDK classes under their own names and compiles them against a
     * relocated API, so the hooks here, which are compiled against the API as published, would
     * fail to link on every span. The SDK is told apart by the relocated API in its jar, not by the
     * agent's {@code Premain-Class}, which a vendor distribution renames. A jar that cannot be read
     * gets no hook from either plugin.</p>
     */
    @Override
    public boolean accept(ClassInfo info) {
        if (!info.getClassName().startsWith("io/opentelemetry/sdk/")) {
            return true;
        }
        return Boolean.FALSE.equals(info.hasJarEntry(RELOCATED_API_ENTRY));
    }
}
