plugins {
    id("build-logic.java-library")
    id("build-logic.kotlin")
    id("build-logic.test-junit5")
    id("build-logic.test-jmockit")
}

val installerZipElements = configurations.dependencyScope("installerZipElements")

// https://github.com/gradle/gradle/pull/16627
private inline fun <reified T : Named> AttributeContainer.attribute(attr: Attribute<T>, value: String) =
    attribute(attr, objects.named<T>(value))

val otelJavaagentElements = configurations.dependencyScope("otelJavaagentElements")

val otelJavaagent = configurations.resolvable("otelJavaagent") {
    extendsFrom(otelJavaagentElements.get())
}

// The last 1.x release of the Java agent, so that the hooks on its relocated SDK run on that line as
// well as on the version bom-testing tracks.
val otelJavaagent1xElements = configurations.dependencyScope("otelJavaagent1xElements")

val otelJavaagent1x = configurations.resolvable("otelJavaagent1x") {
    extendsFrom(otelJavaagent1xElements.get())
}

// OpenTracing releases older than the 0.33.0 that jaeger-core brings in. LegacyOpenTracingTest loads
// each in a class loader of its own, so the scope manager runs under the agent at that release.
val legacyOpenTracing = listOf("0.31.0", "0.32.0").associateWith { version ->
    val name = "openTracing" + version.replace('.', '_')
    val declared = configurations.dependencyScope("${name}Elements")
    dependencies.add(declared.name, "io.opentracing:opentracing-util:$version")
    configurations.resolvable(name) { extendsFrom(declared.get()) }
}

// Brave releases that LegacyBraveTest runs under the agent. The brave plugin leaves the
// CurrentTraceContext.Default of 4.5.0 alone. The injector still adds its method to the class, and the
// method reads a field this release lacks, so the plugin's instrumentation test cannot check it.
// In 4.19.3, start() starts the span without calling start(long). Its Tracing.Builder declares methods
// that take the optional zipkin v1 and reporter v1 types, and reflection on the class loads them.
val legacyBrave = mapOf(
    "4.5.0" to listOf(),
    "4.19.3" to listOf("io.zipkin.java:zipkin:2.8.4", "io.zipkin.reporter:zipkin-reporter:1.1.2"),
).mapValues { (version, optional) ->
    val name = "brave" + version.replace('.', '_')
    val declared = configurations.dependencyScope("${name}Elements")
    dependencies.add(declared.name, "io.zipkin.brave:brave:$version")
    for (dependency in optional) {
        dependencies.add(declared.name, dependency)
    }
    configurations.resolvable(name) { extendsFrom(declared.get()) }
}

val installerZip = configurations.resolvable("installerZip") {
    attributes {
        attribute(Usage.USAGE_ATTRIBUTE, "javaagent")
        attribute(TargetJvmVersion.TARGET_JVM_VERSION_ATTRIBUTE, buildParameters.testJdkVersion)
    }
    extendsFrom(installerZipElements.get())
}

dependencies {
    installerZipElements(projects.installer)
    testCompileOnly(projects.boot)
    // Drives the minimal logback-visibility reproducer: the test reconfigures Logback the way a
    // host application (e.g. Spring Boot) would, then checks whether the agent's plugin logger
    // still reaches that configuration.
    testImplementation("ch.qos.logback:logback-classic")
    // Runs under the agent, so the opentelemetry plugin instruments it as it would in an application
    testImplementation("io.opentelemetry:opentelemetry-sdk-trace")
    testImplementation("io.jaegertracing:jaeger-core")
    testImplementation("io.zipkin.brave:brave")
    // ServletTraceHeadersTest builds a request from the interface at run time
    testRuntimeOnly("jakarta.servlet:jakarta.servlet-api")
    otelJavaagentElements(platform(projects.bomTesting))
    otelJavaagentElements("io.opentelemetry.javaagent:opentelemetry-javaagent")
    otelJavaagent1xElements("io.opentelemetry.javaagent:opentelemetry-javaagent:1.33.6")
}

val profilerHome = layout.buildDirectory.dir("profiler-home")

val extractInstaller by tasks.registering(Sync::class) {
    into(profilerHome)
    from(installerZip.get().elements.map { zips -> zips.map { zipTree(it) } })
}

// The tests that need the OpenTelemetry Java agent beside the profiler. They run in a task of their
// own, because the agent changes what every other test in the JVM sees.
val otelJavaagentTag = "otel-javaagent"

fun Test.attachProfiler(dumpDirName: String) {
    dependsOn(extractInstaller)
    // The tests run the agent from here, so a change to the agent has to run them again
    inputs.dir(profilerHome).withPropertyName("profilerHome")
    systemProperty("com.netcracker.profiler.agent.LocalBuffer.SIZE", "16")
    // Execute tests with profiler
    val dumpHome = layout.buildDirectory.dir(dumpDirName)
    jvmArgumentProviders.add(
        CommandLineArgumentProvider {
            listOf(
                "-javaagent:${profilerHome.get().asFile.absolutePath}/lib/qubership-profiler-agent.jar",
                "-Dprofiler.dump.home=${dumpHome.get().asFile.absolutePath}",
            )
        }
    )
}

tasks.test {
    attachProfiler("dump")
    for ((version, classpath) in legacyOpenTracing) {
        inputs.files(classpath).withPropertyName("openTracing$version").withNormalizer(ClasspathNormalizer::class)
        jvmArgumentProviders.add(
            CommandLineArgumentProvider { listOf("-Dopentracing.$version.classpath=${classpath.get().asPath}") }
        )
    }
    for ((version, classpath) in legacyBrave) {
        inputs.files(classpath).withPropertyName("brave$version").withNormalizer(ClasspathNormalizer::class)
        jvmArgumentProviders.add(
            CommandLineArgumentProvider { listOf("-Dbrave.$version.classpath=${classpath.get().asPath}") }
        )
    }
    useJUnitPlatform {
        excludeTags(otelJavaagentTag)
    }
}

fun Test.attachOtelJavaagent(javaagent: Configuration) {
    group = LifecycleBasePlugin.VERIFICATION_GROUP
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform {
        // build-logic has already added the caller's includeTestTags filter. Adding this tag beside
        // it would run the caller's tests with both agents too, so the two are intersected.
        val callerTags = includeTags.toList()
        includeTags = setOf(
            if (callerTags.isEmpty()) otelJavaagentTag else "(${callerTags.joinToString(" | ")}) & $otelJavaagentTag"
        )
    }
    inputs.files(javaagent).withPropertyName("otelJavaagent").withNormalizer(ClasspathNormalizer::class)
    jvmArgumentProviders.add(
        CommandLineArgumentProvider {
            listOf(
                "-javaagent:${javaagent.files.single { it.name.startsWith("opentelemetry-javaagent-") }.absolutePath}",
                // Nothing listens for telemetry in a test run
                "-Dotel.traces.exporter=none",
                "-Dotel.metrics.exporter=none",
                "-Dotel.logs.exporter=none",
            )
        }
    )
}

val otelJavaagentTest by tasks.registering(Test::class) {
    description = "Runs the tests that need the profiler and the OpenTelemetry Java agent attached together"
    // The profiler goes first: it has to register its transformer before the OpenTelemetry agent
    // loads the context classes the opentelemetry plugin instruments.
    attachProfiler("dump-otel-javaagent")
    attachOtelJavaagent(otelJavaagent.get())
}

val otelJavaagent1xTest by tasks.registering(Test::class) {
    description = "Runs the tests that need the profiler and the OpenTelemetry Java agent 1.33.6 attached together"
    attachProfiler("dump-otel-javaagent-1x")
    attachOtelJavaagent(otelJavaagent1x.get())
}

tasks.check {
    dependsOn(otelJavaagentTest, otelJavaagent1xTest)
}
