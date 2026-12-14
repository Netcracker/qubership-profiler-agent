plugins {
    id("build-logic.profiler-published-plugin")
    id("build-logic.test-junit5")
    id("build-logic.kotlin")
}

dependencies {
    injectorImplementation("io.opentracing:opentracing-api:0.33.0")
}

// 1.0.0 is the first 1.x release, and bom-testing tracks the latest. jaeger-core brings in
// opentracing-util 0.33.0, which holds the scope manager the plugin instruments. opentracing-util
// 0.32.0 is the one release whose manager has both activate overloads. OpenTracing ended with 0.33.0,
// so there is no later release to track.
instrumentationTestLibraries(
    "io.jaegertracing:jaeger-core" to versions("1.0.0"),
    "io.opentracing:opentracing-util" to versions("0.32.0", trackLatest = false),
)
