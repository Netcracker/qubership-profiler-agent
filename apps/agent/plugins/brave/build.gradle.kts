plugins {
    id("build-logic.profiler-published-plugin")
    id("build-logic.test-junit5")
    id("build-logic.kotlin")
}

dependencies {
    injectorImplementation("io.opentracing:opentracing-api:0.33.0")
    injectorImplementation("io.zipkin.brave:brave:4.19.3")
}

// 4.0.0 is the release the injector compiles against, and it has no current-context class at all.
// Up to 4.5.0, CurrentTraceContext.Default keeps its context in a field the hook cannot read, so
// brave.xml leaves its newScope alone, and 4.6.0 is the first release it instruments. 4.5.0 is not
// listed: the injector still adds the unused hook, whose field read this test reports as unresolved.
// installer-zip-test runs 4.5.0 under the agent instead.
// CurrentTraceContext.Default declares newScope itself up to 5.1.0 and inherits it from
// ThreadLocalCurrentTraceContext from 5.2.0 on, so brave.xml carries a rule for each class, and
// 5.1.0 and 5.2.0 are the two sides of that boundary. Each side has its own scope class, and the
// scope classes change again in 5.12.0, which the latest release covers.
instrumentationTestLibraries(
    "io.zipkin.brave:brave" to versions("4.0.0", "4.6.0", "5.1.0", "5.2.0"),
)
