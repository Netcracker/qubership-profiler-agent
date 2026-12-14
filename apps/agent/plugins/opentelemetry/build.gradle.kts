plugins {
    id("build-logic.profiler-published-plugin")
    id("build-logic.test-junit5")
    id("build-logic.kotlin")
}

dependencies {
    // The oldest API the plugin supports, so an injector cannot call a method a later release added.
    injectorImplementation("io.opentelemetry:opentelemetry-api:1.0.0")
}

// opentelemetry.xml instruments two kinds of class, and each changed form at a known release:
// - The SDK span is RecordEventsReadableSpan up to 1.12 and SdkSpan from 1.13.0. 1.0.0 and 1.13.0 are
//   the first release of each.
// - The context storage and its scope come from opentelemetry-context, which opentelemetry-sdk-trace
//   brings in. A scope is a lambda in attach up to 1.21 and ThreadLocalContextStorage$ScopeImpl from
//   1.22.0: 1.0.0 and 1.13.0 hold the lambda, and the version bom-testing tracks holds ScopeImpl.
// The Java agent jar holds a relocated copy of the storage as ordinary classes, so the same test
// covers its rules: agent 1.21.0 is the last release with the lambda, and 2.0.0 has ScopeImpl.
//
// This test checks only that each rule links, verifies, and selects its methods. The IDs the rules
// record are checked in installer-zip-test, against the versions bom-testing tracks only.
instrumentationTestLibraries(
    "io.opentelemetry:opentelemetry-sdk-trace" to versions("1.0.0", "1.13.0"),
    "io.opentelemetry.javaagent:opentelemetry-javaagent" to versions("1.21.0", "2.0.0"),
)
