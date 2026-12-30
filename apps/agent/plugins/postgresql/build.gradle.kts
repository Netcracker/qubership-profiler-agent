plugins {
    id("build-logic.profiler-published-plugin")
    id("build-logic.test-junit5")
    id("build-logic.kotlin")
}

dependencies {
    testImplementation("com.zaxxer:HikariCP")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testImplementation("org.testcontainers:testcontainers-postgresql")
    testImplementation("org.postgresql:postgresql")
}

// postgresql-jdbc.xml also hooks HikariPool.getConnection. HikariCP 4.0.3 is the last release that
// runs on Java 8, and bom-testing adds the latest release.
instrumentationTestLibraries(
    "com.zaxxer:HikariCP" to versions("4.0.3"),
)
