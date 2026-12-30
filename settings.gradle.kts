pluginManagement {
    plugins {
        id("com.github.vlsi.crlf") version "4.0.0"
        id("com.github.vlsi.gettext") version "4.0.0"
        id("com.github.vlsi.gradle-extensions") version "4.0.0"
        id("com.github.vlsi.ide") version "4.0.0"
        id("com.gradleup.shadow") version "9.6.1"
        id("com.github.node-gradle.node") version "7.1.0"
        id("com.google.osdetector") version "1.7.3"
        kotlin("jvm") version "2.5.0"
        kotlin("kapt") version "2.5.0"
        kotlin("plugin.spring") version "2.5.0"
        id("me.champeau.jmh") version "0.7.4"
    }
}

plugins {
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

if (JavaVersion.current() < JavaVersion.VERSION_17) {
    throw UnsupportedOperationException("Please use Java 17, 21, or 25 for launching Gradle when building profiler, the current Java is ${JavaVersion.current().majorVersion}")
}

enableFeaturePreview("TYPESAFE_PROJECT_ACCESSORS")

// This is the name of a current project
// Note: it cannot be inferred from the directory name as developer might clone the project to folder with any name
rootProject.name = "qubership-profiler"

gradle.allprojects {
    if (path != ":plugins" && path != ":sample-apps") {
        buildscript {
            dependencies {
                classpath(platform("com.fasterxml.jackson:jackson-bom:2.23.1"))
                constraints {
                    classpath("org.eclipse.jgit:org.eclipse.jgit:7.8.1.202611041320-r")
                }
            }
        }
    }
}

includeBuild("build-logic")

// Renovate treats names as dependency coordinates when vararg include(...) is used, so we have separate include calls here
include("agent")
include("benchmarks")
include("bom-testing")
include("bom-thirdparty")
include("boot")
include("cli")
include("common")
include("dumper")
include("diagtools")
include("jcstress-jupiter-engine")
include("installer")
include("installer-zip-test")
include("instrumenter")
include("it-e2e")
include("it-test")
include("parsers")
include("plugin-generator")
include("plugin-runtime")
include("plugin-testkit")
include("profiler")
include("profiler-ui")
include("proto-definition")
include("runtime")
include("sample-apps:it-spring-boot-3")
include("sample-apps:it-spring-boot-4")
include("test-config")
include("test-app")
include("testkit")
include("war-lib")
include("web")
include("mock-collector")

include("plugins:activemq")
include("plugins:ant")
include("plugins:ant_1102")
include("plugins:apache_felix")
include("plugins:apache_httpclient")
include("plugins:brave")
include("plugins:cassandra")
include("plugins:cassandra4")
include("plugins:couchbase")
include("plugins:elasticsearch")
include("plugins:equinox")
include("plugins:hornetq")
include("plugins:http")
include("plugins:jackson")
include("plugins:jaeger")
include("plugins:java_http_client")
include("plugins:jetty10_http")
include("plugins:jetty_http")
include("plugins:liferay")
include("plugins:log4j_enhancer")
include("plugins:mysql")
include("plugins:ocelot")
include("plugins:opensearch")
include("plugins:opentelemetry")
include("plugins:opentelemetry_javaagent")
include("plugins:postgresql")
include("plugins:quartz")
include("plugins:rabbitmq")
include("plugins:rhino")
include("plugins:spring")
include("plugins:springrest")
include("plugins:test")
include("plugins:tomcat10_http")
include("plugins:tomcat_http")
include("plugins:undertow23_http")
include("plugins:undertow_http")
include("plugins:vertx")


// Every subproject lives under apps/agent/, but its project path stays flat: `:boot`, not
// `:apps:agent:boot`. That keeps the type-safe accessors (projects.boot), the inter-project
// dependency notations, and the published Maven coordinates exactly as they were before
// the modules moved. Walk top-down and set every directory explicitly rather than relying
// on a child inheriting a relocated parent's directory, which only works while nothing has
// read the child's projectDir yet.
fun relocateUnderAgent(descriptor: ProjectDescriptor) {
    descriptor.projectDir = file("apps/agent/" + descriptor.path.removePrefix(":").replace(':', '/'))
    descriptor.children.forEach { relocateUnderAgent(it) }
}

rootProject.children.forEach { relocateUnderAgent(it) }


// See https://github.com/gradle/gradle/issues/1348#issuecomment-284758705 and
// https://github.com/gradle/gradle/issues/5321#issuecomment-387561204
// Gradle inherits Ant "default excludes", however we do want to archive those files
org.apache.tools.ant.DirectoryScanner.removeDefaultExclude("**/.gitattributes")
org.apache.tools.ant.DirectoryScanner.removeDefaultExclude("**/.gitignore")

fun property(name: String) =
    when (extra.has(name)) {
        true -> extra.get(name) as? String
        else -> null
    }
