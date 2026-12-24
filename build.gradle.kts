// Settings shared by the studio library, the SQL runner, and every job.
import org.gradle.api.artifacts.VersionCatalogsExtension

subprojects {
    repositories {
        // Google's mirror of Maven Central first: Maven Central answers HTTP
        // 429 when every CI level job downloads dependencies at once.
        maven("https://maven-central.storage-download.googleapis.com/maven2/")
        mavenCentral()
    }

    // :levels and :java themselves are only directories.
    if (!file("build.gradle.kts").isFile) return@subprojects

    apply(plugin = "java-library")
    val libs = rootProject.extensions.getByType<VersionCatalogsExtension>().named("libs")
    fun lib(name: String) = libs.findLibrary(name).get()

    // The lab's Flink runs on Java 21, and so must the classes it loads.
    tasks.withType<JavaCompile>().configureEach {
        options.release = 21
        options.encoding = "UTF-8"
        options.compilerArgs.add("-Xlint:deprecation")
    }

    dependencies {
        // The cluster has Flink itself, so jobs compile against it and do
        // not carry it.
        "compileOnly"(lib("flink-streaming"))
        "testImplementation"(lib("flink-streaming"))
        "testImplementation"(lib("flink-clients"))
        "testImplementation"(platform(lib("junit-bom")))
        "testImplementation"(lib("junit-jupiter"))
        "testRuntimeOnly"(lib("junit-launcher"))
        "testRuntimeOnly"(lib("log4j-slf4j"))
        "testRuntimeOnly"(lib("log4j-core"))
        if (path.startsWith(":levels:")) {
            "implementation"(project(":java:studio"))
            "testImplementation"(project(":java:testkit"))
        }
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        maxHeapSize = "768m"
        // Flink's serializers look into JDK classes, as the cluster allows
        // them to (env.java.opts.all in its default configuration).
        jvmArgs(
            "--add-opens=java.base/java.lang=ALL-UNNAMED",
            "--add-opens=java.base/java.util=ALL-UNNAMED",
            "--add-opens=java.base/java.time=ALL-UNNAMED",
        )
        testLogging { events("passed", "failed"); setExceptionFormat("short") }
    }

    // A job's jar holds what the cluster does not have: the studio library,
    // the Kafka connector, and their dependencies.
    if (path.startsWith(":levels:") || path == ":java:sqlrunner") {
        tasks.named<Jar>("jar") {
            archiveFileName = "${project.name}.jar"
            duplicatesStrategy = DuplicatesStrategy.EXCLUDE
            isZip64 = true
            val classpath = configurations.named("runtimeClasspath")
            dependsOn(classpath)
            from(classpath.map { files -> files.filter { it.exists() }.map { if (it.isDirectory) it else zipTree(it) } })
            exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA", "META-INF/versions/*/module-info.class", "module-info.class")
        }
    }
}
