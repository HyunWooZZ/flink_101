// One build for every job learners write (levels/<level>/<program>) and the
// shared code in java/. quest builds a job's jar with
// ./gradlew :levels:<level>:<program>:jar.
rootProject.name = "flink-quest"

include(":java:studio", ":java:testkit", ":java:sqlrunner")

// Every directory under levels/<level>/ with a build.gradle.kts is a job.
rootDir.resolve("levels").listFiles().orEmpty().sorted().forEach { level ->
    level.listFiles().orEmpty().sorted()
        .filter { it.resolve("build.gradle.kts").isFile }
        .forEach { include(":levels:${level.name}:${it.name}") }
}
