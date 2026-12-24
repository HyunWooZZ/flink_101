// Runs a job's stream inside the test's own JVM, with Flink's mini cluster.
dependencies {
    api(project(":java:studio"))
    implementation(libs.flink.clients)
}
