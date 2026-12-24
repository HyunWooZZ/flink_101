// Runs a learner's SQL script as a job: java/sqlrunner --sql "<script>".
dependencies {
    // The SQL tables' connector; the table API itself is in the cluster.
    implementation(project(":java:studio"))
    compileOnly(libs.flink.table.bridge)
    testImplementation(libs.flink.table.bridge)
}

tasks.jar {
    manifest { attributes("Main-Class" to "sqlrunner.SqlRunner") }
}
