tasks.jar {
    manifest { attributes("Main-Class" to "job.FlaggedPurchases") }
}

dependencies {
    // Flink's harness for a single function, without a cluster.
    testImplementation(libs.flink.test.utils)
}
