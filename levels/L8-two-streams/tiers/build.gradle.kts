tasks.jar {
    manifest { attributes("Main-Class" to "job.PurchaseTiers") }
}

dependencies {
    // Flink's harness for a single function, without a cluster.
    testImplementation(libs.flink.test.utils)
}
