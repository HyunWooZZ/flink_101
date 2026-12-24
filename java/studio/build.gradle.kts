// The part of Partition Studio that learners do not write: the game events,
// and Kafka sources and sinks that are already set up for the lab.
dependencies {
    // The connector brings kafka-clients; Flink itself is in the cluster.
    api(libs.flink.connector.kafka)
    api(libs.flink.connector.base) { isTransitive = false }
    implementation(libs.jackson.databind)
}
