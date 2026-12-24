# The Flink image for L11: Flink CDC for PostgreSQL and Iceberg in lib/.
# scripts/cluster.sh builds it, loads it into k3d, and restarts the session
# cluster with it when a level needs the lakehouse.
FROM maven:3.10.2-eclipse-temurin-21 AS lib
WORKDIR /build
COPY pom.xml .
RUN mvn -q -B dependency:copy-dependencies -DincludeScope=runtime -DexcludeTransitive=true \
      -DoutputDirectory=/lib-extra

FROM flink:2.2.2-scala_2.12-java21
COPY --from=lib /lib-extra/ /opt/flink/lib/
