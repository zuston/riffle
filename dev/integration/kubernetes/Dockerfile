# The integration base is amd64-only. Its Spark distribution and client JARs
# run on either architecture with a native JVM, without the Rust toolchain.
ARG INTEGRATION_BASE_IMAGE=riffle-integration-base:local
FROM --platform=linux/amd64 ${INTEGRATION_BASE_IMAGE} AS integration_amd64

FROM eclipse-temurin:8-jdk-jammy
ENV SPARK_HOME=/opt/spark
COPY --from=integration_amd64 /opt/spark /opt/spark
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY sql_set /tmp/sql_set
COPY endpoint.sh /usr/local/bin/endpoint.sh
ENTRYPOINT ["bash", "/usr/local/bin/endpoint.sh", "run-tests"]
