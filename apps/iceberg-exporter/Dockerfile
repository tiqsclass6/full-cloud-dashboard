# Build the distribution first:  ./gradlew installDist
FROM eclipse-temurin:21-jre

# Ubuntu security updates on top of the base image (libc, passwd, ... between base rebuilds).
RUN apt-get update && apt-get upgrade -y --no-install-recommends && rm -rf /var/lib/apt/lists/*

RUN useradd --system --uid 10001 --no-create-home app
COPY build/install/iceberg-exporter /opt/iceberg-exporter

# Iceberg logs a scan report on every inspection; keep its logging at WARN.
ENV JAVA_OPTS="-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError -Dorg.slf4j.simpleLogger.log.org.apache.iceberg=warn"
USER 10001
EXPOSE 9400
ENTRYPOINT ["/opt/iceberg-exporter/bin/iceberg-exporter"]
