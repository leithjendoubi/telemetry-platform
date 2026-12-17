# syntax=docker/dockerfile:1
# Baseline B0 image (spec 13.3, 14.2): built exactly like the platform's Java images (multi-stage, layered jar,
# JRE 21, non-root, the same OpenTelemetry agent), so a comparison measures the request path, not the packaging.
# Build context = repository root:  docker build -f services/baseline-sri/Dockerfile .

FROM maven:3.9.16-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml pom.xml
COPY libs/telemetry-contracts libs/telemetry-contracts
# parent POM and shared validation module (ADR-0016) first; -DskipTests keeps the module's test-jar
COPY libs/telemetry-validation libs/telemetry-validation
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -N install \
 && mvn -B -q -f libs/telemetry-validation/pom.xml install -DskipTests -Djacoco.skip=true -Dcheckstyle.skip=true
# the agent table and dev seed are the gateway's own migration files
COPY services/ingestion-gateway/src/main/resources/db services/ingestion-gateway/src/main/resources/db
COPY infra/compose/init-db infra/compose/init-db
COPY services/baseline-sri/pom.xml services/baseline-sri/pom.xml
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -f services/baseline-sri/pom.xml dependency:go-offline
COPY services/baseline-sri/src services/baseline-sri/src
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -f services/baseline-sri/pom.xml package -Dmaven.test.skip=true \
 && java -Djarmode=tools -jar services/baseline-sri/target/baseline-sri-0.1.0.jar \
         extract --layers --launcher --destination /layers

FROM eclipse-temurin:21.0.12.1_1-jre
# Security updates of the base image (ADR-0017): every pending Ubuntu security fix is applied at build time
# instead of one package at a time, so a fix published after the tag (Trivy, CI stage 4) does not wait for a new
# eclipse-temurin tag. /usr/bin/pebble (Ubuntu's service manager, a Go binary with its own CVEs) is removed:
# these containers start the JVM directly and never run it.
RUN apt-get update && apt-get upgrade -y --no-install-recommends \
 && rm -rf /var/lib/apt/lists/* /usr/bin/pebble
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin app
ADD --chmod=755 --checksum=sha256:da44154cea128257779c8a782b9651fd7c0c6aa177cd3810f9a867ac8509555d \
    https://repo1.maven.org/maven2/io/opentelemetry/javaagent/opentelemetry-javaagent/2.34.0/opentelemetry-javaagent-2.34.0.jar \
    /otel/opentelemetry-javaagent.jar
WORKDIR /app
COPY --from=build /layers/dependencies/ ./
COPY --from=build /layers/spring-boot-loader/ ./
COPY --from=build /layers/snapshot-dependencies/ ./
COPY --from=build /layers/application/ ./
USER 10001
EXPOSE 8085
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=5 \
  CMD curl -fsS http://localhost:8085/health/ready || exit 1
ENV OTEL_SERVICE_NAME=baseline-sri \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318 \
    OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf \
    OTEL_METRICS_EXPORTER=none \
    OTEL_LOGS_EXPORTER=none
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=60", "-javaagent:/otel/opentelemetry-javaagent.jar", \
            "org.springframework.boot.loader.launch.JarLauncher"]
