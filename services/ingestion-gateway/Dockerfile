# syntax=docker/dockerfile:1
# Ingestion gateway image (spec 14.2): multi-stage build, Spring Boot layered jar, JRE 21, non-root.
# Build context = repository root, because the build copies libs/telemetry-contracts into the jar:
#   docker build -f services/ingestion-gateway/Dockerfile .
# Tests are not run here: they need Docker themselves (Testcontainers). Run `mvn test` before building.

FROM maven:3.9.16-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml pom.xml
COPY libs/telemetry-contracts libs/telemetry-contracts
# parent POM and shared validation module (ADR-0016): installed into the build's local repository first (-DskipTests, not
# maven.test.skip: the gateway also needs the module's test-jar to resolve its dependencies)
COPY libs/telemetry-validation libs/telemetry-validation
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -N install \
 && mvn -B -q -f libs/telemetry-validation/pom.xml install -DskipTests \
    -Djacoco.skip=true -Dcheckstyle.skip=true
COPY services/ingestion-gateway/pom.xml services/ingestion-gateway/pom.xml
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -f services/ingestion-gateway/pom.xml dependency:go-offline
COPY services/ingestion-gateway/src services/ingestion-gateway/src
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -f services/ingestion-gateway/pom.xml package -Dmaven.test.skip=true \
 && java -Djarmode=tools -jar services/ingestion-gateway/target/ingestion-gateway-0.1.0.jar \
         extract --layers --launcher --destination /layers

FROM eclipse-temurin:21.0.12.1_1-jre
# Security updates of the base image (ADR-0017): every pending Ubuntu security fix is applied at build time
# instead of one package at a time, so a fix published after the tag (Trivy, CI stage 4) does not wait for a new
# eclipse-temurin tag. /usr/bin/pebble (Ubuntu's service manager, a Go binary with its own CVEs) is removed:
# these containers start the JVM directly and never run it.
RUN apt-get update && apt-get upgrade -y --no-install-recommends \
 && rm -rf /var/lib/apt/lists/* /usr/bin/pebble
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin app
# OpenTelemetry Java agent (spec 6.5, 12.1; ADR-0013): traces for HTTP, Kafka and the database, W3C traceparent in
# Kafka headers, trace_id/span_id in the log context. Pinned version, checked against Maven Central's SHA-256.
# --chmod also applies to the new /otel directory, so it must keep the x bit (444 made the jar unreadable).
ADD --chmod=755 --checksum=sha256:da44154cea128257779c8a782b9651fd7c0c6aa177cd3810f9a867ac8509555d \
    https://repo1.maven.org/maven2/io/opentelemetry/javaagent/opentelemetry-javaagent/2.34.0/opentelemetry-javaagent-2.34.0.jar \
    /otel/opentelemetry-javaagent.jar
WORKDIR /app
# least-changing layers first, so a code change only rebuilds the last small layer
COPY --from=build /layers/dependencies/ ./
COPY --from=build /layers/spring-boot-loader/ ./
COPY --from=build /layers/snapshot-dependencies/ ./
COPY --from=build /layers/application/ ./
USER 10001
EXPOSE 8081
HEALTHCHECK --interval=10s --timeout=3s --start-period=40s --retries=5 \
  CMD curl -fsS http://localhost:8081/health/ready || exit 1
ENV OTEL_SERVICE_NAME=ingestion-gateway \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318 \
    OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf \
    OTEL_METRICS_EXPORTER=none \
    OTEL_LOGS_EXPORTER=none
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=60", "-javaagent:/otel/opentelemetry-javaagent.jar", \
            "org.springframework.boot.loader.launch.JarLauncher"]
