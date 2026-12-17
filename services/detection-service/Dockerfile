# syntax=docker/dockerfile:1
# Detection service image, pass-through stub (spec 14.2): multi-stage build, slim Python 3.12, non-root.
# Build context = repository root, because the image carries libs/telemetry-contracts:
#   docker build -f services/detection-service/Dockerfile .
# TODO (spec 14.1): install from a lock file once the real service adds its ML dependencies.

FROM python:3.12.16-slim-trixie AS build
RUN python -m venv /opt/venv
COPY services/detection-service/pyproject.toml /src/pyproject.toml
COPY services/detection-service/src /src/src
RUN --mount=type=cache,target=/root/.cache/pip /opt/venv/bin/pip install /src

FROM python:3.12.16-slim-trixie
# Security updates of the base image (ADR-0017): every pending Debian security fix is applied at build time
# instead of one package at a time, so a fix published after the tag (Trivy, CI stage 4) does not wait for a new
# python tag.
RUN apt-get update && apt-get upgrade -y --no-install-recommends \
 && rm -rf /var/lib/apt/lists/*
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin app
COPY --from=build /opt/venv /opt/venv
COPY libs/telemetry-contracts /app/contracts
ENV PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    CONTRACTS_DIR=/app/contracts \
    DETECTION_HTTP_PORT=8084 \
    OTEL_SERVICE_NAME=detection-service \
    OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318
USER 10001
EXPOSE 8084
# healthy = /health/ready answers 200: the consume loop turned within the last 30 s and has subscribed
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=3 \
  CMD ["python", "-c", "import sys, urllib.request; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8084/health/ready', timeout=2).status == 200 else 1)"]
ENTRYPOINT ["python", "-m", "detection_service"]
