# ADR-0013: metrics, logs and traces (observability baseline)

- Status: accepted. Recommendations of Claude, approved with the week-5 plan ("do all your recommendations",
  Leith, 2026-11-05); details below were chosen by Claude within spec 6.5 and 12.
- Date: 2026-11-30
- Context: week 5, steps B1 (detection part) and B2. Spec 8.2 (`/health/*`, `/metrics` on every service), 12.1,
  12.2, NFR-OBS-01, FR-ING-09.

## Decisions

1. **Metrics are pulled, not pushed.** Each service serves Prometheus text on `/metrics` (spec 8.2) and Prometheus
   scrapes it (B3). The OTel Collector carries traces only. Pulling keeps one source of truth per service and the
   smoke test can read the same numbers.
2. **Detection service HTTP: standard library + prometheus-client**, port **8084** (8083 is registered by Windows
   http.sys on the development machine). `/health/live` = the consume loop turned within 30 s; `/health/ready` =
   live and subscribed. The Docker HEALTHCHECK uses `/health/ready` (the heartbeat file stays as an option).
   FastAPI comes with `/v1/predict` in week 11; adding it now would only serve probes. Counters move after the
   offsets are committed, so `/metrics` never counts work that a restart redoes.
3. **Java tracing: OpenTelemetry Java agent 2.34.0**, added to both images from Maven Central with a pinned
   SHA-256 (`ADD --checksum`). Zero code: it instruments WebFlux, reactor-kafka/kafka-clients (writes
   `traceparent` into the Kafka headers), Spring Kafka, R2DBC and JDBC, and puts `trace_id`/`span_id` into the
   logging context, which Spring Boot's ECS JSON writes as top-level fields. Metrics and logs exporters of the
   agent are off (`OTEL_METRICS_EXPORTER=none`, `OTEL_LOGS_EXPORTER=none`): see point 1. The tests run without the
   agent; tracing is verified in the running stack (point 6).
4. **Python tracing: OpenTelemetry SDK 1.45** in the detection service. One CONSUMER span per record, child of
   the record's `traceparent`; the scored record carries the traceparent of that span, so analytics continues the
   same trace. A record without traceparent (or with a broken one) starts a new trace. The JSON logs use the Java
   agent's field names `trace_id`/`span_id` so one search finds an event in every service.
5. **OTel Collector in the `core` profile** (also `obs`): the services always export to `otel-collector:4318`
   (OTLP/HTTP); the collector forwards to Tempo (B3). Without `obs` the collector retries and drops spans; the
   services are not affected. `memory_limiter` comes first in the pipeline. Sampling: default
   `parentbased_always_on`, so the gateway decides for the whole trace; change with the standard `OTEL_TRACES_SAMPLER`
   variables before the benchmarks (weeks 20-21), where per-record spans cost CPU.
6. **Verification.** Unit tests for probes, metrics, logs, extract/inject; the Kafka integration test checks one
   span per record with the producer's span as parent and the new traceparent on the output (a planted bug that
   forwarded the old traceparent was caught). The smoke test checks, in the real containers, that `/metrics` equals
   the reconciled counts and that 2,000 sampled scored records keep their raw record's trace ID with a new span ID
   (`bench/scripts/trace_check.py`).

7. **Batch consumers use span links (B3 finding).** The analytics writer consumes `telemetry.scored.v1` in batches.
   By OpenTelemetry's messaging conventions the agent gives each batch ONE span ("telemetry.scored.v1 process",
   with the JDBC INSERT as child) carrying one link per record's trace, instead of a child span in every trace.
   So an event's trace holds HTTP POST -> agent lookup (R2DBC) -> Kafka publish -> detection process, and the
   analytics batch is one click away in Tempo. The check follows the links.
8. **Profile `obs` (B3):** Tempo **2.9.1** (single binary, local storage, 72 h retention), Prometheus v3.16.0
   (5 s scrape, 15 d retention), Grafana 13.0.14 (host port 3001, because 3000 is busy on the development machine).
   Tempo 3.x exists but changed its architecture; 2.9's single-binary setup is well documented and enough for one
   lab host. Config in `infra/observability/`.
9. **Dashboards as code (B4):** `infra/observability/grafana/build_dashboards.py` writes `platform-health.json`
   (services up, request rate, 5xx ratio, p95/p99 latency, 429/503, CPU, memory) and `pipeline.json` (accepted,
   scored, stored, dead-lettered; throughput per stage; rejected by code; consumer lag; scoring delay = SLO-2;
   Kafka publish, detection stage and insert-batch latencies). Grafana provisions them read-only.
   `bench/scripts/check_dashboards.py` runs every panel query through Grafana's API and follows one event in
   Tempo; `smoke_test.py --obs` runs it, in CI too. A real bug was caught this way: the detection image did not
   set `OTEL_EXPORTER_OTLP_ENDPOINT`, so its spans never left the container (the check failed, then passed after
   the fix).
10. **New detection metric `detection_scoring_delay_seconds`** (receivedAt -> scored) measures SLO-2 directly.

## Consequences

- `--chmod` of `ADD` also applies to the directory it creates: 444 made the agent unreadable, 755 is used.
- The Java images grow by the agent (about 25 MB) and start about 2 s slower.
- Per-record spans in detection: fine at lab rates; measure their cost in week 19 tuning and sample if needed.
