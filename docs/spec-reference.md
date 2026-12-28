# Specification reference

Code, tests and documents in this repository cite "spec 8.1", "FR-ING-04", "AT-02" and similar labels. They point to
the Engineering Project Specification (EPS), Rev 2.0, number CAP-PFE-2026-TEL-084. The full document is not in this
repository; this page says what each label means, so that the citations can be followed without it.

**What the specification is.** It was written for this personal project, in the form of a final-year
project brief. The number is made up in that style: it is not a document of any company or university. The
brief speaks of a thesis and of a supervisor who signs off results. Neither exists here, so nothing has been signed
off, and the registered model stays `STAGED` (the field `supervisorSignOff` in its manifest is empty).

This page was put together from the citations in the repository. Where a file states a rule in detail, the file is the
reference.

## Sections

| Section | Subject | Where to look |
|---------|---------|---------------|
| 4.1 | The simulated fleet: 35 services, 350 instances, 2,016,000 events a day | `simulator/` |
| 4.2 | Load profiles: ingest loads L1 to L3, query workload LQ | `bench/` |
| 4.3 | Latency segments: LAT-ING (gateway), LAT-MODEL (model call), LAT-INF (whole scoring) | ADR-0019 |
| 6.3 | One database per service, each with its own role | `infra/compose/` |
| 6.5 | Technology stack | `pom.xml`, `services/*/Dockerfile` |
| 6.7, 6.8 | Resource limits; time-outs, in-flight limits and retries | `infra/compose/`, ADR-0009 |
| 7.1 to 7.5 | Domain model: shared contracts, episodes and alerts, package structure, alert state machine | ADR-0019, ADR-0020 |
| 8.1 | Ingest API: contract, validation rules, status codes | `libs/telemetry-contracts/` |
| 8.2 | HTTP APIs of every service | `libs/telemetry-contracts/openapi/` |
| 8.3 | Kafka topics and record formats | `libs/telemetry-contracts/schemas/` |
| 8.4 | Database schemas | `services/*/src/main/resources/db/` |
| 9.1, 9.2 | Simulated faults S1 to S7, confounders B1 to B5, dataset D1; ground-truth labels | ADR-0014, `simulator/README.md` |
| 9.3 to 9.7 | Data splits, features, training, evaluation method, ML targets | ADR-0017, ADR-0018, ADR-0021 |
| 9.8, 9.9 | Model packaging and registry; model status | `ml/registry/`, ADR-0018 |
| 10, 12 | Retention; logs, metrics, traces, dashboards, alert rules | `infra/observability/`, ADR-0013 |
| 11.2 | API keys | ADR-0008 |
| 13.1 to 13.4 | Benchmark method, query benchmark, baselines B0 to B2, model latency | ADR-0016, ADR-0017, ADR-0022 |
| 13.5, 13.6, 15 | Test coverage and architecture rules; acceptance tests | ADR-0005, `bench/scripts/` |
| 14.1, 14.2, 14.4 | Repository layout, container images, CI stages | ADR-0004, ADR-0005 |
| 16.2, 16.4 | Plan in 21 stages ("weeks") and what to drop first | `README.md` |

## Labels

| Label | Meaning |
|-------|---------|
| FR-ING-01 to 11 | Ingestion gateway: accept or reject events one by one, non-blocking, input sanitisation, API keys, rate limits, rejected-events topic, size limits and gzip, metrics, graceful shutdown |
| FR-DET-01 to 10 | Detection service: windows, micro-batches, scored records, episodes, prediction API, verified model loading, warm-up, dead letters. 07 (hot swap) and 08 (drift) are not built |
| FR-ANA-01 to 07 | Analytics: batch writer, aggregates and retention, query limits, bulk loader, caching, query-plan evidence. 04 (live stream) is not built |
| FR-ALR-01 to 07 | Alerting: idempotent alerts, audit trail, suppression rules, transactional outbox, webhook, API |
| FR-MLP-01 to 05 | ML pipeline: commands, features shared by training and serving, tracking, model card, registry |
| FR-SIM-01 to 04 | Simulator: offline and live modes, fault injection, ground-truth file |
| FR-PLT, NFR | Platform and non-functional requirements (developer commands, observability, overload protection, scaling) |
| AT-02 to AT-07 | Acceptance tests: partial acceptance, API keys, rate limits, episode to alert, false-positive feedback, suppression |
| BM-01 to BM-14 | Benchmark targets. Only rehearsals on a laptop were run, see `README.md` |
| ML-01 to ML-13 | Model targets. Values and results are in ADR-0021 |
| G0 to G3 | Gates of the plan: G1 = smoke test green, G2 = dataset validated and baselines ready, G3 = model evaluated once on the test set |
| D1, D2 | Datasets: D1 = simulated, D2 = public datasets (not used yet) |

Priorities: "M" = must, "S" = should, "Could" = optional.
