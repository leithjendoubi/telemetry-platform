# Telemetry Platform

[![CI](https://github.com/leithjendoubi/telemetry-platform/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/leithjendoubi/telemetry-platform/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-22c55e)](LICENSE)

Event-driven telemetry ingestion and real-time predictive anomaly detection platform.

**About this project.** This is a personal project. It rebuilds, in public, the kind of architecture I worked on
during an internship, where monitoring agents on servers sent logs and health readings that were used to predict
failures. The original server data is private, so a fleet simulator (`simulator/`) generates all the telemetry here,
and every result below was measured on that **simulated data**.

**The specification.** "Spec 8.1", "FR-ING-04" and similar labels point to a specification written for this project,
which is not in the repository. [docs/spec-reference.md](docs/spec-reference.md) says what each section and label means.

**Week numbers** are stages of that specification's plan, not time spent. The code was committed between 15 October
and 18 December 2026, and stages 8 to 12 all on 17 December.

![A simulated memory leak: memory climbs for 18 minutes, then the instance fails and restarts](ml/reports/eda/example-S1.png)

*What the model has to catch: a simulated memory leak on one instance. The dashed line is the start of the fault and
the solid line is the failure. More examples are in the [data report](ml/reports/eda/eda-report.md).*

## What is in this repository today (stages 1-14 of 21)

| Part | Status | Where |
|------|--------|-------|
| Monorepo layout (spec 14.1) | done | whole tree |
| Kafka (KRaft) + PostgreSQL/TimescaleDB with 3 logical databases, Docker Compose | done, runs on Windows | `infra/compose/` |
| All Kafka topics of the event catalogue (spec 8.3) | done, 10 topics created | `infra/compose/kafka/create-topics.sh` |
| Telemetry contract: JSON Schema v1.0 + valid/invalid examples, Kafka records of `telemetry.raw.v1` and `telemetry.scored.v1` | done, tested (Python and Java) | `libs/telemetry-contracts/` |
| Fleet simulator v1: normal traffic + fault scenarios S1-S7, confounders B1-B5, ground-truth labels and `incidents.jsonl` (spec 9.1-9.2), offline + live mode | done, tested (week 6) | `simulator/`, ADR-0014 |
| Ground-truth incident contract | done, tested | `libs/telemetry-contracts/schemas/ground-truth-incident.1.0.json` |
| Ingestion gateway: validation, sanitisation, agent registry (API keys, revocation), rate limits, rejected topic, gzip, graceful shutdown, BlockHound | done, tested (week 4 + week 5 part A) | `services/ingestion-gateway/` |
| Detection service v1: verified model loading, rolling windows, micro-batches, feature set v1 + model `1.0.0-rc.2` (episode policy from the manifest), anomaly episodes on `anomaly.episode.v1`, FastAPI `/v1/predict` and `/v1/model`, latency profile | done, tested (weeks 11, 13) | `services/detection-service/`, ADR-0019 |
| Analytics service: writer into the TimescaleDB hypertable (spec 8.4, Flyway) | done, tested (Stage 2 step 3) | `services/analytics-service/` |
| Query API v1 (spec 8.2: summary, fleet overview, service and instance series with automatic granularity, anomaly feed and counts, top-N; cursors, cache, ETags) + baseline B1 (naive query path, own database) + LQ tooling (Q1-Q7, EXPLAIN via auto_explain) | done, tested (week 14): both modes give equal answers in an integration test and in the smoke test; **LQ/BM-13/BM-14 not measured yet**; no login yet (week 15) | `services/analytics-service/`, `bench/scripts/run_queries.py`, ADR-0022 |
| Schema v1: compression, retention, continuous aggregates 1 min / 5 min / 1 h + per instance (FR-ANA-02) | done, tested (week 6) | `services/analytics-service/src/main/resources/db/migration/`, ADR-0015 |
| Bulk loader with COPY (FR-ANA-05) | done, tested against the stack (week 6) | `bench/scripts/bulk_load.py`, ADR-0015 |
| CI pipeline (spec 14.4 stages 1-6, smoke test included) + parent POM with quality plugins | done; the badge above shows the state of `main` | `.github/workflows/ci.yml`, `pom.xml`, `config/` |
| Observability: `/metrics` + JSON logs with trace IDs on every service, W3C traces over HTTP and Kafka (OpenTelemetry), profile `obs` with Tempo, Prometheus, Grafana and 2 provisioned dashboards | done, checked with live data (week 5 part B) | `infra/observability/`, ADR-0013 |
| Acceptance tests AT-02, AT-03, AT-04 | pass against the running stack, inside the smoke test | `bench/scripts/acceptance.py` |
| Baseline B0 (synchronous reference), JMeter load tooling, dataset D1 with manifest | done (week 7, rehearsal numbers only) | `services/baseline-sri/`, `bench/`, ADR-0016 |
| Data validation, baseline B2, evaluation harness, EDA | done (week 8) | `ml/pipeline/`, ADR-0017 |
| Feature set v1 (shared by training and serving), candidate models, calibration, model registry | done (weeks 9-10); too many false alerts at this point, solved in week 13 | `libs/telemetry-features/`, `ml/`, ADR-0018 |
| Alerting service: alerts from episodes, state machine, suppression, audit timeline, transactional outbox (`alert.state-changed.v1`, `feedback.label.v1`), webhook, REST API + live stream (SSE) | done, tested (week 12); **no login yet** (week 15) | `services/alerting-service/`, ADR-0020 |
| Acceptance tests AT-05 (first pass, injected S6), AT-06, AT-07 | in the smoke test | `bench/scripts/alerting_acceptance.py` |
| ML gate G3: release candidate `1.0.0-rc.2` scored once on the test set: all 11 must and 2 should targets of spec 9.7 met (ML-09: 0 false alerts in 900 instance-days on services seen in training; 1 in 150 instance-days on 5 unseen services), model card and evaluation report | done (week 13) on **simulated data**; status STAGED (final review still open); public datasets (D2) not run yet | `ml/reports/gate/`, `ml/registry/telemetry-anomaly/1.0.0-rc.2/`, ADR-0021 |
| Operator UI (Angular, Keycloak), RBAC, Kubernetes, benchmark campaigns | **not started** (weeks 15-21) | |

Roadmap position: week 14 of spec 16.2 (query API built; the LQ rehearsal is open). Next: week 15 (dashboard foundation: OIDC login, fleet overview, service detail).

## Quick start (PowerShell, from the repository root)

You need: Docker Desktop (engine running), Python 3.12 for the simulator (`simulator\.venv`), and Java 21 + Maven
only if you build or test the Java services outside Docker.

```powershell
# 1. Whole stack: Kafka, TimescaleDB, ingestion gateway (:8081), detection service (:8084), analytics service (:8082),
#    alerting service (:8086), OTel Collector; profile obs adds Tempo (:3200), Prometheus (:9090), Grafana (:3001, admin / grafana_dev_only)
docker compose -f infra/compose/docker-compose.yml --profile core --profile obs --env-file .env up -d --build --wait

# 2. Send traffic (30 s at 60x speed = 30 minutes of fleet data)
simulator\.venv\Scripts\python -m fleet_sim live --speed 60 --duration 30

# 3. Read it back
curl.exe "http://localhost:8082/api/v1/analytics/instances/checkout-api-01/series?metric=cpuUsagePercent&from=2026-10-15T00:00:00Z&to=2026-10-16T00:00:00Z"

# End-to-end smoke test: gate G1, AT-02..04, and with --obs the dashboards and one trace.
# --clean DELETES the stack's data first.
simulator\.venv\Scripts\python -m pip install -r bench\requirements.txt    # once: Kafka client (trace check), psycopg (bulk loader)
simulator\.venv\Scripts\python bench\scripts\smoke_test.py --clean --obs

# Stop
docker compose -f infra/compose/docker-compose.yml --profile core --profile obs down       # keeps data
docker compose -f infra/compose/docker-compose.yml --profile core --profile obs down -v    # deletes data volumes too
```

Each folder has its own README with its tests: `simulator/`, `services/ingestion-gateway/`,
`services/detection-service/`, `services/analytics-service/`, `services/alerting-service/`, `libs/telemetry-contracts/`.
On Linux/CI the `Makefile` offers the same as targets (`make up`, `make smoke`, `make help`).

## Honest status: what was and was not verified

| Item | Verified how |
|------|--------------|
| Simulator logic, contract, live mode | 59 automated tests pass on Windows and in CI (`pytest`, 2026-11-05), including the OpenAPI contract of the query API (valid OpenAPI 3.1, metric names equal to the ingest schema; a planted mismatch was caught). The 1 skipped test checks the "pyarrow missing" message and can only run without pyarrow. A full day (2,016,000 rows, 350 instances, 0 duplicate IDs) was generated and counted independently from the file |
| Tests can actually fail | Deliberate bugs were planted (retry logic, contract limit, seed handling); the tests caught them. One planted bug (CPU clamp raised to 140%) was not caught because normal data never reaches 100% CPU |
| Parquet output | Test passes on the Windows development machine with pyarrow installed; same seed gives bit-identical data on Linux and Windows (fingerprint check) |
| `docker-compose.yml`, init scripts, topics | Containers start healthy on Docker Desktop (Windows), 3 databases created, 10 topics created by `kafka-init` |
| Ingestion gateway | 64 automated tests pass (`mvn verify`, Java 21, Spring Boot 3.5.16, on Windows and in CI, 2026-11-05): 34 unit tests (ArchUnit rules included) + 30 integration tests (`*IT`) against a real Kafka in Docker (Testcontainers). Coverage 92.2 % lines / 85.9 % branches (JaCoCo). Planted bugs (format checks off, future-timestamp rule removed, wrong Kafka key) were caught. Live run on Windows: `fleet_sim live --speed 60 --duration 30` gave 4,200 batches, all 202, 42,000 events accepted; Kafka `telemetry.raw.v1` then held exactly 42,000 records, 42,000 distinct eventIds, every key equal to its instanceId |
| Detection stub | 18 pytest tests pass, 2 of them against the compose Kafka on throw-away topics; coverage 85 % (gate 80 %). After a fix for a broker that is still starting (NOT_COORDINATOR), the suite passed 4 times in a row, each run started right after `docker restart telemetry-kafka` (2026-11-05). Planted bugs (commit despite refused outputs, poison records dropped) were caught. Live run gateway -> stub: `telemetry.scored.v1` held exactly as many records as `telemetry.raw.v1` (84,000), consumer lag 0, DLQ empty |
| Analytics service | 18 automated tests pass (`mvn verify`, on Windows and in CI, 2026-11-05): 11 unit (ArchUnit included) + 7 integration tests against a real Kafka and a real TimescaleDB; coverage 94.7 % lines / 80.0 % branches (Testcontainers; the database is prepared by the real `init-db` script). Planted bugs (no `ON CONFLICT DO NOTHING`, database errors swallowed so offsets get committed) were caught. Live run of the whole chain on Windows: 126,000 scored records consumed, 119,350 rows stored = 119,350 distinct eventIds in `telemetry.scored.v1` (the other 6,650 were repeats of the deterministic simulator and were skipped), consumer lag 0; the query endpoint returned the 341 points of `checkout-api-01` |
| Services in Docker Compose | Images build (multi-stage, layered jar / slim Python, non-root user 10001, HEALTHCHECK); the whole stack comes up healthy with `up --wait`. Checked inside the containers: user id 10001, root file system read-only, only `/tmp` writable |
| End-to-end smoke test (gate G1) | `bench/scripts/smoke_test.py --clean` on Windows, 2026-10-15, from empty volumes: **21/21 checks passed** (42,000 accepted = 42,000 records on each topic = 42,000 rows, 0 duplicates, 0 in the DLQs, lag 0, query endpoint returns the stored points, all services healthy). Passed twice. It can fail: with the detection container stopped mid-run it reported 17/21 (scored 32,470, lag 9,530) and exit code 1; after restarting the container the backlog drained to exactly 42,000 rows, 42,000 distinct |
| Static checks | On Windows, 2026-11-05: Spotless + Checkstyle 0 violations; ruff, ruff format, mypy clean for simulator, detection service and smoke script; import-linter contract kept |
| CI pipeline and smoke test in CI (gate G1) | GitHub Actions run 42021118733 (2026-11-05), all 6 stages green on a clean Linux runner: unit + ArchUnit tests, integration tests with coverage gates, the 3 images built and scanned, and the smoke test from empty volumes **21/21 checks** (42,000 sent = accepted = rows = distinct eventIds) |
| Security scans | In CI, 2026-11-05: Gitleaks no leaks (one narrow exception: the SHA-256 of the public dev keys; a planted token was still caught); Semgrep 0 findings (167 rules; planted dangerous code was caught); pip-audit no known vulnerabilities in the declared dependencies (a planted vulnerable dependency was caught); Trivy no HIGH/CRITICAL with a fix in any image, **except 9 CVEs accepted until 2027-03-31** (7 in Spring Framework 6.2, 2 in the Kafka client; 6 of them added on 2026-12-28): the free fixes need Spring Boot 4 or Kafka client 4, and our code does not use the affected features (guarded by an ArchUnit rule where the feature is in Spring, ADR-0006). **OWASP Dependency-Check has not run yet**: it needs the `NVD_API_KEY` secret, so CI skips it |
| Week 5 observability (B1-B4) | On Windows, 2026-11-30, `smoke_test.py --clean --obs` from empty volumes: **68/68 checks**. The `/metrics` of gateway, detection and analytics each equal the reconciled 42,000; 2,000 sampled scored records keep the trace ID of their raw record with a new span ID; all 19 panel queries of the 2 dashboards return data through Grafana's API; one event followed in Tempo (HTTP POST, R2DBC agent lookup, Kafka publish, detection span; the analytics batch span links to it). Detection: 32 pytest tests, 88 % coverage. Planted bugs caught: readiness ignoring the subscription, the old traceparent forwarded. A real bug was found by the Tempo check (detection image without collector address) |
| Acceptance tests AT-02..AT-04 | Same run, 17 checks: AT-02 202 body with codes, rejected topic +2, valid events stored; AT-03 401/401/403/403 and nothing published; AT-04 429 with Retry-After for a 1 request/s agent, neighbour unaffected. A planted fault (revoked agent set back to ACTIVE) made AT-03 fail. The gateway's integration tests cover the same rules (week 5 part A, ADR-0007 to ADR-0012) |
| Week 5 in CI | GitHub Actions run 46454973816 (2026-11-30), all 6 stages green on a clean Linux runner, smoke test with `--obs` **68/68 checks** (incl. AT-02..04, dashboards, Tempo trace). The two runs before it failed before any test ran: Maven Central rate limits (HTTP 429, fixed by reworking the Maven cache) and a new HIGH CVE in the Python base image (patched, ADR-free: same pattern as the Java images) |
| Simulator v1 (week 6) | 2026-11-30, Windows: 113 pytest tests pass (1 expected skip). They check every incident record against the contract and its rules over D1's 10 days; label prevalence 1.49 % (spec 1.0-2.0 %); about 15 % self-healing; no overlap per instance, also across midnight; the first 60-s SLO breach within one sample of the recorded failure; self-healing incidents, normal traffic and confounders never breach; the signature of every scenario; B1 leaves latency and errors bit-identical; B5 rates; live delivery of late and duplicated events. Planted bugs caught: cross-midnight overlap, early breach, S6 CPU rising, B1 latency moving, a missing time-order rule, unknown config keys |
| Schema v1 and bulk loader (week 6) | 2026-11-30: `AnalyticsIT` 12/12 against TimescaleDB 2.17.2 (policy values, exact roll-up through all 4 aggregates, real-time aggregation, replay into a compressed chunk skipped); planted `max(samples)` caught. Loader against the compose stack: 225,817 rows in 12.8 s (17,700 rows/s), reload inserts 0, aggregates = raw rows, old dataset refused by the retention guard, CSV and Parquet both load. Local smoke test `--clean --obs` **70/70** with 119 duplicated and 99 late deliveries (before the bulk-load step was added; that step was run on its own: 4/4, and its planted bug, a missing aggregate refresh, was caught) |
| Week 7: B0, load tooling, D1 | 2026-12-17, Windows: B0 trial at 50 requests/s first gave 1.5 % `503` (two HTTP connection bugs between B0 and detection, fixed on both sides with tests, ADR-0016); after the fix B0 and the platform both pass a 40-s trial with 0 % `5xx` and exact event accounting (2,020 and 2,017 events). These are **rehearsal** numbers on the development machine, not spec 13.1 results. `bench/tests`: 6 tests, planted bug caught. D1 generated twice with identical hashes (19,756,092 rows, 1.20 % positive); 3 of its 10 days bulk-loaded (5.93M rows, 14,200 rows/s) and compressed 5.7 : 1. Full `mvn verify` green |
| Week 8: validation, B2, harness, EDA | 2026-12-17, Windows: `telemetry_ml validate` on all of D1: 0 schema errors, 0 duplicate IDs, **0 label mismatches** (every label recomputed from `incidents.jsonl`). Harness on the validation day: B2 incident recall 85.5 %, 14.0 false alerts / 100 instance-days; B2t (tuned in-sample) 97.8 % and 11.2. Tests: feature library 127 (100 % coverage, episode online = offline on random series), pipeline 19 (95 %); planted bug (open on > 3 of 5) caught. EDA report `ml/reports/eda/`. Images rebuilt with all OS security updates: Trivy clean locally (ADR-0017) |
| Weeks 9-10: features, models | 2026-12-17, Windows: feature set v1 (62 features) shared by training and serving; 138 library tests (100 % coverage) incl. offline = online parity, causality and a golden file. `telemetry_ml train` on D1 (about 20 min): HistGradientBoosting selected (validation PR-AUC 0.984, F1 0.941, all 138 incidents detected, median lead time 13 min, 8 ms p99 per 64-row batch on one thread; when repeated for rc.2 the quietest of five rounds gave 8.1 ms and the others 9.0 to 14.3 ms); **19.1 false alerts / 100 instance-days, far above ML-09 (1.0)**; registered as `1.0.0-rc.1`. Leakage audit passed (8 checks). Planted bugs caught (serving window, short window, threshold by precision, no purge gap, tie rule). Validation numbers only; test set untouched (ADR-0018) |
| Week 11: detection service v1 | 2026-12-17, Windows: 83 pytest tests (94 % coverage), incl. live scores = training-path scores on the real model `1.0.0-rc.1` (atol 1e-12), golden features, model refusal (changed file never unpickled, exit code 3), episodes through Kafka; 10 planted bugs caught. Smoke test `--clean --obs` **77/77** with the real model (scored = accepted, `/v1/model` = registry, episode records = metrics). Rehearsal on the development machine, **not** spec 13.1 results: BM-07 LAT-MODEL p99 **8.2 ms** (2 CPUs; target 20); BM-08 at 250 requests/s for 6 min: consumer LAT-INF p95 70 / p99 95 ms, `/v1/predict` p95 65 / p99 112 ms (must met on both, stretch only on the consumer). The rehearsal found and fixed three bugs: records held until 64 had arrived, `/v1/predict` saturating at 108 requests/s, and event accounting that was wrong on a reused stack (ADR-0019) |
| Week 12: alerting service, AT-05..07 | 2026-12-17, Windows: 52 unit + 12 integration tests against real Kafka and TimescaleDB (coverage 91.7 % lines / 81.8 % branches): state machine of spec 7.5, idempotency per episode, supersede, dead letter, outbox, webhook retry, SSE resume, append-only timeline. Planted bugs caught (acknowledge from SUPPRESSED, suppressed alert notified, injected fault onset ignored). Smoke test `--clean --obs` **113/113** from empty volumes: **AT-05** S6 injected live on `checkout-api-07`, episode opened 555 s before the ground-truth failure, alert stored 0.010 s after detection published it, webhook received, confirmation gave label 1; **AT-06** false positive with actor and reason in the timeline, `alert.state-changed.v1` and `feedback.label.v1` (label 0); **AT-07** suppressed alert stored SUPPRESSED and not notified, after the rule's expiry (simulated in the database) the next alert is OPEN and notified; 26 alerts = 26 episodes, outbox empty, lag 0; all 8 panels of the new "Alerting" dashboard return data. No authentication yet (week 15). AT-05 is a first pass: one injected incident, not the spec's full set (ADR-0020) |
| Week 13: ML gate G3 | 2026-12-18, Windows: episode policy chosen on validation by a rule fixed before the test scoring (10 of 12; validation false alerts 19.1 -> 0.34 per 100 instance-days); rc.2 `pipeline.joblib` byte-identical to rc.1 (reproducible); five seeds on validation (PR-AUC 0.984-0.985). **One test scoring** (`ml/reports/gate/gate-1.0.0-rc.2.json`): 11/11 must and 2/2 should targets met: PR-AUC 0.978, F1 0.963, 437/437 incidents detected before failure, median lead 9.9 min, **0 false alerts** in 900 instance-days (rule-of-three upper bound 0.33 per 100), B2 40.8; unseen services F1 0.942 with 1 false alert in 150 instance-days; LOFTO mean F1 0.83 (S1 memory leak 0.70). A first gate run was killed for low memory before producing any figure (disclosed, ADR-0021). Simulated data only; STAGED, final review still open |
| Week 14: query API v1 and B1 (partial) | 2026-12-18, Windows: analytics 21 unit + 17 integration tests (Testcontainers), incl. naive (B1) and optimised queries giving equal answers on the same rows for every metric and granularity (planted boundary bug caught), cursors, 304 with ETag, B1 schema = plain table with primary key only. Smoke test from empty volumes (without `--obs`, memory): 85/86; the failing check was stale (the manifest now lists 4 files) and its replacement passes on the same stack; new checks: fleet overview, service series = rows, B1 load, B1 and optimised give the same Q5 answer. **Not done yet: the LQ rehearsal (BM-13, BM-14) and the EXPLAIN plans** |
| CI from 18 to 24 December 2026 | Red: all six runs failed. Two stopped on failed downloads. The other four stopped on two unreliable tests, one in the detection service (3 runs) and one in the analytics service (1 run), and the last two runs also on a new `pillow` CVE that has no fixed version yet. Both tests were corrected on 2026-12-28, and the CVE is accepted until 2027-02-01: only the offline ML pipeline has `pillow`, and it never opens images with it |
| Makefile | Targets **not run and not updated since week 4** (no `make` on the Windows machine) |
| Shell scripts | `bash -n` syntax check, and they ran successfully inside the containers |

## Things to know

- **Dead-letter topic names.** The spec says `<topic>.dlq.v1` in 8.3 but `telemetry.raw.v1.dlq` in FR-DET-10. The script follows FR-DET-10. Still to be decided; it is a one-line change.
- **Image versions** are pinned by tag (`apache/kafka:3.8.1`, `timescale/timescaledb:2.17.2-pg16`). Spec 14.2 asks for digests; that comes with the version lock table (`docs/TECH_STACK.md`) at Gate G0.
- **Dev passwords** in `.env.example` are for local use only.
- **Ports on the development machine:** 8080 (Pi-hole) and 3000 are taken, so the gateway uses 8081 and Grafana 3001; 8083 is registered by Windows, so detection uses 8084. If another project holds 5432, set `$env:POSTGRES_PORT="5433"` before `docker compose`.
- **Simulator reproducibility** holds for the same seed, config and NumPy version. The manifest records the versions.

## Stage 2 (walking skeleton, spec week 4)

1. ~~Ingestion gateway (Java 21, Spring WebFlux): validation against the contract, API-key check, publish to `telemetry.raw.v1`.~~ Done, see `services/ingestion-gateway/README.md`.
2. ~~Analytics writer (Spring Boot): consume, batch-insert into a TimescaleDB hypertable.~~ Done, see `services/analytics-service/README.md`.
3. ~~A pass-through stub standing in for detection, then an end-to-end smoke test: simulator -> gateway -> Kafka -> database row -> query.~~ Done: `services/detection-service/`, `infra/compose/docker-compose.yml`, `bench/scripts/smoke_test.py`.

**Week 5 (spec 16.2):** gateway hardening (ADR-0007 to ADR-0012) and the observability baseline (ADR-0013) are built and verified locally.

**Week 6 (spec 16.2):** data foundation: simulator v1 with fault injection and ground truth (ADR-0014), schema v1 and
the bulk loader (ADR-0015).

**Week 7 (spec 16.2):** baseline B0, the JMeter method of spec 13.1 with event accounting, and dataset D1 with its
manifest (`bench/datasets/d1/`, ADR-0016). One load run:
`simulator\.venv\Scripts\python bench\scripts\run_load.py --target platform --rate 50 --duration 40 --warmup 10`
(`--target b0` needs the compose profile `bench`).

**Week 8 (spec 16.2):** data validation and label QA, baseline B2/B2t, the evaluation harness of spec 9.6 and the EDA
report (`ml/pipeline`, `libs/telemetry-features`, ADR-0017). Setup and runs:
`py -3.12 -m venv ml\pipeline\.venv`, then
`ml\pipeline\.venv\Scripts\python -m pip install -r ml\pipeline\requirements.lock -e libs\telemetry-features -e ml\pipeline[dev] -e simulator`,
then `ml\pipeline\.venv\Scripts\python -m telemetry_ml validate` (also `baselines`, `eda`).

**Weeks 9-10 (spec 16.2):** feature set v1 in `libs/telemetry-features`, four candidate models with Optuna search in
blocked cross-validation, isotonic calibration, the threshold at precision >= 0.90, selection within the serving
budget, a leakage audit and packaging into the file-based registry (ADR-0018). One command:
`ml\pipeline\.venv\Scripts\python -m telemetry_ml train --version 1.0.0-rc.1` (report in `ml/reports/models/`,
artefact in `ml/registry/`). The two registered models (0.3 MB each) are in Git, because the detection service needs them;
other model files and the datasets are not.
