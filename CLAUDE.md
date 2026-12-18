# CLAUDE.md: project briefing

Read this first in every session.

## The project
Final-year engineering project (PFE) of Leith: an event-driven telemetry ingestion and real-time
anomaly-detection platform built as microservices. The authoritative requirements are the Engineering
Project Specification CAP-PFE-2026-TEL-084 Rev 2.0: **the PDF in this folder whose name contains
`CAP-PFE-2026-TEL-084`**. When this file and the spec disagree, the spec wins; tell Leith about the
conflict instead of choosing silently. Section numbers like "spec 8.1" refer to that PDF.

Key spec sections: 6.5 technology stack, 8.1 ingest contract, 8.2 query API, 8.3 Kafka topics,
8.4 database schema, 7 functional requirements (FR-ING, FR-DET, FR-ANA, ...), 16.2 week-by-week plan.

## How to work with Leith
- Leith is learning while building. After each piece of work, explain in simple words what was built,
  why, and how to run it. Avoid unexplained jargon.
- Work in small steps that each end in something runnable and verified. Run the build and tests
  yourself and show the result; never claim something works without having run it.
- He works on **Windows with PowerShell**. Give PowerShell commands, not bash. `make` is not
  available; use the raw `docker compose` commands below.
- Ask before big design decisions (new technology, changing the contract).
- Commands: Leith lets you run them without asking, including ones that delete data or publish
  (`docker compose down -v`, `smoke_test.py --clean`, `git push`). Afterwards, tell him what you ran and
  what it changed, and name every command that deleted data or published something.
- Blocked on purpose (`.claude/settings.local.json` deny list): discarding uncommitted work (`git reset --hard`,
  `git clean`, `git checkout -- .`, `git restore`), force pushes, and any docker command on the Pi-hole container.
  If one of these seems necessary, explain why to Leith instead of working around the block.
- Speed rules (Leith, 2026-11-05):
  1. While working on a step, run only the tests of the module you changed (for example
     `mvn -pl services/ingestion-gateway -am verify`, or the one pytest file). Run the full `mvn verify` and all
     Python checks once, right before the commit.
  2. After a push, don't wait for CI: start the next step and check the run (`gh run list` / `gh run view`)
     before the next push. If CI failed, fix that first.
  3. Don't re-run checks whose inputs haven't changed.
  Everything else stays: contracts first, planted bugs, ADRs, simple explanations after each step.
- Decisions that are Leith's or the supervisor's (accepting a risk, changing the spec stack, making the repository
  public) are asked, never recorded in his name without his answer.
- Scope (Leith, 2026-11-05): build the **full spec as written**, in the order of spec 16.2. Where the spec decides, it
  stands: **Spring Boot 3 stays** (spec 6.5; keep ADR-0006's time-boxed exception and renew it with a fresh check when it
  expires); **Kafka producer timeout 2 s** (spec 6.8). If 2 s is technically unworkable (for example it conflicts with
  `request.timeout.ms` + `linger.ms`), explain why and propose the nearest compliant setting instead of keeping 10 s.
- Leith, 2026-11-05: "do your recommendations always, don't wait for my confirmations". Act on your own
  recommendations and report afterwards; only the decisions of the bullet above still wait for his answer.
- Memory: the machine has 16 GB and runs low when the compose stack and the Testcontainers tests run together
  (a test run was stopped for low memory on 2026-11-05). Before `mvn verify` of a Java service, stop the stack with
  `docker compose -f infra/compose/docker-compose.yml --profile core down` (keeps the data) and start it again after.

## Machine setup (verified 2026-10-14)
- Windows, PowerShell, Docker Desktop (must show "Engine running" before docker commands).
- Python 3.12 in `simulator\.venv`. The system `python` is 3.10 and too old: always use
  `.venv\Scripts\python`, or `py -3.12` to create new environments.
- Java: the default `java` is **17**. JDK 21 (Temurin 21.0.12, installed 2026-10-14 with winget) is at
  `C:\Program Files\Eclipse Adoptium\jdk-21.0.12.101-hotspot`. Set
  `$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-21.0.12.101-hotspot"` before `mvn`. Maven 3.9.5.
- **Port 8080 is taken by Leith's Pi-hole container** (also port 53). Do not stop it. The gateway's
  default port is therefore **8081** everywhere (config, simulator default `--url`, compose).
- Docker Engine 29: Testcontainers must be 1.21.4 or newer (1.21.3 fails with HTTP 400).
- In Git Bash, `docker exec ... /opt/kafka/...` needs `MSYS_NO_PATHCONV=1` (PowerShell is fine).

## Current status

**Next session (written 2026-12-18; start here).**
- Weeks 1-13 of spec 16.2 are built and week 14 is half done (commit "weeks 13-14"). Check its CI run first
  (`gh run list`); the local smoke test ran without `--obs` (memory), so CI is the first full `--obs` run of it.
- Week 13: gate passed on the single test scoring (1 of 3 used; ADR-0021). rc.2 stays STAGED: VERIFIED needs the
  supervisor's sign-off, then `DETECTION_ALLOW_STAGED` can go. D2 public datasets wait for Leith's OK to download.
- Next: finish week 14 (step Q6 in "Week 14 plan": load 8 D1 days into analytics_db AND analytics_b1_db, run
  `run_queries.py explain` and `load` for both targets with `ANALYTICS_CLOCK_FIXED`, `compare`; fill ADR-0022), then
  week 15 (Angular dashboard + Keycloak). Disk: ~23 GB free; memory: the full stack + obs nearly fills 16 GB.
- **Memory rule (2026-12-18):** the session kills background jobs when Windows runs low. Never run the ML gate or
  training with Docker up; run the smoke test without other heavy jobs; `wsl --shutdown` (restart Docker after)
  releases the WSL VM's memory when `docker compose down` does not.
- Compose stack: running or stopped, volumes hold only smoke-test and benchmark data (the 3 D1 days were deleted by
  the week-11 and week-12 smoke tests). Start: `$env:POSTGRES_PORT="5434"` (see machine note), then
  `docker compose -f infra/compose/docker-compose.yml --profile core --profile obs --env-file .env up -d --wait`
  (with `obs`, also `$env:PROMETHEUS_PORT="9091"`). If the gateway answers 503 with `UNKNOWN_TOPIC_OR_PARTITION`,
  run `kafka-init`.
- Open questions for Leith: (1) the free NVD key for Dependency-Check (`gh secret set NVD_API_KEY`); without it CI
  skips the Java dependency scan. (2) For the supervisor: Spring Boot 4 / ADR-0006 exception expires 2026-12-31;
  dead-letter topic naming (bottom of this file).

**Stage 1 (spec weeks 1-3): done and verified on Leith's Windows machine.**
- `simulator/`: fleet simulator v0 (normal traffic only). 53 tests pass (1 skip is expected: the "pyarrow missing" path), Parquet included.
  Same seed gives bit-identical data on Linux and Windows (fingerprint check done).
- `infra/compose/`: Kafka (KRaft, single broker) + TimescaleDB with 3 databases
  (`ingestion_db`, `analytics_db`, `alerting_db`, one owner role each, PUBLIC access revoked).
  Containers start healthy, 10 topics created. The "period or underscore" WARNING from
  kafka-topics is harmless (names use dots only).
- `libs/telemetry-contracts/`: JSON Schema v1.0 of the ingest payload + valid example +
  16 invalid cases (`invalid-cases.json`). Python and Java tests must use these same files.

**Stage 2 (spec week 4, gate G1): done 2026-10-15. Plan kept below for reference.**
- Step 1 `services/ingestion-gateway`: **done 2026-10-14.** 59 tests pass (28 against Kafka via Testcontainers).
  Live run: 42,000 events accepted = 42,000 records in `telemetry.raw.v1`, no duplicates. Runs as a jar on the
  host; not in compose yet (step 4). Decisions in `docs/adr/0001-ingestion-gateway-skeleton.md`. Kafka record
  format: `libs/telemetry-contracts/schemas/telemetry-raw-event.1.0.json`.
- Step 2 `services/detection-service` (pass-through stub): **done 2026-10-14.** 18 pytest tests pass (2 against
  the compose Kafka on throw-away topics). Live run: `telemetry.scored.v1` = `telemetry.raw.v1` = 84,000 records,
  lag 0, DLQ empty. Scored format: `libs/telemetry-contracts/schemas/telemetry-scored-event.1.0.json`
  (nested `prediction`, see ADR-0002). Its own venv: `services\detection-service\.venv`.
- Gateway default port is **8081** (config, simulator default `--url`, compose).
- Step 3 `services/analytics-service`: **done 2026-10-14.** 12 tests pass (7 against Kafka + TimescaleDB via
  Testcontainers, database built by the real init script). Live run, all services on the host: 126,000 scored
  records consumed -> 119,350 rows = 119,350 distinct eventIds in `telemetry.scored.v1` (6,650 simulator repeats
  ignored), lag 0; `GET /api/v1/analytics/instances/checkout-api-01/series` returns the points. Port 8082.
  Decisions: ADR-0003. Instance names are `<service>-01` .. `<service>-10`.
- Step 4 compose: **done 2026-10-15.** Dockerfiles per service (build context = repo root), all five containers
  healthy with `up -d --build --wait`, user 10001, read-only root fs. Stub health = heartbeat file. ADR-0004.
- Step 5 smoke test: **done 2026-10-15.** `bench/scripts/smoke_test.py --clean`: 21/21 checks from empty volumes
  (42,000 accepted = raw = scored = rows, 0 duplicates, lag 0, API returns the points). Verified it fails (exit 1)
  when the detection container is stopped mid-run, and that the backlog drains after restart.
- **Gate G1 complete 2026-11-05: the smoke test runs in CI.** GitHub Actions run 42021118733, all 6 stages green
  (21/21 smoke checks, 42,000 sent = accepted = rows = distinct eventIds).
- **Now: week 5**, plan approved by Leith 2026-11-05 (section "Week 5 plan" below). Progress is tracked there.

**CI and repository (since 2026-11-05).** Public repo https://github.com/leithjendoubi/telemetry-platform, branch `main`.
`gh` CLI at `C:\Program Files\GitHub CLI\gh.exe` (logged in as leithjendoubi, scopes incl. `workflow`); commits use the
noreply address `115526801+leithjendoubi@users.noreply.github.com` (set in this repo's git config). Every push runs CI:
`& "C:\Program Files\GitHub CLI\gh.exe" run list`, `... run view <id> --log-failed`.
- Pipeline `.github/workflows/ci.yml` (spec 14.4 stages 1-6, ADR-0005); root `pom.xml` = parent POM (Spring Boot
  **3.5.16** + security patch pins, quality plugins); unit tests `*Test` (`mvn test`), integration tests `*IT` (`mvn verify`).
- Security exceptions, each narrow and checked with planted cases: `.gitleaks.toml` (SHA-256 of the public dev keys);
  `.trivyignore.yaml` (3 CRITICAL Spring 6.2 CVEs fixed only in Spring 7, **expire 2026-12-31**, guarded by the ArchUnit
  rule `NO_SPRING_FEATURES_OF_ACCEPTED_CVES`; ADR-0006). Semgrep and pip-audit run isolated with pipx; pip-audit audits
  each project's declared dependencies.
- Open:
  1. OWASP Dependency-Check is skipped until Leith adds the GitHub secret `NVD_API_KEY` (free key from NVD).
  2. Before 2026-12-31: ask the supervisor about Spring Boot 4 (spec 6.5 says Boot 3), or renew ADR-0006.
  3. Remove the `apt` upgrade line in both Java Dockerfiles once a newer `eclipse-temurin` tag contains the fix, and
     each patch pin in `pom.xml` once Spring Boot manages that version.
- Windows notes: Git for Windows has `core.autocrlf=true`; `.gitattributes` forces LF. Files checked out before that
  may still be CRLF on disk (Spotless then fails): `git ls-files --eol | Select-String w/crlf` finds them.
  PowerShell 5.1 garbles `"` inside arguments to git (use `git commit -F <file>`) and splits unquoted `-Dx.y=z`
  arguments at the dot (quote them).
Later stages follow spec 16.2 (week 5: gateway hardening; week 6: data foundation; weeks 9-13: detection and ML; ...).

## Commands (PowerShell, from this folder)
```powershell
# whole stack (infrastructure + gateway :8081 + detection :8084 + analytics :8082)
docker compose -f infra/compose/docker-compose.yml --profile core --env-file .env up -d --build --wait
docker compose -f infra/compose/docker-compose.yml --profile core logs -f analytics-service
# end-to-end smoke test; --clean DELETES the stack's Kafka + database volumes first
simulator\.venv\Scripts\python bench\scripts\smoke_test.py --clean

# infrastructure only (when running services on the host instead)
docker compose -f infra/compose/docker-compose.yml --profile core --env-file .env up -d --wait kafka timescaledb
docker compose -f infra/compose/docker-compose.yml --profile core --env-file .env up kafka-init
docker compose -f infra/compose/docker-compose.yml --profile core down          # stop, keep data
docker exec telemetry-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list
docker exec -it telemetry-timescaledb psql -U postgres -d analytics_db

# both Java services at once (from this folder, JAVA_HOME set to JDK 21, Docker running for the *IT tests)
mvn spotless:check checkstyle:check   # format + lint; mvn spotless:apply fixes formatting
mvn test                              # unit + ArchUnit tests only (Surefire)
mvn verify                            # + integration tests *IT (Failsafe, Testcontainers) + JaCoCo coverage gates

# gateway (from services\ingestion-gateway\; mvn test / mvn verify work here too, for this service only)
mvn package -DskipTests; & "$env:JAVA_HOME\bin\java" -jar target\ingestion-gateway-0.1.0.jar

# detection (from services\detection-service\; the Kafka tests need the compose Kafka, else they skip
# and the 80 % coverage gate fails). Install: pip install -c requirements.lock -e ..\..\libs\telemetry-features -e ".[dev]"
.venv\Scripts\python -m pytest -q
.venv\Scripts\python -m ruff check .; .venv\Scripts\python -m ruff format --check .; .venv\Scripts\python -m mypy; .venv\Scripts\lint-imports
$env:DETECTION_ALLOW_STAGED="true"; .venv\Scripts\python -m detection_service     # rc.1 is STAGED until week 13
# BM-07 in the image (2 CPUs): docker run --rm --cpus 2 -v "${PWD}\..\..\ml\registry:/app/registry:ro" -e DETECTION_ALLOW_STAGED=true --entrypoint python telemetry/detection-service:1.0.0 -m detection_service.benchmark --repeats 2000
# BM-08 (from the repo root, stack running): simulator\.venv\Scripts\python bench\scripts\bm08.py --path consumer|predict --rate 250 --duration 360 --warmup 60

# analytics (from services\analytics-service\)
mvn package -DskipTests; & "$env:JAVA_HOME\bin\java" -jar target\analytics-service-0.1.0.jar
curl.exe "http://localhost:8082/api/v1/analytics/instances/checkout-api-01/series?metric=cpuUsagePercent&from=2026-10-14T12:00:00Z&to=2026-10-14T15:00:00Z"

# simulator (from simulator\)
.venv\Scripts\python -m pytest -q                    # what CI runs (59 passed, 1 expected skip)
.venv\Scripts\python -m ruff check .; .venv\Scripts\python -m ruff format --check .; .venv\Scripts\python -m mypy
.venv\Scripts\python -m fleet_sim describe
.venv\Scripts\python -m fleet_sim live --speed 60 --duration 30     # needs the gateway (port 8081)
```
Kafka from the host: `localhost:9092`. From containers: `kafka:19092`.
PostgreSQL: `localhost:5432`; users and dev passwords are in `.env`.

## Rules
1. **Contracts first.** Change `libs/telemetry-contracts` before code. Never edit
   `telemetry-batch.1.0.json` in a breaking way; make a new version file instead.
   Kafka message shapes (raw and scored events) also go in the contracts library.
2. **Database per service.** A service only connects to its own database with its own role.
3. Topic names and settings live in `infra/compose/kafka/create-topics.sh`. Auto-creation is off.
4. Use the technologies of spec 6.5; do not swap them without asking.
5. Every service gets automated tests, and tests must be able to fail (check this when it matters).
6. Record significant decisions as short ADRs in `docs/adr/`.
7. Keep `README.md`'s "Honest status" table true: what was verified and how.

## Week 5 plan: gateway hardening + observability baseline (spec 16.2; approved 2026-11-05)
Key outputs: **AT-02, AT-03, AT-04 passing; first Grafana dashboards.** Covers FR-ING-02, 04, 05, 06, 07 (rejected),
08, 09, 11 and NFR-OBS-01. Every step: contracts first, a planted bug proves the new tests can fail, CI green after push.
Decisions (Claude's recommendations, approved by Leith 2026-11-05 with "do all your recommendations"): traces in
**Tempo**; **401** for missing or wrong keys, **403** for revoked keys and agent-ID mismatch (the recommendation was
"401 for revoked", which contradicted spec 8.1's error table; Claude switched to 403 after the approval, and told Leith); agent cache **10 s** (a revocation takes effect within 10 s); `ingestion_db` schema by
**Flyway over JDBC at startup only**, runtime access by R2DBC; **Part A before Part B**; if time runs out, A7 and B2 may
move to week 6, AT-02..04 and the dashboards may not.

Part A, gateway:
- A1 Contract `telemetry-rejected-event.1.0.json` + example (spec 8.3: key agentId, fragment + reason code); Python and
  Java contract tests.
- A2 Publish rejected events to `telemetry.rejected.v1` -> **AT-02** integration test (raw, 202 body, rejected topic);
  smoke test checks valid events are stored.
- A3 Agent registry: `agent` table of spec 8.4 in `ingestion_db`, R2DBC `AgentRepository` with 10 s cache, dev agents
  seeded by migration (replaces `dev-agents.yml`; move the Gitleaks exception) -> **AT-03** (nothing published).
- A4 Bucket4j token bucket per agent from the registry (default 50 rps, burst 100) -> 429 + Retry-After; global in-flight
  limit -> 503 + Retry-After; simulator honours Retry-After -> **AT-04** (other agents unaffected).
- A5 Sanitisation (FR-ING-04): control characters, NaN/Infinity, unknown fields, UTC normalisation; new cases go into
  `invalid-cases.json` first.
- A6 BlockHound in the gateway tests (FR-ING-02); fix what it finds.
- A7 gzip bodies, 256 KiB limit checked after decompression (FR-ING-08); graceful shutdown within 30 s (FR-ING-11).

Part B, observability:
- B1 `/metrics` (Prometheus) on all services; RED metrics; gateway metrics of spec 12.2; JSON logs with traceId.
- B2 OTel Java agent + Python SDK; W3C `traceparent` over HTTP and Kafka headers, gateway to database.
- B3 Compose profile `obs`: OTel Collector, Prometheus, Grafana, Tempo; config in `infra/observability/`.
- B4 Provisioned Grafana dashboards "Platform health" and "Pipeline"; checked with data through the Grafana API.
- C Smoke test covers AT-02..04; CI green; README, CLAUDE.md, ADRs.

Progress:
- A1 done 2026-11-05: `telemetry-rejected-event.1.0.json` + `rejected-event.json`; simulator contract tests (6) and gateway
  `RejectedEventContractTest` (enum = schema codes); planted bugs caught (field not required, undocumented code, extra enum).
- A2 done 2026-11-05: `EventPublisher` (was RawEventPublisher) sends raw + rejected records together, 202 only when all
  are acknowledged (ADR-0007; a fully rejected batch now gets 503 while Kafka is down). Rejection messages capped at 1000
  chars. AT-02 integration test; `mvn verify` green (31 IT); planted bugs caught (rejections not published, wrong key).
- A3 done 2026-11-05: table `agent` in `ingestion_db` (Flyway; dev seed `db/dev-seed/R__dev_agents.sql` replaces
  `dev-agents.yml`), R2DBC lookup behind a 10 s Caffeine cache in package `registry`; 401 unknown, 403 revoked, 503 when
  the database does not answer (ADR-0008). AT-03 integration tests; planted bugs caught (revoked passes, db down -> 401,
  cache never expires). Live check with the simulator found that early answers (401/403) lost to "connection aborted"
  (WinError 10053) because the gateway closed before the body arrived: fixed by draining the body first (socket test).
  Note: the local broker had lost its topics (only `__consumer_offsets`); the gateway then answers 503 and logs
  `UNKNOWN_TOPIC_OR_PARTITION`. Fix: run `kafka-init` (Commands).
- A4 done 2026-11-05: package `ratelimit`: Bucket4j 8.21.0 token bucket per agent from `agent.rate_limit_rps`/`burst`
  -> 429 + Retry-After (rounded up); global in-flight cap 2,000 (spec 6.8) -> 503 + Retry-After, not drained under
  overload (ADR-0009). Simulator treats Retry-After as a minimum. AT-04 integration test (incl. a neighbour agent with
  the same limits), `InFlightLimitIT` (socket holds a request); 54 unit + 37 IT green; planted bugs caught (one bucket
  for all agents, slot never released, Retry-After rounded down). Buckets are per gateway instance (shared store
  needed before scaling out). Producer timeout now 2 s as spec 6.8 says (delivery 2 s, request 1.5 s, max.block 2 s;
  changed 2026-11-05 on Leith's scope rule; ADR-0001 point 6 superseded).
- A5 done 2026-11-05: sanitisation gaps found and fixed (ADR-0010): trailing newline passed identifier patterns
  (Java and Python `$`; fixed by reading `$` as end of text in both), `1e400` became `"Infinity"` in Kafka (new
  SEMANTIC_VIOLATION rule), offset timestamps passed unchanged (now UTC in the raw record). 6 new contract cases,
  marker `NUMBER:<literal>`; 64 unit + 44 IT green; planted bugs caught.
- A6 done 2026-11-05: BlockHound 1.0.18 in all gateway tests (JVM flag next to JaCoCo's @{argLine}); it found three
  one-time blocking reads on Netty threads (date library, validator messages, lazy Kafka producer), fixed by start-up
  warm-up / eager producer creation (ADR-0011). Guards: `BlockHoundIsActiveTest`, `KafkaSenderStartupTest` (JMX).
  Root `mvn verify`: gateway 66 unit + 44 IT, analytics 11 + 7, 0 blocking calls.
- A7 done 2026-11-05: gzip bodies (limit checked after unpacking, zip bomb 413, broken gzip 400, other encodings 415);
  graceful shutdown proven by `GracefulShutdownIT` (6 s slow client, because Reactor Netty's "immediate" also waits a
  few seconds). ADR-0012. Gateway 70 unit + 48 IT green, 0 blocking calls. **Part A of week 5 complete.**
- CI fix 2026-11-05: on Linux, BlockHound flagged the SCRAM nonce (`/dev/urandom` read) when R2DBC opens a connection;
  narrow allowance `BlockHoundAllowances` (only `CryptoUtil.nonce`), proven loaded and narrow (ADR-0011).
- B1 gateway done 2026-11-05: `/metrics` (Prometheus, spec 12.2 gateway metrics in package `metrics`, tag service),
  JSON logs (ECS, Boot 3.5 writes nested objects: `log.level` is `{"log":{"level":...}}`). Tests need
  `@AutoConfigureObservability` to see `/metrics`. Smoke test checks `gateway_events_accepted_total` = accepted.
  ArchUnit caught an api<->config cycle (GatewayMetrics moved to its own package). Next: B1 for analytics, detection.
- B1 complete 2026-11-30: analytics (`analytics_rows_inserted_total` etc.) and detection: stdlib HTTP server on
  **port 8084** (8083 is registered by Windows http.sys on Leith's machine) with `/health/live`, `/health/ready`,
  `/metrics` (prometheus-client, spec 12.2 metrics the stub can measure; counters move only after the commit),
  ECS JSON logs incl. librdkafka. Docker HEALTHCHECK now uses `/health/ready` (heartbeat file optional). 26 pytest
  green; smoke test 25/25 (new: detection ready, scored = accepted, analytics rows = accepted). Planted bug caught
  (ready ignoring subscription).
- Machine note 2026-11-30: another of Leith's compose projects (`ecbwh-*`: Airflow, Postgres, Metabase) starts with
  Docker Desktop and holds ports 5432 and 8080. Do not stop it. Since 2026-11-30 evening a Windows-installed PostgreSQL (process `postgres`, not Docker) also listens on **5433**; run this stack with `$env:POSTGRES_PORT="5434"` (host tools such as the bulk loader read the same variable).
- B2 done 2026-11-30 (ADR-0013): OTel Java agent 2.34.0 in both Java images (pinned SHA-256), OTel Python SDK 1.45 in
  detection (CONSUMER span per record, new traceparent on the scored record), OTel Collector 0.166.0 in profiles
  core+obs (`infra/observability/otel-collector/config.yaml`, exports to `tempo:4317`). Logs: `trace_id`/`span_id`
  top-level in all services. Smoke test 28/28 incl. 2,000 sampled records keeping their trace ID
  (`bench/scripts/trace_check.py`, needs `bench/requirements.txt`). Planted bug caught (old traceparent forwarded).
  Commit messages: write the file with `[IO.File]::WriteAllText` (PowerShell `Set-Content -Encoding utf8` adds a BOM).
- B3 + B4 done 2026-11-30 (ADR-0013 points 7-10): profile `obs` = Tempo 2.9.1 (:3200), Prometheus v3.16.0 (:9090),
  Grafana 13.0.14 (**:3001**, admin / `grafana_dev_only`); dashboards "Platform health" (7 panels) and "Pipeline"
  (11 panels) generated by `infra/observability/grafana/build_dashboards.py`. `smoke_test.py --clean --obs`: 51/51
  (every panel query returns data through the Grafana API; one event followed in Tempo: gateway trace incl. R2DBC
  agent lookup + Kafka publish + detection spans, analytics batch span LINKS to it). CI smoke stage now runs `--obs`.
  Bug found by the check: detection image lacked `OTEL_EXPORTER_OTLP_ENDPOINT`. New metric
  `detection_scoring_delay_seconds` (SLO-2). Trivy: new libzstd1 CVE in the python base image, patched by an apt line.
  CI note: Maven Central answered 429 on 2026-11-30 because the Maven cache had expired (unused > 7 days).
- Repository visibility: **public, decided by Leith on 2026-11-05** ("keep it public").

## Week 6 plan: data foundation (spec 16.2; written 2026-11-30, Claude's recommendations per Leith's rule)
Key outputs (spec 16.2): **simulator v1 with unit tests; schema in place.** Covers FR-SIM-01..04, FR-ANA-01, 02, 05,
spec 9.1 (S1-S7, B1-B5) and 9.2 (labels). Same rules as week 5: contracts first, planted bugs, ADRs, CI green.
Decisions:
- **Ground truth** (FR-SIM-04): `incidents.jsonl`, one line per incident, schema `ground-truth-incident.1.0.json`.
  Every incident lists its affected instances with their own `onset`/`failure`/`recovery` (S1-S6: one instance;
  S7: all instances of the root service and of the dependent services, each with its lag). `failure` is null for
  self-healing incidents (about 15 %).
- **Labels in the dataset** (spec 9.2): `label` = 1 in [onset + 2 min, recovery] else 0; a separate boolean
  `label_excluded` marks the 2-min grace zone and the 10-min recovery buffer (never a third label value, so a sum of
  `label` stays a count of positives); `scenario` (S1..S7, B1..B3 or empty) and `incident_id` for LOFTO and analysis.
- **Determinism across days:** the incident and confounder schedule is a pure function of (seed, day), drawn for the
  whole fleet; a service-day applies the schedules of the previous day and its own day, so an incident crossing
  midnight is continuous. One instance never has two overlapping incidents.
- **Breach by construction:** a non-self-healing incident reaches its SLO breach (p95 > 1,000 ms or errors > 5 % for
  60 s; S1: memory ratio >= 0.97 then OOM restart) at `failure`; self-healing ones stay below the thresholds.
  Tests check both on the generated metrics, and that normal traffic and confounders do not breach.
- **Prevalence** tuned so D1 lands in 1.0-2.0 % positive events (target 1.5 %); a test computes it from the schedule.
- **B5** in the data: 2 % dropped, sensor jitter on timestamps, 0.5 % late or duplicated deliveries as per-row
  delivery flags (offline rows stay unique; live mode sends them late or twice).
- **Schema v1** (FR-ANA-02) as new Flyway migrations: compression (7 d) + retention (90 d); continuous aggregates
  `cagg_service_1m` -> `_5m` -> `_1h` (hierarchical) and `cagg_instance_1m`, real-time aggregation on. TimescaleDB
  2.17.2 supports all of it.
- **Bulk loader** (FR-ANA-05): Python + psycopg 3 `COPY` into a staging table, then `INSERT ... ON CONFLICT DO
  NOTHING` (reloading gives the same rows), checks row counts against the manifest, prints rows/s. Unscored rows get
  `model_version` `bulk-unscored`. Connects as the analytics role (database per service).

Steps:
- W1 Contract `ground-truth-incident.1.0.json` + example; dataset columns documented; Python tests.
- W2 Simulator config: scenarios and confounders in YAML (FR-SIM-02), validated; the "reserved" keys go.
- W3 Incident and confounder schedule + labels + `incidents.jsonl` (offline) and `--incidents-out` (live).
- W4 Fault effects S1-S7 on the metrics; breach tests.
- W5 Confounders B1-B5; tests that they do not breach; live mode honours late/duplicate flags.
- W6 Schema v1 migrations + integration test (policies exist, aggregates roll up correctly).
- W7 Writer (FR-ANA-01, built in week 4): check the tests cover 500 / 200 ms and replays; add what is missing.
- W8 Bulk loader + test against TimescaleDB + CI step.
- W9 README, ADRs (0014 simulator v1 and ground truth, 0015 schema v1 and bulk loader), CI green.

Progress (all 2026-11-30):
- W1-W3 done (`6c91c63`, CI green): contract + `fleet_sim.groundtruth`; YAML sections; `schedule.py`; label columns
  and `incidents.jsonl`; D1 = 180 incidents/day -> 1.49 % positive.
- W4-W5 done (`80157e4`): `faults.py` (breach at the recorded failure, tipping point), `confounders.py` (B1-B3), B5 in
  `model.py`, live mode sends late/duplicate events, `--incidents-out`. Smoke test now expects rows = accepted -
  duplicates; local `--clean --obs` 70/70. 113 simulator tests.
- W6-W8 done: Flyway V2 (compression, retention) + V3 (4 continuous aggregates); `AnalyticsIT` 12/12 incl. roll-up,
  real-time, compressed-chunk replay, FR-ANA-01 settings. `bench/scripts/bulk_load.py` (needs psycopg, now in
  `bench/requirements.txt`): staging COPY + ON CONFLICT, refreshes the aggregates (policies never backfill old
  ranges), refuses datasets older than the 90-day retention. Smoke step 11 = bulk load twice + 1-h aggregate check.
- W9: ADR-0014, ADR-0015, README. **Remember for week 7:** generate D1 with a recent `--start` (retention), and
  `fleet_sim generate` for 10 full days takes minutes and about 1 GB of Parquet: keep it out of Git (spec 9.1: DVC
  or release assets).

## Week 7 plan: baseline B0, load-test tooling, D1 (spec 16.2; written 2026-11-30, Claude's recommendations)
Key outputs: **B0 frozen; first exploratory measurements; D1 with manifest.** Spec 13.1 (method), 13.3 (B0), 4.2
(L0-L4, LQ), 9.1 (D1, D4). Honest limit: the reference host of spec 13.1 (16 vCPU, 32 GiB, Linux, separate load
generator) is not available; week-7 numbers are a *rehearsal on the development machine*, disclosed as such.
Decisions:
- **Shared validation module** `libs/telemetry-validation` (Maven module, package `com.telemetry.validation`): the
  gateway's validator moves there unchanged, so B0 validates with exactly the same code (spec 13.3).
- **Detection `POST /v1/predict`** now (contract `openapi/detection-api.yaml` first), on the existing HTTP server and
  the same scoring function as the consumer (FR-DET-05); FastAPI replaces the server in week 11.
- **B0** `services/baseline-sri`: Spring Boot MVC, Tomcat 200 platform threads, virtual threads off; per request:
  API key (its own `baseline_db`: agent table seeded like ingestion_db), shared validation, synchronous JDBC insert,
  synchronous `POST /v1/predict`, `200`. Compose profile `bench`, port 8085. Frozen after week 7 (tag `b0-frozen`).
- **JMeter in Docker** (no install on Windows): plans in `bench/jmeter/`, open model with the Precise Throughput Timer,
  raw CSV results; payload corpus (D4-style, from the simulator) in `bench/scenarios/`; percentiles computed offline
  with NumPy (`bench/scripts/latency_report.py`); event accounting (BM-06) in `bench/scripts/reconcile.py`.
- **D1**: generated with a recent start (retention), manifest committed under `bench/datasets/d1/`, data files not in
  Git (spec 9.1: release assets or DVC; decided when published).
Steps: X1 shared validation module; X2 predict contract + endpoint; X3 B0; X4 JMeter plans, corpus, report and
reconciliation scripts; X5 rehearsal (short L1 against gateway and B0), D1 generated, loaded, compression measured.

Progress:
- X1-X3 done 2026-11-30 (`bc0eda5`, `0476923`, CI green).
- X4-X5 done 2026-12-17 (ADR-0016): B0 trial found two HTTP bugs between B0 and detection (h2c upgrade + chunked body
  vs an HTTP/1.0 server closing connections; 1.5 % 503), fixed on both sides with tests; trials at 50 req/s now pass
  for both with exact accounting. `bench/tests` (6). D1 generated twice, identical hashes: 19,756,092 rows, 1,652
  incidents, **1.20 % positive** (schedule for 2026-12-07.. implies 1.21 %; kept). Simulator 1.0.0, generator label
  `v1-faults-confounders`. Disk only ~28 GB free: loaded 3 of 10 days (5.93M rows, 14,200 rows/s,
  `bulk_load.py --days 3`), compression 5.7:1 (788 MB -> 138 MB per day chunk; spec estimates 300 MB per chunk:
  check in week 14). Results: `bench/results/d1-load-rehearsal/`, `trial-*-50/`.
- Docker note 2026-12-17: Leith's `realtime-market-pipeline` compose project starts with Docker Desktop and holds
  port **9090** (and 3030, 4040, 5442, 8000, 29092). Do not stop it; with profile `obs` set `$env:PROMETHEUS_PORT="9091"`.

## Week 8: EDA, label QA, B2 and the evaluation harness (done 2026-12-17, ADR-0017)
- `libs/telemetry-features` (episode policy now; feature set v1 in week 9) and `ml/pipeline` (`telemetry_ml`: data,
  splits, validate, baselines, evaluation, eda, tracking). Venv `ml\pipeline\.venv` (py -3.12; lock file
  `ml/pipeline/requirements.lock`; simulator installed editable for the tests). Runs logged in `ml/tracking/runs.jsonl`;
  test-split scorings ALSO in `ml/tracking/test-scorings.jsonl` (spec 9.3: max 3, disclosed).
- D1 validated (0 label mismatches). Validation day: B2 recall 85.5 %, 14.0 FA/100 inst-days, lead 221 s; B2t
  (CPU 98, mem 0.75, p95 250, err 1; in-sample) 97.8 %, 11.2, 506 s. Unseen services (seed 42): auth-api, invoice-api,
  loyalty-api, profile-api, returns-api. S7 rare (37 incidents).
- CI week 7 failed at stage 4 (new OS CVEs + Go stdlib in /usr/bin/pebble): images now run `apt-get upgrade` and
  delete pebble. Public datasets SMD and NAB: MIT (docs/datasets/public-datasets.md).
- Thesis chapters are Leith's; Claude does not write them.

## Weeks 9-10: feature set v1 and candidate models (done 2026-12-17, ADR-0018)
- `telemetry_features.features`: 62 features, `compute` shared by `featurise_series` (training) and
  `window_from_samples` + `stack` (serving); golden file `libs/telemetry-features/tests/golden-features-v1.json`.
- `telemetry_ml train [--version X]`: featurise (all positives + 5 % negatives), Optuna in blocked CV, fit, isotonic
  on the val day, threshold max recall at precision >= 0.90, ML-13 latency with ONE thread, select, leakage audit,
  package to `ml/registry/telemetry-anomaly/<X>/` (binaries git-ignored, manifest committed). About 20 min; stop the
  compose stack first (memory). Report `ml/reports/models/train-val-seed42.json`.
- Val results: HGB selected (PR-AUC 0.984, F1 0.941, incident recall 100 %, lead 13 min, 8 ms p99), registered `1.0.0-rc.1`; LR 0.975 / 15.7 false alerts; RF 0.983 / 7.2 but 109 ms p99; IF 0.48. **ML-09 (false alerts <= 1.0 / 100 instance-days) is far off (7-19)**: the
  target of the week-13 improvement cycle. Test set not scored yet (0 of 3 scorings used).

## Week 11 plan: detection service v1 (spec 16.2; written 2026-12-17, Claude's recommendations)
Key outputs (spec 16.2 row 11): **detection service v1; BM-07 and BM-08 first measurements.** (AT-05..07 belong to
week 12's row: they need the alerting service.) Covers FR-DET-01..06, 09, 10; FR-DET-07 (hot swap, shadow) and 08
(drift) are S and move to week 17. Same rules: contracts first, planted bugs, ADR-0019, CI green.
Decisions:
- **HTTP: FastAPI + uvicorn** (spec 6.5) replaces the stdlib server; uvicorn in a thread, the consume loop in the main
  thread; predict requests on a bounded pool. Endpoints: /health/live, /health/ready, /metrics, POST /v1/predict,
  GET /v1/model (activation endpoint with FR-DET-07 in week 17).
- **Model loading** (FR-DET-06, spec 9.8): registry folder mounted read-only; SHA-256 of every file checked BEFORE
  `joblib.load`; feature-set version and ordered feature names equal to `telemetry_features`; installed
  scikit-learn/numpy/scipy/joblib/telemetry-features equal to the manifest. Any mismatch: the process exits with the
  reason (never scores with an unverified model). Status STAGED is refused unless `DETECTION_ALLOW_STAGED=true`
  (dev/CI only, logged as a warning) until the week-13 gate marks a model VERIFIED.
- **rc.1 binaries committed** (380 KB, integrity by the manifest hashes) so compose and CI run the real model;
  supersedes ADR-0018's "binaries git-ignored" for registered versions only.
- **Lock file**: `services/detection-service/requirements.lock` (image installs it); a test checks its ML library
  versions equal `ml/pipeline/requirements.lock` (spec 9.8: same lock for training and serving).
- **Window store** (spec 7.3): per instance at most 60 samples, strictly increasing timestamps. A late or duplicate
  sample is scored on a temporary causal window (samples before it), not stored, counted, and kept out of the episode
  policy. A gap > 5 min resets the window (cold start). First 20 samples after a cold start: `warmup=true`, passed to
  the episode policy as negatives (FR-DET-09).
- **Micro-batch**: at most 64 records or 20 ms (FR-DET-02); one `predict_proba` per micro-batch; publish, flush, then
  commit offsets. One BLAS/OpenMP thread (ADR-0018 point 6).
- **Episodes** (FR-DET-04): contract `anomaly-episode.1.0.json`; OPENED / UPDATED (new peak) / CLOSED; episodeId =
  UUIDv5(instanceId, opening eventId), so a replay after a crash gives the same id; explanation = top-3 key metrics
  by |z| of the current sample against the instance's own window. Published before the offset commit.
- **Latency** (spec 4.3): stage histograms (parse, window, features, model, publish), LAT-MODEL per micro-batch
  (BM-07), LAT-INF per event (BM-08). Rehearsal on the dev machine, disclosed as such (like week 7).
Steps: D1 contracts (episode event, GET /v1/model, contract-to-feature names); D2 registry loader + lock + rc.1
binaries; D3 window store + scorer + parity with the offline pipeline; D4 episodes; D5 FastAPI + micro-batch loop +
metrics; D6 image, compose, smoke test; D7 BM-07/BM-08 rehearsal, ADR-0019, docs, CI.

Progress (all 2026-12-17):
- CI of weeks 9-10 had failed: pandera 0.37.0 was yanked from PyPI; pinned 0.36.0 (`82eddfe`).
- D1-D6 done: contracts (episode, `GET /v1/model`, `CONTRACT_METRICS` in the feature library); registry loader;
  `requirements.lock`; rc.1 binaries committed; window store, scorer, episodes; FastAPI; micro-batch loop; image
  installs the lock (`pip check`), compose mounts `ml/registry` read-only. 80 pytest tests, 93 % coverage; live =
  training path exactly (atol 1e-12) on rc.1. Smoke test `--clean --obs` **77/77** (deleted the 3 loaded D1 days:
  reload with `bulk_load.py --days 3` when week 14 needs them).
- Finding from the smoke test: 18 of 24 episodes opened 21-36 samples after a cold start (partial windows; positives
  3.4 % at positions 21-40 vs 1.7-2 % later). Fix: episodes only from full windows (`DETECTION_EPISODE_MIN_HISTORY`
  59); week 13 may train on partial windows to shorten the 15-min blind time after a restart.
- BM-07 (in the image, `--cpus 2`): LAT-MODEL p99 **8.2 ms** (target 20, stretch 10); whole micro-batch p99 20.7 ms.
- BM-08 rehearsal (250 req/s, 6 min) found three bugs, all fixed with tests: (1) `consume(64, timeout)` waits for 64
  records (librdkafka), so every micro-batch was full and records waited ~250 ms: now 1 record, then what is
  fetched, then one at a time until 20 ms; (2) `/v1/predict` one request per `predict_proba` saturated at 108 req/s:
  now the event loop hands bodies to ONE scoring thread that batches what is waiting (32 validating threads gave
  p99 368 ms through GIL hand-offs); (3) load accounting by time window / first N corpus lines was wrong on a reused
  stack: now by eventId over the lines JMeter logs (`sample_variables=line`, corpus has a 3rd column). bm08.py
  fails a run whose client misses the rate. Final: consumer p95 70 / p99 95 ms, predict p95 65 / p99 112 ms
  (must met; predict stretch missed). Smoke 77/77 again (episodes 24 -> 3 with the full-window rule). ADR-0019.

## Week 12 plan: alerting service (spec 16.2; written 2026-12-17, Claude's recommendations)
Key outputs (spec 16.2 row 12): **AT-05 (first pass), AT-06, AT-07.** Covers FR-ALR-01..07 (06 webhook is S, built now
because AT-07 must show "not notified"), spec 7.3 (aggregate), 7.5 (state machine, Figure 4 read from the PDF page),
8.2 (alerting API), 8.3 (alert.state-changed.v1, feedback.label.v1), 8.4 (alerting_db). Same rules: contracts first,
planted bugs, ADR-0020, CI green.
Decisions:
- **Service** `services/alerting-service`: Java 21, Spring Boot 3.5 MVC on virtual threads, Spring Data JPA (spec 6.5),
  Spring Kafka, Flyway, `alerting_db` with the `alerting` role; host port **8086**. Hexagonal packages of spec 7.4
  (`domain` framework-free, `application`, `adapters.in`, `adapters.out`, `config`), enforced by ArchUnit.
- **State machine (Figure 4):** new alert -> OPEN, or SUPPRESSED when an active rule matches; OPEN -> ACKNOWLEDGED
  (acknowledge), OPEN/ACKNOWLEDGED -> FALSE_POSITIVE (override, reason >= 5 chars), OPEN/ACKNOWLEDGED/SUPPRESSED ->
  RESOLVED (episode closed). FALSE_POSITIVE and RESOLVED are final; anything else is 409. Override CONFIRMED (OPEN,
  ACKNOWLEDGED or RESOLVED) emits a positive label without changing state, once per alert.
- **Idempotency (FR-ALR-01):** one alert per episodeId (unique); OPENED of a known episode, UPDATED without a higher
  peak, CLOSED of a closed alert change nothing. Severity (spec 7.3): CRITICAL if peak >= 0.95 and the episode lasts
  >= 3 min, recomputed on every episode record (it can only rise).
- **Episodes that never close** (detection keeps them in memory, ADR-0019): a new OPENED for the same instance
  resolves the older non-final alerts of that instance (detection never has two open episodes per instance), and a
  fallback resolves alerts without an episode record for 24 h. Both by actor `system`, with the reason.
- **Outbox (FR-ALR-05):** state change, timeline entry and outbox rows in ONE transaction; a polling relay (250 ms)
  publishes in id order with an idempotent producer and sets `published_at` after the ack. Metrics: pending count and
  oldest age (spec 12.x dashboard).
- **Webhook (FR-ALR-06):** Slack-compatible `{"text": ...}` for each alert raised OPEN (never for SUPPRESSED), own
  `notification` table with attempts and exponential backoff (1 s .. 5 min, 10 attempts); disabled when no URL.
- **API (FR-ALR-07):** OpenAPI `alerting-api.yaml` first; `/api/v1/alerts` (cursor pagination), `/alerts/{id}` with
  timeline, `acknowledge`, `override`, `/suppressions` (TTL 15 min .. 7 d, scope SERVICE or INSTANCE), SSE
  `/alerts/stream` with event id = timeline id, `Last-Event-ID` resume from the database, 15-s heartbeat, 200
  connections. **No authentication yet:** JWT/Keycloak arrive in week 15 and RBAC in week 17; until then the actor is
  the `X-Actor` header (default `anonymous`) and the role is recorded as OPERATOR. Disclosed in README.
- **Feedback label:** key instanceId; FALSE_POSITIVE -> label 0, CONFIRMED -> label 1, over [openedAt, closedAt or now].
- **AT-05** needs a live S6: simulator `live --inject S6:<instance>@<minutes>` (adds a non-self-healing incident to
  the schedule and to `--incidents-out`). AT-06/07 send contract-valid episode records to Kafka directly (deterministic).
  AT-07's expiry: unit/IT with a fixed clock; live, the smoke test shortens the rule's `expires_at` in the database
  (the API keeps the 15-min minimum).
Steps: L1 contracts (state-changed, feedback-label, alerting API); L2 service skeleton + schema + compose; L3 domain;
L4 use cases + Kafka + JPA + outbox relay + webhook + REST/SSE; L5 Testcontainers ITs; L6 simulator --inject,
AT-05/06/07 in the smoke test, Grafana panels, CI; L7 ADR-0020, docs.

Progress (all 2026-12-17; ADR-0020):
- L1 contracts: `alert-state-changed.1.0.json`, `feedback-label.1.0.json` + examples, `openapi/alerting-api.yaml`;
  simulator contract tests; planted bugs caught.
- L2-L5 `services/alerting-service`: 52 unit + 12 IT (Testcontainers Kafka + TimescaleDB), coverage 91.7 % lines /
  81.8 % branches; planted bugs caught (acknowledge from SUPPRESSED, SUPPRESSED notified). Bug found by the ITs:
  `@GeneratedValue` on a manually assigned id -> "detached entity passed to persist" (the retry listener now logs
  the root cause at attempt 1). Timeline ids from `nextval` before insert, so the payload holds its own id.
- L6 simulator `live --inject S6:<instance>@<min>[/<ramp min>]` (6 tests, planted bug caught); compose service
  `alerting-service` (:8086, webhook URL from `ALERTING_WEBHOOK_URL`, `host.docker.internal`); Prometheus job;
  Grafana dashboard "Alerting" (8 panels); CI image matrix + mypy. `bench/scripts/alerting_acceptance.py` (own
  webhook sink on port 18086). Smoke `--clean --obs` now 40 virtual minutes: **113/113** first run. AT-05: episode
  opened 555 s before t_failure, alert stored 0.010 s after detection; 26 alerts = 26 episodes (more than week 11's
  3 because 25 minutes run on full windows instead of 15: the ML-09 false-alert problem, week 13).

## Week 13 plan: ML gate (spec 16.2 row 13, 9.3-9.9; written 2026-12-17, Claude's recommendations)
Key outputs: **registered model; evaluation report; model card; gap analysis if needed** (gate G3). Spec: single
evaluation of the release candidate on the test set; unseen-service, LOFTO and public-dataset experiments.
Diagnosis (validation day, rc.1, seen services): the 56 false alerts are short (9-46 samples) and mostly low
probability (peak < 0.3); the model ranks well (PR-AUC 0.984). They come from the decision logic: the spec 9.5
threshold rule (max recall at precision >= 0.90) puts the threshold at 0.054, on the noisy edge, and the default
episode rule (3 of 5) opens on that noise. Grid on validation (threshold kept): 3/5 -> 19.1 false alerts per 100
instance-days; 5/5 -> 2.0; 10/12 -> 0.34; incident recall stays 100 %, lead median 13.0 -> 11.2 min, p10 5.1 -> 3.1.
Decisions:
- **Tune the episode policy, keep the spec's threshold rule.** Spec 7.3 says the policy's parameters are
  configurable; spec 9.5 fixes the threshold rule, so the threshold stays. The policy is chosen on the validation
  day like the threshold (fit scope of spec 9.3), by a fixed rule written down BEFORE the test scoring: among
  candidate (k of n) policies, the least strict with val false alerts <= 0.5 per 100 instance-days (half of ML-09),
  incident recall >= 0.95 and lead p10 >= 2 min. Disclosed as in-sample on validation.
- **The policy belongs to the model**: manifest field `episodePolicy` {openK, openN, closeN}; detection reads it
  (default: spec 7.3) and `GET /v1/model` shows it. Contracts first (detection-api.yaml).
- **Release candidate `1.0.0-rc.2`** = `telemetry_ml train --version 1.0.0-rc.2` with seed 42; its
  `pipeline.joblib` must equal rc.1's byte for byte (reproducibility, D-08), plus the selected policy.
- **Five seeds** (spec 9.6) on validation only: positives + a 25 % negative superset featurised once, each seed
  samples 5 % and fits with the rc's parameters.
- **Gate = one test scoring** (logged as 1 of 3, everything below in the same run, nothing tuned afterwards):
  ML-01..10, 12, 13 on the test days for seen services; ML-11 on the 5 unseen services; B2 on the same rows
  (ML-10 with paired Wilcoxon over incidents); LOFTO (7 folds: train without the scenario, calibrate and threshold on
  validation without it, evaluate on test rows of that scenario plus normal rows); 1,000 bootstrap CIs.
  Output: `ml/reports/gate/gate-1.0.0-rc.2.json`, `evaluation_report.html` and `model_card.md` in the artefact.
- **Status stays STAGED** until the supervisor signs off (spec 9.9 "Verify: ... supervisor sign-off"): the gate
  result is recorded, `VERIFIED` is not set in his name. `DETECTION_ALLOW_STAGED` stays until then.
- **D2 public datasets (SMD, NAB)**: downloading needs Leith's OK (file names, source, size); experiment after.
Steps: G1 contract + policy selection in the pipeline; G2 detection reads the policy; G3 rc.2 + reproducibility +
seeds; G4 gate command and the test scoring; G5 serve rc.2, smoke test, ADR-0021, docs, commit.

Progress:
- G1-G2 done 2026-12-17: `telemetry_ml.policies` (candidates 3/5 .. 12/15, rule of the decision above), manifest
  `episodePolicy`, detection-api.yaml 1.2.0, detection reads the policy (default spec 7.3).
- First rc.2 training (2026-12-17 evening) was spoiled by Windows power throttling (HGB p99 56 ms > budget, LR
  selected): report kept as `train-val-seed42-rc2-throttled.json`, folder deleted. Fix: `telemetry_ml.host` opts
  the process out of EcoQoS; `serving_cost` keeps the quietest of 5 rounds. Never run tests next to training.
- G4 code done: `telemetry_ml.gate`, `seeds`, `documents` (model card + evaluation HTML); 43 pytest tests.
- G3 done 2026-12-18: rc.2 trained (HGB, threshold 0.0544, policy **10 of 12**, val 0.34 false alerts / 100
  inst-days, recall 100 %, p99 8.1 ms); `pipeline.joblib` SHA-256 = rc.1's (reproducible). Seeds 42-46
  (`ml/reports/models/seeds-1.0.0-rc.2.json`): PR-AUC 0.984-0.985, FA 0.34 for all five, policies 6/8..10/12.
- G4 gate: first attempt 2026-12-18 ~12:46 was KILLED for low memory (Docker Desktop + Leith's other compose
  project + gate 4 GB) before it printed or wrote any result: no test number seen, not logged as a scoring;
  disclosed in ADR-0021. Rerun with Docker Desktop shut down. Lesson: never run the gate with Docker up.
- rc.2 is the compose / config default (`DETECTION_MODEL_VERSION`); detection tests stay pinned to rc.1.
- G4 done 2026-12-18 (run `20261218T121202Z-gate-f78b90`, scoring 1 of 3): **11/11 must, 2/2 should met**; 437/437
  incidents, 0 false alerts (~750 inst-days; bootstrap [0,0] is degenerate, rule-of-three bound 0.4 in ADR-0021),
  lead median 9.9 min, unseen F1 0.942, LOFTO mean 0.83 (S1 0.70). Model card + evaluation report in the artefact.
  The rc.2 training overwrote `train-val-seed42.json` (now rc.2's, as runs.jsonl names it); rc.1's copy restored
  as `train-val-seed42-rc1.json`.
- G5 done except D2: smoke test (no obs) 85/86 + the corrected check passes; ADR-0021; README.

## Week 14 plan: analytics optimisation and query API v1 (spec 16.2 row 14; written 2026-12-18, Claude's recommendations)
Key outputs: **Query API v1; B1 versus optimised numbers.** Covers FR-ANA-03, 06 (S), 07; spec 8.2 analytics rows
(except `/stream/live`, FR-ANA-04, which comes with the dashboard's SSE in week 16), 13.2 Q1-Q7, 13.3 B1, BM-12..14
(rehearsal on the dev machine, disclosed like week 7).
Decisions:
- **Contract first**: `analytics-api.yaml` 1.0.0 with `/summary`, `/services`, `/services/{service}/series`,
  `/instances/{id}/series`, `/anomalies` (cursor), `/top`; RFC 9457 problems; still no JWT (week 15).
- **Automatic granularity**: the coarsest-needed source among raw (15 s), `cagg_*_1m`, `_5m`, `_1h` such that the
  window has at most `maxPoints` (default and hard limit 2,000) buckets; the response states the granularity used.
- **Q1-Q7 are named SQL statements** in one class per mode: `OptimisedQueries` (aggregates, indexes) and
  `NaiveQueries` (B1: `time_bucket` on `telemetry_event` only). The mode is a property
  (`analytics.query.mode=optimised|naive`), same REST API (spec 13.3).
- **B1 data**: its own database `analytics_b1_db` (table + primary key only, no secondary indexes, no compression,
  no aggregates, no cache), loaded with the same rows by `bulk_load.py --target b1`. Same server and limits.
- **Cache** (FR-ANA-06): Caffeine, TTL 5 s for windows that end in the last minute, 30 s for older windows
  (spec: 5-30 s); strong ETag = hash of the response body, `If-None-Match` -> 304. Off in naive mode.
- **Evidence** (FR-ANA-07): `bench/scripts/explain_queries.py` runs EXPLAIN (ANALYZE, BUFFERS) of Q1-Q7 in both
  modes and stores the plans under `bench/results/explain/`; JMeter plan `lq.jmx` (20 users, Q1-Q7 mix) and
  `latency_report.py` give BM-13/14.
- **Data**: D1 days reloaded with `bulk_load.py` (8 days = about 15.8M rows for "15M+"); disk had 23 GB free on
  2026-12-18, so load and measure one database at a time if space runs short.
Steps: Q1 contract; Q2 query layer + granularity + endpoints + tests; Q3 cache/ETag; Q4 B1 database + loader target;
Q5 explain script + LQ plan; Q6 rehearsal, ADR-0022, docs, CI.

Progress (2026-12-18):
- Q1-Q5 done, not yet committed: contract 1.0.0 (+4 contract tests); package `query`: `Granularity`,
  `AggregateMetric`, `Queries` / `JdbcQueries` / `OptimisedQueries` / `NaiveQueries`, `CachingQueries`,
  `QueryConfig` (mode, fixed clock, ETag filter), `QueryController` (SeriesController/Repository removed); `db/b1`
  migration; init-db creates `analytics_b1_db`; compose `analytics-b1` (profile bench, :8087);
  `ANALYTICS_DB_NAME`; `bulk_load.py --target b1`; `query-workload.jmx` + `run_queries.py load|compare|explain`;
  smoke test checks the fleet overview, a service series and the B1 load. Analytics 21 unit + 17 IT green; planted
  bug caught (naive end bound not rounded up -> modes differ). bench tests 14. ADR-0022 written (results open).
- Open: Q6 rehearsal (load 8 D1 days into both databases, `run_queries.py explain` both targets, LQ runs, compare).

## Stage 2 plan: walking skeleton (spec 16.2, week 4)
Goal (gate G1): **simulator -> gateway -> Kafka -> pass-through stub -> analytics writer ->
TimescaleDB -> query endpoint**, end to end, with a smoke test.
Build in this order and get each step running before the next.

1. `services/ingestion-gateway`: Java 21, Spring Boot 3, **WebFlux**, reactor-kafka,
   networknt json-schema-validator (spec 6.5).
   - `POST /api/v1/telemetry/ingest`, contract of spec 8.1, FR-ING-01 and FR-ING-03.
   - Validate with the JSON Schema in `libs/telemetry-contracts`, then the per-event semantic rules
     (timestamp window -24 h / +5 min, memoryUsed <= memoryLimit, duplicate eventId in batch) with
     the rejection codes in `libs/telemetry-contracts/README.md`. Reply 202 with accepted/rejected counts.
   - `X-API-Key` check, skeleton version: keys from configuration, compared as SHA-256 hashes.
     Simulator dev keys are `dev-agent-<service>` for agent `agent-<service>`.
   - Publish accepted events to `telemetry.raw.v1`, key = `instanceId`, idempotent producer,
     `acks=all` (FR-ING-07). Add `receivedAt` to each message (the database needs `received_at`).
   - Tests: every case of `invalid-cases.json`, plus one publishing test.
   - **Later, in week 5, not now:** agent registry in `ingestion_db` with R2DBC, rate limits (Bucket4j),
     `telemetry.rejected.v1`, BlockHound, gzip, sanitisation details.
2. `services/detection-service`: **pass-through stub** in Python 3.12 with confluent-kafka (spec 6.5).
   Consume `telemetry.raw.v1`, add `scoredAt` and a `prediction` object (spec 8.3: probability 0.0,
   isAnomaly false, modelVersion "stub-0", ...), and publish to `telemetry.scored.v1` (key = instanceId).
   The real model replaces it in weeks 9-13.
3. `services/analytics-service`: Java 21, Spring Boot 3 MVC with virtual threads, Spring Kafka,
   JdbcTemplate batch writes, Flyway (spec 6.5).
   - Flyway migration creating `telemetry_event` exactly as spec 8.4 (hypertable, primary key
     `(instance_id, event_time, event_id)`, indexes). Compression, retention and continuous
     aggregates can follow in week 6.
   - FR-ANA-01: consume `telemetry.scored.v1`, batch-insert (up to 500 events or 200 ms),
     `ON CONFLICT DO NOTHING`, commit Kafka offsets only after the database commit.
   - One minimal query endpoint from spec 8.2 so the data can be read back over HTTP.
4. Add the three services to `docker-compose.yml` (gateway on host port **8081**, analytics on **8082**).
5. End-to-end smoke test: run `fleet_sim live --speed 60 --duration 30`, then show that the row count
   in `telemetry_event` equals the simulator's `accepted` count, with no duplicates, and that the
   query endpoint returns the data.
   **Careful:** the simulator is deterministic (seed 42), so two runs whose time windows overlap re-send the
   same eventIds (seen on 2026-10-14: 6,650 repeats in Kafka). Start from empty topics/table, or count the
   eventIds of this run only, or the row count will be lower than the sum of `accepted`.

## Open questions for the supervisor
- Dead-letter topic naming: spec 8.3 says `<topic>.dlq.v1`, FR-DET-10 says `telemetry.raw.v1.dlq`.
  Currently FR-DET-10's form is used.
