# alerting-service

Turns anomaly episodes into alerts that operators can see, acknowledge, mark as false positives and silence.

Java 21, Spring Boot 3.5 MVC on virtual threads, Spring Data JPA, Spring Kafka, Flyway (spec 6.5). Port **8086**.
Decisions: `docs/adr/0020-alerting-service.md`.

## What it does (week 12)

**From episodes to alerts (FR-ALR-01).** Consumer group `alerting-service` reads `anomaly.episode.v1`:

- OPENED of a new episode -> a new alert, OPEN (or SUPPRESSED when an active suppression rule covers its service or
  instance). Older open alerts of the same instance are resolved ("superseded"), because detection has at most
  one open episode per instance.
- UPDATED with a higher peak -> the alert's peak and severity follow (CRITICAL = peak >= 0.95 for >= 3 minutes).
- CLOSED -> the alert is RESOLVED, unless an operator already closed it.
- A record seen before changes nothing (one alert per episode). A record that breaks the contract goes to
  `anomaly.episode.v1.dlq`. Alerts without any episode record for 24 h are resolved by the service itself.

**State machine (spec 7.5).** OPEN -> ACKNOWLEDGED; OPEN or ACKNOWLEDGED -> FALSE_POSITIVE; OPEN, ACKNOWLEDGED or
SUPPRESSED -> RESOLVED. FALSE_POSITIVE and RESOLVED are final. Anything else answers 409.

**Every change is recorded and published (FR-ALR-02, 05).** Each change adds a row to the append-only timeline
(`alert_event`; the database refuses UPDATE and DELETE on it) and, in the same transaction, a row to the outbox. A
relay publishes the outbox to Kafka every 250 ms:

- `alert.state-changed.v1` (key = alertId): one record per timeline entry (`alert-state-changed.1.0.json`)
- `feedback.label.v1` (key = instanceId): a training label from each operator override
  (`feedback-label.1.0.json`; false positive = 0, confirmed = 1)

**Webhook (FR-ALR-06).** When `ALERTING_WEBHOOK_URL` is set, each alert raised OPEN is posted as Slack-compatible
`{"text": "..."}`; failures are retried with backoff (1 s .. 5 min, 10 attempts). Suppressed alerts are never sent.

**API (FR-ALR-07, contract `libs/telemetry-contracts/openapi/alerting-api.yaml`).** Send `X-Actor: <your name>`
(there is **no login yet**: JWT arrives in week 15; do not expose this port beyond your machine).

```powershell
curl.exe "http://localhost:8086/api/v1/alerts?state=OPEN&limit=20"
curl.exe "http://localhost:8086/api/v1/alerts/<alertId>"
curl.exe -X POST -H "Content-Type: application/json" -H "X-Actor: leith" "http://localhost:8086/api/v1/alerts/<alertId>/acknowledge"
curl.exe -X POST -H "Content-Type: application/json" -H "X-Actor: leith" -d '{\"type\":\"FALSE_POSITIVE\",\"reason\":\"planned load test\"}' "http://localhost:8086/api/v1/alerts/<alertId>/override"
curl.exe -X POST -H "Content-Type: application/json" -H "X-Actor: leith" -d '{\"scopeType\":\"SERVICE\",\"scopeValue\":\"checkout-api\",\"ttlMinutes\":60,\"reason\":\"deploy window\"}' "http://localhost:8086/api/v1/suppressions"
curl.exe -N "http://localhost:8086/api/v1/alerts/stream"     # live stream (SSE), one event per timeline entry
```

Probes `/health/live`, `/health/ready`; Prometheus metrics at `/metrics` (dashboard "Alerting" in Grafana).

## Run and test

```powershell
# from the repo root, JAVA_HOME = JDK 21, Docker running (the *IT tests start Kafka and TimescaleDB)
mvn -pl services/alerting-service -am verify
```

52 unit tests and 12 integration tests (AT-06, AT-07, idempotency, supersede, dead letter, webhook retry, SSE
resume, ...). The acceptance tests against the whole stack are in `bench/scripts/alerting_acceptance.py`, run by
`bench/scripts/smoke_test.py`.

**Not yet:** authentication and roles (weeks 15 and 17), the operator UI (week 16), alert grouping across
instances, more than one relay instance.
